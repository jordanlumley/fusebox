package proxy

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/jordanlumley/fusebox/pkg/fuses"
	"github.com/jordanlumley/fusebox/pkg/llmwire"
	"github.com/jordanlumley/fusebox/pkg/policy"
	"github.com/jordanlumley/fusebox/pkg/pricing"
	"github.com/jordanlumley/fusebox/pkg/protocol"
)

// handleOpenAIResponses proxies OpenAI's modern /v1/responses API through all
// 3 Fusebox circuit breakers (Budget, Loop, Blast Radius + Edit & Approve + DLP).
func (p *Proxy) handleOpenAIResponses(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	runID, parentRunID, tenant, agent, env := extractHeadersWithParent(r)
	w.Header().Set(protocol.HeaderRunID, runID)

	rawBody, err := readBoundedBody(r.Body, maxProxyBodyBytes)
	if err != nil {
		if errors.Is(err, errBodyTooLarge) {
			writeJSON(w, http.StatusRequestEntityTooLarge, map[string]any{"error": map[string]any{"code": "payload_too_large", "message": "request body exceeds 16 MiB limit"}})
			return
		}
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": map[string]any{"message": "failed to read request body"}})
		return
	}

	var meta struct {
		Model string `json:"model"`
	}
	_ = json.Unmarshal(rawBody, &meta)
	if meta.Model == "" {
		meta.Model = "gpt-4.1"
	}

	rawHist := llmwire.ExtractOpenAIResponsesHistoryTools(rawBody)
	historyCalls := make([]fuses.ToolCallInput, 0, len(rawHist))
	for _, h := range rawHist {
		historyCalls = append(historyCalls, fuses.ToolCallInput{ID: h.ID, Name: h.Name, ArgsJSON: h.ArgsJSON})
	}

	preDec, trip := p.engine.CheckPreRequest(fuses.PreRequestInput{
		RunID:            runID,
		ParentRunID:      parentRunID,
		Tenant:           tenant,
		Agent:            agent,
		Env:              env,
		Model:            meta.Model,
		RawBody:          string(rawBody),
		HistoryToolCalls: historyCalls,
	})
	if trip != nil {
		p.emitRunToCloud(runID, nil)
		writeTripError(w, trip)
		return
	}

	forwardBody := rawBody
	effectiveModel := preDec.EffectiveModel
	if effectiveModel == "" {
		effectiveModel = meta.Model
	}
	if preDec.Downgraded {
		if rewritten, ok := rewriteTopLevelModel(rawBody, effectiveModel); ok {
			forwardBody = rewritten
		}
		w.Header().Set(protocol.HeaderDowngradedModel, effectiveModel)
	}

	resID, resTrip := p.engine.ReserveBudget(runID, parentRunID, tenant, agent, env, effectiveModel, estimatePreCallReserveUSD(effectiveModel, len(forwardBody)))
	if resTrip != nil {
		p.emitRunToCloud(runID, nil)
		writeTripError(w, resTrip)
		return
	}
	defer p.engine.ReleaseReservation(runID, parentRunID, resID)

	upstreamResp, err := p.forwardProviderUpstream(r.Context(), r, "openai", r.URL.Path, forwardBody)
	if err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]any{
			"error": map[string]any{
				"code":    protocol.ErrCodeUpstreamError,
				"message": fmt.Sprintf("upstream openai responses request failed: %v", err),
			},
		})
		return
	}
	defer upstreamResp.Body.Close()

	if strings.Contains(strings.ToLower(upstreamResp.Header.Get("Content-Type")), "text/event-stream") {
		p.streamProviderPassthrough(r.Context(), w, upstreamResp, "openai_responses", runID, parentRunID, tenant, agent, env, effectiveModel, len(forwardBody), llmwire.ExtractPromptPreview(rawBody, "openai", llmwire.DefaultPayloadPreviewLimit), start)
		return
	}

	respBytes, err := io.ReadAll(io.LimitReader(upstreamResp.Body, 16*1024*1024))
	if err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]any{"error": map[string]any{"message": "failed to read upstream response"}})
		return
	}
	latencyMs := time.Since(start).Milliseconds()

	var respMeta struct {
		Model string `json:"model"`
	}
	_ = json.Unmarshal(respBytes, &respMeta)
	modelUsed := respMeta.Model
	if modelUsed == "" {
		modelUsed = effectiveModel
	}

	promptTok, cacheReadTok, compTok := llmwire.ExtractOpenAIResponsesUsageDetailed(respBytes)
	var costUSD float64
	if promptTok > 0 || cacheReadTok > 0 || compTok > 0 {
		costUSD = pricing.EstimateDetailedCostUSD(modelUsed, pricing.TokenUsage{
			UncachedInputTokens: promptTok,
			CacheReadTokens:     cacheReadTok,
			OutputTokens:        compTok,
		})
	} else if upstreamResp.StatusCode >= 200 && upstreamResp.StatusCode < 300 {
		promptTok, compTok, costUSD = pricing.EstimateFallback(modelUsed, len(forwardBody), len(respBytes))
	}

	extractedTools := llmwire.ExtractOpenAIResponsesToolCalls(respBytes)
	var firstToolName, firstToolArgs string
	allRecorded := make([]protocol.RecordedToolCall, 0, len(extractedTools))
	for _, tc := range extractedTools {
		canon := policy.CanonicalizeJSON(tc.ArgsJSON)
		if firstToolName == "" {
			firstToolName = tc.Name
			firstToolArgs = canon
		}
		allRecorded = append(allRecorded, protocol.RecordedToolCall{ID: tc.ID, Name: tc.Name, Args: canon})
	}

	turnStatus := "ok"
	turnMsg := ""
	if upstreamResp.StatusCode >= 400 {
		turnStatus = fmt.Sprintf("http_%d", upstreamResp.StatusCode)
		turnMsg = fmt.Sprintf("Upstream returned HTTP %d (no tokens billed)", upstreamResp.StatusCode)
	}

	ev := p.engine.RecordTurn(fuses.TurnRecordInput{
		RunID:            runID,
		ParentRunID:      parentRunID,
		Tenant:           tenant,
		Agent:            agent,
		Env:              env,
		Model:            modelUsed,
		PromptTokens:     promptTok,
		CacheReadTokens:  cacheReadTok,
		CompletionTokens: compTok,
		CostUSD:          costUSD,
		LatencyMs:        latencyMs,
		ToolName:         firstToolName,
		ToolArgs:         firstToolArgs,
		ToolCalls:        allRecorded,
		PromptPreview:    llmwire.ExtractPromptPreview(rawBody, "openai", llmwire.DefaultPayloadPreviewLimit),
		ResponsePreview:  llmwire.ExtractResponsePreview(respBytes, upstreamResp.StatusCode, "openai", llmwire.DefaultPayloadPreviewLimit),
		Kind:             "llm_response",
		Status:           turnStatus,
		Message:          turnMsg,
	})
	modifiedBody := respBytes
	for _, tc := range extractedTools {
		dec, toolTrip := p.engine.CheckToolCall(runID, tenant, agent, tc.ID, tc.Name, tc.ArgsJSON)
		if toolTrip != nil {
			p.emitRunToCloud(runID, nil)
			writeTripError(w, toolTrip)
			return
		}
		if dec.Action == "require_approval" {
			out := p.resolveToolApproval(r.Context(), runID, tenant, agent, modelUsed, tc.Name, tc.ArgsJSON, dec.Rule, false)
			if !out.allowed {
				writeTripError(w, out.trip)
				return
			}
			if out.editedArgs != "" {
				rewritten, ok := llmwire.RewriteOpenAIResponsesToolCallArgs(modifiedBody, tc.ID, tc.Name, out.editedArgs)
				if !ok {
					writeTripError(w, editApplyFailedError(runID, tc.Name))
					return
				}
				modifiedBody = rewritten
				w.Header().Set("X-Fusebox-Args-Edited", "true")
			}
		}
	}

	p.emitRunToCloud(runID, &ev)
	llmwire.CopyUpstreamHeaders(w, upstreamResp.Header)
	ct := upstreamResp.Header.Get("Content-Type")
	if ct == "" {
		ct = "application/json"
	}
	w.Header().Set("Content-Type", ct)
	w.Header().Set("X-Fusebox-Run-Id", runID)
	w.Header().Set("X-Fusebox-Decision", "ALLOWED")
	w.WriteHeader(upstreamResp.StatusCode)
	_, _ = w.Write(modifiedBody)
}

// handleGeminiGenerate proxies Google Gemini /v1beta/models/{model}:generateContent
// and :streamGenerateContent calls through all 3 Fusebox circuit breakers.
func (p *Proxy) handleGeminiGenerate(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	runID, parentRunID, tenant, agent, env := extractHeadersWithParent(r)
	w.Header().Set(protocol.HeaderRunID, runID)

	rawBody, err := readBoundedBody(r.Body, maxProxyBodyBytes)
	if err != nil {
		if errors.Is(err, errBodyTooLarge) {
			writeJSON(w, http.StatusRequestEntityTooLarge, map[string]any{"error": map[string]any{"code": "payload_too_large", "message": "request body exceeds 16 MiB limit"}})
			return
		}
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": map[string]any{"message": "failed to read request body"}})
		return
	}

	model := llmwire.ExtractGeminiModelFromPath(r.URL.Path)
	if model == "" {
		model = "gemini-2.5-pro"
	}

	rawHist := llmwire.ExtractGeminiHistoryTools(rawBody)
	historyCalls := make([]fuses.ToolCallInput, 0, len(rawHist))
	for _, h := range rawHist {
		historyCalls = append(historyCalls, fuses.ToolCallInput{ID: h.ID, Name: h.Name, ArgsJSON: h.ArgsJSON})
	}

	preDec, trip := p.engine.CheckPreRequest(fuses.PreRequestInput{
		RunID:            runID,
		ParentRunID:      parentRunID,
		Tenant:           tenant,
		Agent:            agent,
		Env:              env,
		Model:            model,
		RawBody:          string(rawBody),
		HistoryToolCalls: historyCalls,
	})
	if trip != nil {
		p.emitRunToCloud(runID, nil)
		writeTripError(w, trip)
		return
	}

	forwardPath := r.URL.Path
	effectiveModel := preDec.EffectiveModel
	if effectiveModel == "" {
		effectiveModel = model
	}
	if preDec.Downgraded {
		forwardPath = llmwire.RewriteGeminiModelInPath(r.URL.Path, effectiveModel)
		w.Header().Set(protocol.HeaderDowngradedModel, effectiveModel)
	}

	resID, resTrip := p.engine.ReserveBudget(runID, parentRunID, tenant, agent, env, effectiveModel, estimatePreCallReserveUSD(effectiveModel, len(rawBody)))
	if resTrip != nil {
		p.emitRunToCloud(runID, nil)
		writeTripError(w, resTrip)
		return
	}
	defer p.engine.ReleaseReservation(runID, parentRunID, resID)

	upstreamResp, err := p.forwardProviderUpstream(r.Context(), r, "gemini", forwardPath, rawBody)
	if err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]any{
			"error": map[string]any{
				"code":    protocol.ErrCodeUpstreamError,
				"message": fmt.Sprintf("upstream gemini request failed: %v", err),
			},
		})
		return
	}
	defer upstreamResp.Body.Close()

	if strings.Contains(strings.ToLower(upstreamResp.Header.Get("Content-Type")), "text/event-stream") {
		p.streamProviderPassthrough(r.Context(), w, upstreamResp, "gemini", runID, parentRunID, tenant, agent, env, effectiveModel, len(rawBody), llmwire.ExtractPromptPreview(rawBody, "gemini", llmwire.DefaultPayloadPreviewLimit), start)
		return
	}

	respBytes, err := io.ReadAll(io.LimitReader(upstreamResp.Body, 16*1024*1024))
	if err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]any{"error": map[string]any{"message": "failed to read upstream response"}})
		return
	}
	latencyMs := time.Since(start).Milliseconds()

	promptTok, cacheReadTok, compTok := llmwire.ExtractGeminiUsageDetailed(respBytes)
	var costUSD float64
	if promptTok > 0 || cacheReadTok > 0 || compTok > 0 {
		costUSD = pricing.EstimateDetailedCostUSD(effectiveModel, pricing.TokenUsage{
			UncachedInputTokens: promptTok,
			CacheReadTokens:     cacheReadTok,
			OutputTokens:        compTok,
		})
	} else if upstreamResp.StatusCode >= 200 && upstreamResp.StatusCode < 300 {
		promptTok, compTok, costUSD = pricing.EstimateFallback(effectiveModel, len(rawBody), len(respBytes))
	}

	extractedTools := llmwire.ExtractGeminiFunctionCalls(respBytes)
	var firstToolName, firstToolArgs string
	allRecorded := make([]protocol.RecordedToolCall, 0, len(extractedTools))
	for _, tc := range extractedTools {
		canon := policy.CanonicalizeJSON(tc.ArgsJSON)
		if firstToolName == "" {
			firstToolName = tc.Name
			firstToolArgs = canon
		}
		allRecorded = append(allRecorded, protocol.RecordedToolCall{ID: tc.ID, Name: tc.Name, Args: canon})
	}

	turnStatus := "ok"
	turnMsg := ""
	if upstreamResp.StatusCode >= 400 {
		turnStatus = fmt.Sprintf("http_%d", upstreamResp.StatusCode)
		turnMsg = fmt.Sprintf("Upstream returned HTTP %d (no tokens billed)", upstreamResp.StatusCode)
	}

	ev := p.engine.RecordTurn(fuses.TurnRecordInput{
		RunID:            runID,
		ParentRunID:      parentRunID,
		Tenant:           tenant,
		Agent:            agent,
		Env:              env,
		Model:            effectiveModel,
		PromptTokens:     promptTok,
		CacheReadTokens:  cacheReadTok,
		CompletionTokens: compTok,
		CostUSD:          costUSD,
		LatencyMs:        latencyMs,
		ToolName:         firstToolName,
		ToolArgs:         firstToolArgs,
		ToolCalls:        allRecorded,
		PromptPreview:    llmwire.ExtractPromptPreview(rawBody, "gemini", llmwire.DefaultPayloadPreviewLimit),
		ResponsePreview:  llmwire.ExtractResponsePreview(respBytes, upstreamResp.StatusCode, "gemini", llmwire.DefaultPayloadPreviewLimit),
		Kind:             "llm_response",
		Status:           turnStatus,
		Message:          turnMsg,
	})
	modifiedBody := respBytes
	for _, tc := range extractedTools {
		dec, toolTrip := p.engine.CheckToolCall(runID, tenant, agent, tc.ID, tc.Name, tc.ArgsJSON)
		if toolTrip != nil {
			p.emitRunToCloud(runID, nil)
			writeTripError(w, toolTrip)
			return
		}
		if dec.Action == "require_approval" {
			out := p.resolveToolApproval(r.Context(), runID, tenant, agent, effectiveModel, tc.Name, tc.ArgsJSON, dec.Rule, false)
			if !out.allowed {
				writeTripError(w, out.trip)
				return
			}
			if out.editedArgs != "" {
				rewritten, ok := llmwire.RewriteGeminiFunctionCallArgs(modifiedBody, tc.ID, tc.Name, out.editedArgs)
				if !ok {
					writeTripError(w, editApplyFailedError(runID, tc.Name))
					return
				}
				modifiedBody = rewritten
				w.Header().Set("X-Fusebox-Args-Edited", "true")
			}
		}
	}

	p.emitRunToCloud(runID, &ev)
	llmwire.CopyUpstreamHeaders(w, upstreamResp.Header)
	ct := upstreamResp.Header.Get("Content-Type")
	if ct == "" {
		ct = "application/json"
	}
	w.Header().Set("Content-Type", ct)
	w.Header().Set("X-Fusebox-Run-Id", runID)
	w.Header().Set("X-Fusebox-Decision", "ALLOWED")
	w.WriteHeader(upstreamResp.StatusCode)
	_, _ = w.Write(modifiedBody)
}
