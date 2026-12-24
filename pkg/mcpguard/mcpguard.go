package mcpguard

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path"
	"sort"
	"strings"
)

// DietStats summarizes MCP tools/list allowlist filtering and context-token savings.
type DietStats struct {
	OriginalTools  int `json:"original_tools"`
	AllowedTools   int `json:"allowed_tools"`
	RemovedTools   int `json:"removed_tools"`
	OriginalBytes  int `json:"original_bytes"`
	FilteredBytes  int `json:"filtered_bytes"`
	BytesSaved     int `json:"bytes_saved"`
	EstTokensSaved int `json:"est_tokens_saved"`
}

// Lockfile represents a pinned fusebox.lock manifest of MCP tool definitions.
type Lockfile struct {
	Version int               `json:"version"`
	Tools   map[string]string `json:"tools"` // tool_name -> sha256(canonical definition)
}

// DriftResult reports the outcome of verifying a live tools/list payload against fusebox.lock.
type DriftResult struct {
	Verified     bool     `json:"verified"`
	Updated      bool     `json:"updated,omitempty"`
	ToolCount    int      `json:"tool_count"`
	AddedTools   []string `json:"added_tools,omitempty"`
	ChangedTools []string `json:"changed_tools,omitempty"`
	RemovedTools []string `json:"removed_tools,omitempty"`
}

// HasDrift returns true when any live tool was added or modified relative to the lockfile.
func (d DriftResult) HasDrift() bool {
	return len(d.AddedTools) > 0 || len(d.ChangedTools) > 0
}

// Summary returns a concise human-readable drift explanation.
func (d DriftResult) Summary() string {
	var parts []string
	if len(d.ChangedTools) > 0 {
		parts = append(parts, fmt.Sprintf("changed: %s", strings.Join(d.ChangedTools, ", ")))
	}
	if len(d.AddedTools) > 0 {
		parts = append(parts, fmt.Sprintf("added: %s", strings.Join(d.AddedTools, ", ")))
	}
	if len(d.RemovedTools) > 0 {
		parts = append(parts, fmt.Sprintf("removed: %s", strings.Join(d.RemovedTools, ", ")))
	}
	return strings.Join(parts, "; ")
}

// MatchesAny reports whether toolName matches any glob pattern in patterns.
func MatchesAny(toolName string, patterns []string) bool {
	name := strings.TrimSpace(toolName)
	for _, raw := range patterns {
		pat := strings.TrimSpace(raw)
		if pat == "" {
			continue
		}
		if pat == "*" || pat == name {
			return true
		}
		if ok, err := path.Match(pat, name); err == nil && ok {
			return true
		}
	}
	return false
}

// FilterToolsList removes tools not matching allowPatterns from an MCP JSON-RPC 2.0
// tools/list response, returning the slimmed JSON payload and exact byte/token savings.
func FilterToolsList(rawResp []byte, allowPatterns []string) ([]byte, DietStats, error) {
	if len(allowPatterns) == 0 {
		return rawResp, DietStats{}, nil
	}
	var doc map[string]any
	if err := json.Unmarshal(rawResp, &doc); err != nil {
		return rawResp, DietStats{}, fmt.Errorf("parse tools/list response: %w", err)
	}
	resObj, ok := doc["result"].(map[string]any)
	if !ok {
		return rawResp, DietStats{}, nil
	}
	rawTools, ok := resObj["tools"].([]any)
	if !ok {
		return rawResp, DietStats{}, nil
	}

	filtered := make([]any, 0, len(rawTools))
	for _, item := range rawTools {
		m, ok := item.(map[string]any)
		if !ok {
			continue
		}
		name, _ := m["name"].(string)
		if MatchesAny(name, allowPatterns) {
			filtered = append(filtered, item)
		}
	}

	resObj["tools"] = filtered
	out, err := json.Marshal(doc)
	if err != nil {
		return rawResp, DietStats{}, fmt.Errorf("marshal filtered tools/list: %w", err)
	}

	savedBytes := len(rawResp) - len(out)
	if savedBytes < 0 {
		savedBytes = 0
	}
	stats := DietStats{
		OriginalTools:  len(rawTools),
		AllowedTools:   len(filtered),
		RemovedTools:   len(rawTools) - len(filtered),
		OriginalBytes:  len(rawResp),
		FilteredBytes:  len(out),
		BytesSaved:     savedBytes,
		EstTokensSaved: savedBytes / 4,
	}
	return out, stats, nil
}

// HashToolsList extracts canonical SHA-256 hashes for every tool definition in an MCP tools/list response.
func HashToolsList(rawResp []byte) (map[string]string, error) {
	var doc map[string]any
	if err := json.Unmarshal(rawResp, &doc); err != nil {
		return nil, fmt.Errorf("parse tools/list response: %w", err)
	}
	resObj, ok := doc["result"].(map[string]any)
	if !ok {
		return nil, nil
	}
	rawTools, ok := resObj["tools"].([]any)
	if !ok {
		return nil, nil
	}

	hashes := make(map[string]string, len(rawTools))
	for _, item := range rawTools {
		m, ok := item.(map[string]any)
		if !ok {
			continue
		}
		name, _ := m["name"].(string)
		name = strings.TrimSpace(name)
		if name == "" {
			continue
		}
		// Hash full normalized tool definition (name, description, inputSchema, outputSchema, annotations).
		canonical, err := json.Marshal(m)
		if err != nil {
			return nil, err
		}
		sum := sha256.Sum256(canonical)
		hashes[name] = "sha256:" + hex.EncodeToString(sum[:])
	}
	return hashes, nil
}

// VerifyOrUpdateLock verifies a live MCP tools/list response against lockPath.
// If update is true, it writes/updates the lockfile with the live hashes.
// If update is false and lockPath exists, any added or changed tool triggers drift (fail closed).
func VerifyOrUpdateLock(rawResp []byte, lockPath string, update bool) (DriftResult, error) {
	live, err := HashToolsList(rawResp)
	if err != nil {
		return DriftResult{}, err
	}
	if len(live) == 0 {
		return DriftResult{Verified: true}, nil
	}

	if update {
		lf := Lockfile{Version: 1, Tools: live}
		data, err := json.MarshalIndent(lf, "", "  ")
		if err != nil {
			return DriftResult{}, err
		}
		data = append(data, '\n')
		if err := os.WriteFile(lockPath, data, 0o600); err != nil {
			return DriftResult{}, fmt.Errorf("write lockfile %s: %w", lockPath, err)
		}
		return DriftResult{Verified: true, Updated: true, ToolCount: len(live)}, nil
	}

	rawLock, err := os.ReadFile(lockPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return DriftResult{}, fmt.Errorf("lockfile %s does not exist (run with --mcp-lock-update to create it)", lockPath)
		}
		return DriftResult{}, fmt.Errorf("read lockfile %s: %w", lockPath, err)
	}
	var lf Lockfile
	if err := json.Unmarshal(rawLock, &lf); err != nil {
		return DriftResult{}, fmt.Errorf("parse lockfile %s: %w", lockPath, err)
	}

	var added, changed, removed []string
	for name, liveHash := range live {
		pinnedHash, ok := lf.Tools[name]
		if !ok {
			added = append(added, name)
		} else if pinnedHash != liveHash {
			changed = append(changed, name)
		}
	}
	for name := range lf.Tools {
		if _, ok := live[name]; !ok {
			removed = append(removed, name)
		}
	}
	sort.Strings(added)
	sort.Strings(changed)
	sort.Strings(removed)

	res := DriftResult{
		Verified:     len(added) == 0 && len(changed) == 0,
		ToolCount:    len(live),
		AddedTools:   added,
		ChangedTools: changed,
		RemovedTools: removed,
	}
	return res, nil
}
