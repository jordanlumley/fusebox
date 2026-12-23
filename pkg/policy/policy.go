package policy

import (
	"encoding/json"
	"fmt"
	"os"
	"path"
	"regexp"
	"strconv"
	"strings"
	"sync"

	"github.com/jordanlumley/fusebox/pkg/protocol"
)

var compiledRegexCache sync.Map // map[string]*regexp.Regexp

func compileCachedRegexp(pattern string) (*regexp.Regexp, error) {
	if cached, ok := compiledRegexCache.Load(pattern); ok {
		return cached.(*regexp.Regexp), nil
	}
	re, err := regexp.Compile(pattern)
	if err != nil {
		return nil, err
	}
	compiledRegexCache.Store(pattern, re)
	return re, nil
}

// Type aliases onto pkg/protocol so policy types have a single source of truth.
type (
	Policy                = protocol.Policy
	LimitsConfig          = protocol.LimitsConfig
	LoopDetectionConfig   = protocol.LoopDetectionConfig
	TenantDowngradeConfig = protocol.TenantDowngradeConfig
	DLPConfig             = protocol.DLPConfig
	ToolRule              = protocol.ToolRule
)

// DefaultPolicy returns the standard Fusebox production policy matching fusebox.yaml.
func DefaultPolicy() Policy {
	return Policy{
		Limits: LimitsConfig{
			MaxUSDPerRun:    2.00,
			MaxUSDPerMinute: 0.75,
			MaxTurnsPerRun:  20,
			MaxTokensPerRun: 120000,
		},
		LoopDetection: LoopDetectionConfig{
			MaxIdenticalToolCalls: 3,
			DetectOscillation:     true,
			SimilarityThreshold:   0.88,
		},
		TenantDowngrade: TenantDowngradeConfig{
			Enabled:                  true,
			MonthlySpendThresholdUSD: 250.00,
			FallbackModel:            "gpt-4o-mini",
		},
		DLP: DLPConfig{
			BlockSecretsEgress: true,
			RedactPIIInLogs:    true,
		},
		Tools: []ToolRule{
			{
				Name:          "block-destructive-sql",
				Match:         "run_sql",
				WhenArgsMatch: `(?i)\b(DROP|DELETE|TRUNCATE|ALTER)\b`,
				Action:        "deny",
				Reason:        "Destructive SQL statements are blocked by policy",
			},
			{
				Name:      "approve-high-refund",
				Match:     "issue_refund",
				WhenArgGt: "amount_usd:500",
				Action:    "require_approval",
				Reason:    "Refunds above $500 require Finance/Ops approval",
			},
			{
				Name:   "approve-prod-deploy",
				Match:  "deploy_production",
				Action: "require_approval",
				Reason: "Production deployments require engineer approval",
			},
		},
	}
}

// LoadFile reads and parses a YAML policy file from disk.
func LoadFile(filePath string) (Policy, error) {
	data, err := os.ReadFile(filePath)
	if err != nil {
		return Policy{}, fmt.Errorf("read policy file %s: %w", filePath, err)
	}
	return ParseYAML(data)
}

// ParseYAML parses a Fusebox YAML policy document without any external YAML library.
func ParseYAML(data []byte) (Policy, error) {
	p := DefaultPolicy()
	sawToolsSection := false

	lines := strings.Split(string(data), "\n")
	section := ""
	var currentTool *ToolRule

	flushTool := func() {
		if currentTool != nil {
			p.Tools = append(p.Tools, *currentTool)
			currentTool = nil
		}
	}

	for lineNum, raw := range lines {
		line := strings.TrimRight(raw, "\r")
		cleaned := stripComment(line)
		trimmed := strings.TrimSpace(cleaned)
		if trimmed == "" {
			continue
		}

		indent := countLeadingSpaces(cleaned)
		if indent == 0 {
			flushTool()
			key, val, ok := splitKeyVal(trimmed)
			if !ok {
				return Policy{}, fmt.Errorf("line %d: invalid top-level entry %q", lineNum+1, trimmed)
			}
			section = key
			if section == "tools" {
				sawToolsSection = true
				p.Tools = nil
				if val == "[]" {
					p.Tools = []ToolRule{}
				}
			}
			continue
		}

		switch section {
		case "limits":
			key, val, ok := splitKeyVal(trimmed)
			if !ok {
				return Policy{}, fmt.Errorf("line %d: expected key: value in limits", lineNum+1)
			}
			switch key {
			case "max_usd_per_run":
				f, err := strconv.ParseFloat(val, 64)
				if err != nil {
					return Policy{}, fmt.Errorf("line %d: invalid max_usd_per_run: %w", lineNum+1, err)
				}
				p.Limits.MaxUSDPerRun = f
			case "max_usd_per_minute":
				f, err := strconv.ParseFloat(val, 64)
				if err != nil {
					return Policy{}, fmt.Errorf("line %d: invalid max_usd_per_minute: %w", lineNum+1, err)
				}
				p.Limits.MaxUSDPerMinute = f
			case "max_turns_per_run":
				n, err := strconv.Atoi(val)
				if err != nil {
					return Policy{}, fmt.Errorf("line %d: invalid max_turns_per_run: %w", lineNum+1, err)
				}
				p.Limits.MaxTurnsPerRun = n
			case "max_tokens_per_run":
				n, err := strconv.Atoi(val)
				if err != nil {
					return Policy{}, fmt.Errorf("line %d: invalid max_tokens_per_run: %w", lineNum+1, err)
				}
				p.Limits.MaxTokensPerRun = n
			}

		case "loop_detection":
			key, val, ok := splitKeyVal(trimmed)
			if !ok {
				return Policy{}, fmt.Errorf("line %d: expected key: value in loop_detection", lineNum+1)
			}
			switch key {
			case "max_identical_tool_calls":
				n, err := strconv.Atoi(val)
				if err != nil {
					return Policy{}, fmt.Errorf("line %d: invalid max_identical_tool_calls: %w", lineNum+1, err)
				}
				p.LoopDetection.MaxIdenticalToolCalls = n
			case "detect_oscillation":
				b, err := strconv.ParseBool(strings.ToLower(val))
				if err != nil {
					return Policy{}, fmt.Errorf("line %d: invalid detect_oscillation: %w", lineNum+1, err)
				}
				p.LoopDetection.DetectOscillation = b
			case "similarity_threshold":
				f, err := strconv.ParseFloat(val, 64)
				if err != nil {
					return Policy{}, fmt.Errorf("line %d: invalid similarity_threshold: %w", lineNum+1, err)
				}
				p.LoopDetection.SimilarityThreshold = f
			}

		case "tenant_downgrade":
			key, val, ok := splitKeyVal(trimmed)
			if !ok {
				return Policy{}, fmt.Errorf("line %d: expected key: value in tenant_downgrade", lineNum+1)
			}
			switch key {
			case "enabled":
				b, err := strconv.ParseBool(strings.ToLower(val))
				if err != nil {
					return Policy{}, fmt.Errorf("line %d: invalid enabled: %w", lineNum+1, err)
				}
				p.TenantDowngrade.Enabled = b
			case "monthly_spend_threshold_usd":
				f, err := strconv.ParseFloat(val, 64)
				if err != nil {
					return Policy{}, fmt.Errorf("line %d: invalid monthly_spend_threshold_usd: %w", lineNum+1, err)
				}
				p.TenantDowngrade.MonthlySpendThresholdUSD = f
			case "fallback_model":
				p.TenantDowngrade.FallbackModel = unquoteYAML(val)
			}

		case "dlp":
			key, val, ok := splitKeyVal(trimmed)
			if !ok {
				return Policy{}, fmt.Errorf("line %d: expected key: value in dlp", lineNum+1)
			}
			switch key {
			case "block_secrets_egress":
				b, err := strconv.ParseBool(strings.ToLower(val))
				if err != nil {
					return Policy{}, fmt.Errorf("line %d: invalid block_secrets_egress: %w", lineNum+1, err)
				}
				p.DLP.BlockSecretsEgress = b
			case "redact_pii_in_logs":
				b, err := strconv.ParseBool(strings.ToLower(val))
				if err != nil {
					return Policy{}, fmt.Errorf("line %d: invalid redact_pii_in_logs: %w", lineNum+1, err)
				}
				p.DLP.RedactPIIInLogs = b
			}

		case "tools":
			if strings.HasPrefix(trimmed, "- ") || trimmed == "-" {
				flushTool()
				currentTool = &ToolRule{}
				rest := strings.TrimSpace(strings.TrimPrefix(trimmed, "-"))
				if rest != "" {
					key, val, ok := splitKeyVal(rest)
					if !ok {
						return Policy{}, fmt.Errorf("line %d: invalid list item in tools", lineNum+1)
					}
					assignToolField(currentTool, key, unquoteYAML(val))
				}
			} else {
				if currentTool == nil {
					return Policy{}, fmt.Errorf("line %d: tool field before list item '-'", lineNum+1)
				}
				key, val, ok := splitKeyVal(trimmed)
				if !ok {
					return Policy{}, fmt.Errorf("line %d: invalid tool field %q", lineNum+1, trimmed)
				}
				assignToolField(currentTool, key, unquoteYAML(val))
			}
		}
	}

	flushTool()
	if sawToolsSection && p.Tools == nil {
		p.Tools = []ToolRule{}
	}

	if err := Validate(p); err != nil {
		return Policy{}, err
	}
	return p, nil
}

// Validate verifies that numeric limits, tool rule actions, and regexes are valid.
func Validate(p Policy) error {
	if p.Limits.MaxUSDPerRun < 0 {
		return fmt.Errorf("limits.max_usd_per_run must be >= 0")
	}
	if p.Limits.MaxUSDPerMinute < 0 {
		return fmt.Errorf("limits.max_usd_per_minute must be >= 0")
	}
	if p.Limits.MaxTurnsPerRun < 0 {
		return fmt.Errorf("limits.max_turns_per_run must be >= 0")
	}
	if p.Limits.MaxTokensPerRun < 0 {
		return fmt.Errorf("limits.max_tokens_per_run must be >= 0")
	}
	if p.LoopDetection.SimilarityThreshold < 0 || p.LoopDetection.SimilarityThreshold > 1 {
		return fmt.Errorf("loop_detection.similarity_threshold must be between 0 and 1")
	}
	for i, rule := range p.Tools {
		if rule.Name == "" {
			return fmt.Errorf("tools[%d]: name is required", i)
		}
		if rule.Match == "" {
			return fmt.Errorf("tools[%d] (%s): match is required", i, rule.Name)
		}
		switch rule.Action {
		case "deny", "require_approval", "allow":
		default:
			return fmt.Errorf("tools[%d] (%s): invalid action %q", i, rule.Name, rule.Action)
		}
		if rule.WhenArgsMatch != "" {
			if _, err := regexp.Compile(rule.WhenArgsMatch); err != nil {
				return fmt.Errorf("tools[%d] (%s): invalid when_args_match regex: %w", i, rule.Name, err)
			}
		}
		if rule.WhenArgGt != "" {
			if _, _, err := parseArgGt(rule.WhenArgGt); err != nil {
				return fmt.Errorf("tools[%d] (%s): %w", i, rule.Name, err)
			}
		}
	}
	return nil
}

// MatchToolName checks whether a tool name matches a rule's match pattern (exact, glob, or regex).
func MatchToolName(r ToolRule, toolName string) bool {
	if r.Match == "*" || r.Match == toolName {
		return true
	}
	if len(r.Match) > 2 && strings.HasPrefix(r.Match, "/") && strings.HasSuffix(r.Match, "/") {
		if re, err := compileCachedRegexp(r.Match[1 : len(r.Match)-1]); err == nil {
			return re.MatchString(toolName)
		}
	}
	if strings.HasPrefix(r.Match, "^") || strings.HasPrefix(r.Match, "(?") {
		if re, err := compileCachedRegexp(r.Match); err == nil {
			return re.MatchString(toolName)
		}
	}
	if strings.ContainsAny(r.Match, "*?[") {
		if ok, err := path.Match(r.Match, toolName); err == nil && ok {
			return true
		}
	}
	return false
}

// EvaluateToolCall evaluates all ToolRules in order against a tool invocation.
func EvaluateToolCall(p Policy, toolName string, argsJSON string) (string, *ToolRule) {
	canonical := CanonicalizeJSON(argsJSON)
	var parsed any
	_ = json.Unmarshal([]byte(argsJSON), &parsed)

	for i := range p.Tools {
		rule := p.Tools[i]
		if !MatchToolName(rule, toolName) {
			continue
		}
		if rule.WhenArgsMatch != "" {
			re, err := compileCachedRegexp(rule.WhenArgsMatch)
			if err != nil {
				continue
			}
			if !re.MatchString(canonical) && !re.MatchString(argsJSON) {
				continue
			}
		}
		if rule.WhenArgGt != "" {
			field, threshold, err := parseArgGt(rule.WhenArgGt)
			if err != nil {
				continue
			}
			val, found := findNumericField(parsed, field)
			if !found || val <= threshold {
				continue
			}
		}
		ruleCopy := rule
		return rule.Action, &ruleCopy
	}
	return "allow", nil
}

// CanonicalizeJSON normalizes a JSON string so map keys are sorted deterministically.
func CanonicalizeJSON(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "{}"
	}
	var v any
	if err := json.Unmarshal([]byte(trimmed), &v); err != nil {
		return trimmed
	}
	b, err := json.Marshal(v)
	if err != nil {
		return trimmed
	}
	return string(b)
}

// ExtractNumericField searches a JSON string for a numeric field by key or dotted path.
func ExtractNumericField(argsJSON, field string) (float64, bool) {
	var parsed any
	if err := json.Unmarshal([]byte(argsJSON), &parsed); err != nil {
		return 0, false
	}
	return findNumericField(parsed, field)
}

func assignToolField(t *ToolRule, key, val string) {
	switch key {
	case "name":
		t.Name = val
	case "match":
		t.Match = val
	case "when_args_match":
		t.WhenArgsMatch = val
	case "when_arg_gt":
		t.WhenArgGt = val
	case "action":
		t.Action = val
	case "reason":
		t.Reason = val
	}
}

func stripComment(line string) string {
	inSingle := false
	inDouble := false
	for i := 0; i < len(line); i++ {
		ch := line[i]
		if ch == '\'' && !inDouble {
			inSingle = !inSingle
		} else if ch == '"' && !inSingle {
			if i == 0 || line[i-1] != '\\' {
				inDouble = !inDouble
			}
		} else if ch == '#' && !inSingle && !inDouble {
			if i == 0 || line[i-1] == ' ' || line[i-1] == '\t' {
				return line[:i]
			}
		}
	}
	return line
}

func countLeadingSpaces(s string) int {
	n := 0
	for i := 0; i < len(s); i++ {
		if s[i] == ' ' {
			n++
		} else if s[i] == '\t' {
			n += 2
		} else {
			break
		}
	}
	return n
}

func splitKeyVal(s string) (string, string, bool) {
	idx := strings.IndexByte(s, ':')
	if idx <= 0 {
		return "", "", false
	}
	key := strings.TrimSpace(s[:idx])
	val := strings.TrimSpace(s[idx+1:])
	return key, val, true
}

func unquoteYAML(s string) string {
	s = strings.TrimSpace(s)
	if len(s) >= 2 {
		if s[0] == '"' && s[len(s)-1] == '"' {
			if u, err := strconv.Unquote(s); err == nil {
				return u
			}
			return s[1 : len(s)-1]
		}
		if s[0] == '\'' && s[len(s)-1] == '\'' {
			return strings.ReplaceAll(s[1:len(s)-1], "''", "'")
		}
	}
	return s
}

func parseArgGt(expr string) (string, float64, error) {
	idx := strings.LastIndexByte(expr, ':')
	if idx <= 0 || idx == len(expr)-1 {
		return "", 0, fmt.Errorf("invalid when_arg_gt %q (expected field:threshold)", expr)
	}
	field := strings.TrimSpace(expr[:idx])
	val, err := strconv.ParseFloat(strings.TrimSpace(expr[idx+1:]), 64)
	if err != nil {
		return "", 0, fmt.Errorf("invalid when_arg_gt threshold in %q: %w", expr, err)
	}
	return field, val, nil
}

func findNumericField(node any, field string) (float64, bool) {
	if node == nil {
		return 0, false
	}
	if strings.Contains(field, ".") {
		parts := strings.Split(field, ".")
		cur := node
		ok := true
		for _, part := range parts {
			m, isMap := cur.(map[string]any)
			if !isMap {
				ok = false
				break
			}
			next, exists := m[part]
			if !exists {
				ok = false
				break
			}
			cur = next
		}
		if ok {
			if n, valid := toFloat64(cur); valid {
				return n, true
			}
		}
	}

	switch v := node.(type) {
	case map[string]any:
		if raw, exists := v[field]; exists {
			if n, ok := toFloat64(raw); ok {
				return n, true
			}
		}
		for _, child := range v {
			if n, ok := findNumericField(child, field); ok {
				return n, true
			}
		}
	case []any:
		for _, item := range v {
			if n, ok := findNumericField(item, field); ok {
				return n, true
			}
		}
	}
	return 0, false
}

func toFloat64(v any) (float64, bool) {
	switch n := v.(type) {
	case float64:
		return n, true
	case int:
		return float64(n), true
	case int64:
		return float64(n), true
	case json.Number:
		f, err := n.Float64()
		return f, err == nil
	case string:
		f, err := strconv.ParseFloat(strings.TrimSpace(n), 64)
		return f, err == nil
	default:
		return 0, false
	}
}
