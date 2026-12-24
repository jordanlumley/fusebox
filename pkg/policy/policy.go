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
	PolicyScope           = protocol.PolicyScope
	LimitsConfig          = protocol.LimitsConfig
	LoopDetectionConfig   = protocol.LoopDetectionConfig
	TenantDowngradeConfig = protocol.TenantDowngradeConfig
	DLPConfig             = protocol.DLPConfig
	DLPPattern            = protocol.DLPPattern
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
			ProviderFallbacks: map[string]string{
				"openai":    "gpt-4o-mini",
				"anthropic": "claude-3-5-haiku",
				"google":    "gemini-2.5-flash",
			},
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
	subSection := ""
	var currentTool *ToolRule
	var currentDLPPattern *DLPPattern
	var currentScope *PolicyScope
	var currentScopeTool *ToolRule

	flushTool := func() {
		if currentTool != nil {
			p.Tools = append(p.Tools, *currentTool)
			currentTool = nil
		}
	}
	flushDLPPattern := func() {
		if currentDLPPattern != nil {
			p.DLP.CustomPatterns = append(p.DLP.CustomPatterns, *currentDLPPattern)
			currentDLPPattern = nil
		}
	}
	flushScopeTool := func() {
		if currentScopeTool != nil && currentScope != nil {
			currentScope.Tools = append(currentScope.Tools, *currentScopeTool)
			currentScopeTool = nil
		}
	}
	flushScope := func() {
		flushScopeTool()
		if currentScope != nil {
			p.Scopes = append(p.Scopes, *currentScope)
			currentScope = nil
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
			flushDLPPattern()
			flushScope()
			subSection = ""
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
			if section == "scopes" {
				p.Scopes = nil
				if val == "[]" {
					p.Scopes = []PolicyScope{}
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
			if indent >= 4 && subSection == "provider_fallbacks" {
				if p.TenantDowngrade.ProviderFallbacks == nil {
					p.TenantDowngrade.ProviderFallbacks = map[string]string{}
				}
				p.TenantDowngrade.ProviderFallbacks[strings.ToLower(key)] = unquoteYAML(val)
				continue
			}
			subSection = ""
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
			case "provider_fallbacks":
				subSection = "provider_fallbacks"
				p.TenantDowngrade.ProviderFallbacks = map[string]string{}
			}

		case "dlp":
			if indent >= 4 && subSection == "custom_patterns" {
				if strings.HasPrefix(trimmed, "- ") || trimmed == "-" {
					flushDLPPattern()
					currentDLPPattern = &DLPPattern{Action: "block"}
					rest := strings.TrimSpace(strings.TrimPrefix(trimmed, "-"))
					if rest != "" {
						k, v, ok := splitKeyVal(rest)
						if ok {
							assignDLPField(currentDLPPattern, k, unquoteYAML(v))
						}
					}
				} else if currentDLPPattern != nil {
					k, v, ok := splitKeyVal(trimmed)
					if ok {
						assignDLPField(currentDLPPattern, k, unquoteYAML(v))
					}
				}
				continue
			}
			flushDLPPattern()
			subSection = ""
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
			case "disable_payload_capture":
				b, err := strconv.ParseBool(strings.ToLower(val))
				if err != nil {
					return Policy{}, fmt.Errorf("line %d: invalid disable_payload_capture: %w", lineNum+1, err)
				}
				p.DLP.DisablePayloadCapture = b
			case "custom_patterns":
				subSection = "custom_patterns"
				p.DLP.CustomPatterns = nil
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

		case "scopes":
			if indent == 2 && (strings.HasPrefix(trimmed, "- ") || trimmed == "-") {
				flushScope()
				subSection = ""
				currentScope = &PolicyScope{}
				rest := strings.TrimSpace(strings.TrimPrefix(trimmed, "-"))
				if rest != "" {
					k, v, ok := splitKeyVal(rest)
					if ok {
						assignScopeHeaderField(currentScope, k, unquoteYAML(v))
					}
				}
				continue
			}
			if currentScope == nil {
				return Policy{}, fmt.Errorf("line %d: scope field before list item '-'", lineNum+1)
			}
			if indent == 4 {
				flushScopeTool()
				k, v, ok := splitKeyVal(trimmed)
				if !ok {
					return Policy{}, fmt.Errorf("line %d: invalid scope field %q", lineNum+1, trimmed)
				}
				switch k {
				case "limits":
					subSection = "scope_limits"
					if currentScope.Limits == nil {
						currentScope.Limits = &LimitsConfig{}
					}
				case "loop_detection":
					subSection = "scope_loop"
					if currentScope.LoopDetection == nil {
						currentScope.LoopDetection = &LoopDetectionConfig{}
					}
				case "dlp":
					subSection = "scope_dlp"
					if currentScope.DLP == nil {
						currentScope.DLP = &DLPConfig{}
					}
				case "tools":
					subSection = "scope_tools"
				default:
					subSection = ""
					assignScopeHeaderField(currentScope, k, unquoteYAML(v))
				}
				continue
			}
			if indent >= 6 {
				switch subSection {
				case "scope_limits":
					k, v, ok := splitKeyVal(trimmed)
					if !ok {
						continue
					}
					switch k {
					case "max_usd_per_run":
						f, err := strconv.ParseFloat(v, 64)
						if err != nil {
							return Policy{}, fmt.Errorf("line %d: invalid scope max_usd_per_run: %w", lineNum+1, err)
						}
						currentScope.Limits.MaxUSDPerRun = f
					case "max_usd_per_minute":
						f, err := strconv.ParseFloat(v, 64)
						if err != nil {
							return Policy{}, fmt.Errorf("line %d: invalid scope max_usd_per_minute: %w", lineNum+1, err)
						}
						currentScope.Limits.MaxUSDPerMinute = f
					case "max_turns_per_run":
						n, err := strconv.Atoi(v)
						if err != nil {
							return Policy{}, fmt.Errorf("line %d: invalid scope max_turns_per_run: %w", lineNum+1, err)
						}
						currentScope.Limits.MaxTurnsPerRun = n
					case "max_tokens_per_run":
						n, err := strconv.Atoi(v)
						if err != nil {
							return Policy{}, fmt.Errorf("line %d: invalid scope max_tokens_per_run: %w", lineNum+1, err)
						}
						currentScope.Limits.MaxTokensPerRun = n
					}
				case "scope_loop":
					k, v, ok := splitKeyVal(trimmed)
					if !ok {
						continue
					}
					switch k {
					case "max_identical_tool_calls":
						n, err := strconv.Atoi(v)
						if err != nil {
							return Policy{}, fmt.Errorf("line %d: invalid scope max_identical_tool_calls: %w", lineNum+1, err)
						}
						currentScope.LoopDetection.MaxIdenticalToolCalls = n
					case "detect_oscillation":
						b, err := strconv.ParseBool(strings.ToLower(v))
						if err != nil {
							return Policy{}, fmt.Errorf("line %d: invalid scope detect_oscillation: %w", lineNum+1, err)
						}
						currentScope.LoopDetection.DetectOscillation = b
					case "similarity_threshold":
						f, err := strconv.ParseFloat(v, 64)
						if err != nil {
							return Policy{}, fmt.Errorf("line %d: invalid scope similarity_threshold: %w", lineNum+1, err)
						}
						currentScope.LoopDetection.SimilarityThreshold = f
					}
				case "scope_dlp":
					if indent >= 8 && (strings.HasPrefix(trimmed, "- ") || trimmed == "-") {
						currentScope.DLP.CustomPatterns = append(currentScope.DLP.CustomPatterns, DLPPattern{})
						rest := strings.TrimSpace(strings.TrimPrefix(trimmed, "-"))
						if k, v, ok := splitKeyVal(rest); ok {
							assignDLPPatternField(&currentScope.DLP.CustomPatterns[len(currentScope.DLP.CustomPatterns)-1], k, unquoteYAML(v))
						}
						continue
					}
					if indent >= 10 && len(currentScope.DLP.CustomPatterns) > 0 {
						if k, v, ok := splitKeyVal(trimmed); ok {
							assignDLPPatternField(&currentScope.DLP.CustomPatterns[len(currentScope.DLP.CustomPatterns)-1], k, unquoteYAML(v))
						}
						continue
					}
					k, v, ok := splitKeyVal(trimmed)
					if !ok {
						continue
					}
					switch k {
					case "block_secrets_egress":
						b, err := strconv.ParseBool(strings.ToLower(v))
						if err != nil {
							return Policy{}, fmt.Errorf("line %d: invalid scope block_secrets_egress: %w", lineNum+1, err)
						}
						currentScope.DLP.BlockSecretsEgress = b
					case "redact_pii_in_logs":
						b, err := strconv.ParseBool(strings.ToLower(v))
						if err != nil {
							return Policy{}, fmt.Errorf("line %d: invalid scope redact_pii_in_logs: %w", lineNum+1, err)
						}
						currentScope.DLP.RedactPIIInLogs = b
					case "disable_payload_capture":
						b, err := strconv.ParseBool(strings.ToLower(v))
						if err != nil {
							return Policy{}, fmt.Errorf("line %d: invalid scope disable_payload_capture: %w", lineNum+1, err)
						}
						currentScope.DLP.DisablePayloadCapture = b
					case "custom_patterns":
						// parsed on subsequent indented lines
					}
				case "scope_tools":
					if strings.HasPrefix(trimmed, "- ") || trimmed == "-" {
						flushScopeTool()
						currentScopeTool = &ToolRule{}
						rest := strings.TrimSpace(strings.TrimPrefix(trimmed, "-"))
						if rest != "" {
							k, v, ok := splitKeyVal(rest)
							if ok {
								assignToolField(currentScopeTool, k, unquoteYAML(v))
							}
						}
					} else if currentScopeTool != nil {
						k, v, ok := splitKeyVal(trimmed)
						if ok {
							assignToolField(currentScopeTool, k, unquoteYAML(v))
						}
					}
				}
			}
		}
	}

	flushTool()
	flushDLPPattern()
	flushScope()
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
	if err := validateToolRules("tools", p.Tools); err != nil {
		return err
	}
	if err := validateDLPPatterns("dlp.custom_patterns", p.DLP.CustomPatterns); err != nil {
		return err
	}
	for i, sc := range p.Scopes {
		if strings.TrimSpace(sc.Name) == "" {
			return fmt.Errorf("scopes[%d]: name is required", i)
		}
		if sc.Limits != nil {
			if sc.Limits.MaxUSDPerRun < 0 || sc.Limits.MaxUSDPerMinute < 0 || sc.Limits.MaxTurnsPerRun < 0 || sc.Limits.MaxTokensPerRun < 0 {
				return fmt.Errorf("scopes[%d] (%s): limits must be >= 0", i, sc.Name)
			}
		}
		if sc.LoopDetection != nil && (sc.LoopDetection.SimilarityThreshold < 0 || sc.LoopDetection.SimilarityThreshold > 1) {
			return fmt.Errorf("scopes[%d] (%s): similarity_threshold must be between 0 and 1", i, sc.Name)
		}
		if sc.DLP != nil {
			if err := validateDLPPatterns(fmt.Sprintf("scopes[%d].dlp.custom_patterns", i), sc.DLP.CustomPatterns); err != nil {
				return err
			}
		}
		if err := validateToolRules(fmt.Sprintf("scopes[%d].tools", i), sc.Tools); err != nil {
			return err
		}
	}
	return nil
}

func validateDLPPatterns(prefix string, patterns []DLPPattern) error {
	for i, pat := range patterns {
		if strings.TrimSpace(pat.Name) == "" {
			return fmt.Errorf("%s[%d]: name is required", prefix, i)
		}
		if strings.TrimSpace(pat.Pattern) == "" {
			return fmt.Errorf("%s[%d] (%s): pattern is required", prefix, i, pat.Name)
		}
		if _, err := regexp.Compile(pat.Pattern); err != nil {
			return fmt.Errorf("%s[%d] (%s): invalid regex: %w", prefix, i, pat.Name, err)
		}
		action := strings.TrimSpace(pat.Action)
		if action != "" && action != "block" && action != "redact" {
			return fmt.Errorf("%s[%d] (%s): action must be block or redact", prefix, i, pat.Name)
		}
	}
	return nil
}

func validateToolRules(prefix string, rules []ToolRule) error {
	for i, rule := range rules {
		if rule.Name == "" {
			return fmt.Errorf("%s[%d]: name is required", prefix, i)
		}
		if rule.Match == "" {
			return fmt.Errorf("%s[%d] (%s): match is required", prefix, i, rule.Name)
		}
		switch rule.Action {
		case "deny", "require_approval", "allow":
		default:
			return fmt.Errorf("%s[%d] (%s): invalid action %q", prefix, i, rule.Name, rule.Action)
		}
		if rule.WhenArgsMatch != "" {
			if _, err := regexp.Compile(rule.WhenArgsMatch); err != nil {
				return fmt.Errorf("%s[%d] (%s): invalid when_args_match regex: %w", prefix, i, rule.Name, err)
			}
		}
		if rule.WhenArgGt != "" {
			if _, _, err := parseArgGt(rule.WhenArgGt); err != nil {
				return fmt.Errorf("%s[%d] (%s): %w", prefix, i, rule.Name, err)
			}
		}
		if rule.WhenArgLt != "" {
			if _, _, err := parseArgGt(rule.WhenArgLt); err != nil {
				return fmt.Errorf("%s[%d] (%s): invalid when_arg_lt: %w", prefix, i, rule.Name, err)
			}
		}
		if rule.WhenArgEq != "" {
			if _, _, err := parseFieldValuePair(rule.WhenArgEq, "when_arg_eq"); err != nil {
				return fmt.Errorf("%s[%d] (%s): %w", prefix, i, rule.Name, err)
			}
		}
		if rule.WhenArgNeq != "" {
			if _, _, err := parseFieldValuePair(rule.WhenArgNeq, "when_arg_neq"); err != nil {
				return fmt.Errorf("%s[%d] (%s): %w", prefix, i, rule.Name, err)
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
		if rule.WhenArgLt != "" {
			field, threshold, err := parseArgGt(rule.WhenArgLt)
			if err != nil {
				continue
			}
			val, found := findNumericField(parsed, field)
			if !found || val >= threshold {
				continue
			}
		}
		if rule.WhenArgEq != "" {
			field, expected, err := parseFieldValuePair(rule.WhenArgEq, "when_arg_eq")
			if err != nil {
				continue
			}
			actual, found := findAnyField(parsed, field)
			if !found || !valuesEqual(actual, expected) {
				continue
			}
		}
		if rule.WhenArgNeq != "" {
			field, expected, err := parseFieldValuePair(rule.WhenArgNeq, "when_arg_neq")
			if err != nil {
				continue
			}
			actual, found := findAnyField(parsed, field)
			if !found || valuesEqual(actual, expected) {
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

// ValidateJSONObject strictly validates that raw is a valid JSON object (e.g. tool arguments)
// and returns its canonicalized JSON representation. Malformed or non-object payloads fail closed.
func ValidateJSONObject(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", fmt.Errorf("edited_args must be a non-empty JSON object")
	}
	var obj map[string]any
	if err := json.Unmarshal([]byte(trimmed), &obj); err != nil {
		return "", fmt.Errorf("edited_args must be valid JSON object: %w", err)
	}
	if obj == nil {
		return "", fmt.Errorf("edited_args must be a JSON object, not null")
	}
	b, err := json.Marshal(obj)
	if err != nil {
		return "", fmt.Errorf("failed to canonicalize edited_args: %w", err)
	}
	return string(b), nil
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
	case "when_arg_lt":
		t.WhenArgLt = val
	case "when_arg_eq":
		t.WhenArgEq = val
	case "when_arg_neq":
		t.WhenArgNeq = val
	case "action":
		t.Action = val
	case "reason":
		t.Reason = val
	}
}

func assignDLPField(p *DLPPattern, key, val string) {
	switch key {
	case "name":
		p.Name = val
	case "pattern":
		p.Pattern = val
	case "action":
		p.Action = val
	}
}

func assignScopeHeaderField(sc *PolicyScope, key, val string) {
	switch key {
	case "name":
		sc.Name = val
	case "agent":
		sc.Agent = val
	case "tenant":
		sc.Tenant = val
	case "env":
		sc.Env = val
	}
}

func assignDLPPatternField(pat *DLPPattern, key, val string) {
	switch key {
	case "name":
		pat.Name = val
	case "pattern":
		pat.Pattern = val
	case "action":
		pat.Action = val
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
