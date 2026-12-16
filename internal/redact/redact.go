// Package redact provides default-on outbound secret and PII redaction for
// trace payload slices before they leave seismo via CLI, MCP, or UI responses.
package redact

import "regexp"

// Rule defines a named regular-expression redaction rule.
type Rule struct {
	Name        string
	Pattern     *regexp.Regexp
	Replacement string
}

// Config controls redactor behavior and optional user-supplied rules.
type Config struct {
	Enabled        bool
	CustomPatterns []Rule
}

// Redactor applies an ordered list of secret and PII masking rules.
type Redactor struct {
	enabled bool
	rules   []Rule
}

var defaultRules = []Rule{
	{
		Name:        "bearer_token",
		Pattern:     regexp.MustCompile(`(?i)\bBearer\s+[A-Za-z0-9\-._~+/]+=*`),
		Replacement: "Bearer [REDACTED_TOKEN]",
	},
	{
		Name:        "jwt",
		Pattern:     regexp.MustCompile(`\beyJ[A-Za-z0-9_-]{8,}\.eyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\b`),
		Replacement: "[REDACTED_JWT]",
	},
	{
		Name:        "openai_anthropic_api_key",
		Pattern:     regexp.MustCompile(`\bsk-(?:proj-|ant-api\d*-)?[A-Za-z0-9_-]{20,}\b`),
		Replacement: "[REDACTED_API_KEY]",
	},
	{
		Name:        "google_api_key",
		Pattern:     regexp.MustCompile(`\bAIza[0-9A-Za-z_-]{35}\b`),
		Replacement: "[REDACTED_GOOGLE_KEY]",
	},
	{
		Name:        "aws_access_key",
		Pattern:     regexp.MustCompile(`\bAKIA[0-9A-Z]{16}\b`),
		Replacement: "[REDACTED_AWS_KEY]",
	},
	{
		Name:        "email",
		Pattern:     regexp.MustCompile(`\b[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}\b`),
		Replacement: "[REDACTED_EMAIL]",
	},
	{
		Name:        "ssn",
		Pattern:     regexp.MustCompile(`\b\d{3}-\d{2}-\d{4}\b`),
		Replacement: "[REDACTED_SSN]",
	},
	{
		Name:        "credit_card",
		Pattern:     regexp.MustCompile(`\b(?:\d[ -]?){12,18}\d\b`),
		Replacement: "[REDACTED_CARD]",
	},
}

// Default returns a Redactor enabled with the built-in secret and PII rules.
func Default() *Redactor {
	return New(Config{Enabled: true})
}

// New constructs a Redactor from cfg, appending any valid custom rules after
// the built-in defaults.
func New(cfg Config) *Redactor {
	rules := make([]Rule, 0, len(defaultRules)+len(cfg.CustomPatterns))
	rules = append(rules, defaultRules...)
	for _, r := range cfg.CustomPatterns {
		if r.Pattern != nil {
			rules = append(rules, r)
		}
	}
	return &Redactor{
		enabled: cfg.Enabled,
		rules:   rules,
	}
}

// Redact masks all configured secret and PII patterns in input, returning the
// redacted string and the total number of replacements applied.
func (r *Redactor) Redact(input string) (string, int) {
	if r == nil || !r.enabled || input == "" {
		return input, 0
	}

	out := input
	total := 0
	for _, rule := range r.rules {
		out = rule.Pattern.ReplaceAllStringFunc(out, func(_ string) string {
			total++
			return rule.Replacement
		})
	}
	return out, total
}
