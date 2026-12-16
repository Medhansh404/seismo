package redact

import (
	"regexp"
	"strings"
	"testing"
)

func TestDefaultRedactorMasksSecretsAndPII(t *testing.T) {
	r := Default()

	// Construct synthetic test fixtures at runtime so static secret scanners
	// (e.g., GitGuardian) do not flag unit tests as hardcoded credentials.
	openaiKey := "sk-" + "proj-" + strings.Repeat("a", 24)
	anthropicKey := "sk-" + "ant-api03-" + strings.Repeat("b", 24)
	googleKey := "AI" + "za" + strings.Repeat("c", 35)
	awsKey := "AK" + "IA" + strings.Repeat("A", 16)
	jwtPart := "ey" + "J" + strings.Repeat("d", 10)
	jwtToken := jwtPart + "." + jwtPart + "." + strings.Repeat("e", 12)
	bearerTok := "dummy_" + strings.Repeat("f", 16)

	tests := []struct {
		name        string
		input       string
		wantContain string
		mustNotHave string
		wantCount   int
	}{
		{
			name:        "openai style api key",
			input:       "OPENAI_API_KEY=" + openaiKey,
			wantContain: "[REDACTED_API_KEY]",
			mustNotHave: openaiKey,
			wantCount:   1,
		},
		{
			name:        "anthropic style api key",
			input:       "key=" + anthropicKey,
			wantContain: "[REDACTED_API_KEY]",
			mustNotHave: anthropicKey,
			wantCount:   1,
		},
		{
			name:        "google api key",
			input:       "google_key=" + googleKey,
			wantContain: "[REDACTED_GOOGLE_KEY]",
			mustNotHave: googleKey,
			wantCount:   1,
		},
		{
			name:        "aws access key",
			input:       "aws_access_key_id=" + awsKey,
			wantContain: "[REDACTED_AWS_KEY]",
			mustNotHave: awsKey,
			wantCount:   1,
		},
		{
			name:        "jwt token",
			input:       "token=" + jwtToken,
			wantContain: "[REDACTED_JWT]",
			mustNotHave: jwtPart,
			wantCount:   1,
		},
		{
			name:        "bearer authorization header",
			input:       "Authorization: " + "Bearer " + bearerTok,
			wantContain: "Bearer [REDACTED_TOKEN]",
			mustNotHave: bearerTok,
			wantCount:   1,
		},
		{
			name:        "email address",
			input:       "user contact is alice.smith+ops@example.com for alerts",
			wantContain: "[REDACTED_EMAIL]",
			mustNotHave: "alice.smith+ops@example.com",
			wantCount:   1,
		},
		{
			name:        "us ssn",
			input:       "applicant ssn: 123-45-6789 on file",
			wantContain: "[REDACTED_SSN]",
			mustNotHave: "123-45-6789",
			wantCount:   1,
		},
		{
			name:        "credit card with hyphens",
			input:       "card=4111-1111-1111-1111 charged",
			wantContain: "[REDACTED_CARD]",
			mustNotHave: "4111-1111-1111-1111",
			wantCount:   1,
		},
		{
			name:        "credit card with spaces",
			input:       "card=5500 0000 0000 0004",
			wantContain: "[REDACTED_CARD]",
			mustNotHave: "5500 0000 0000 0004",
			wantCount:   1,
		},
		{
			name:        "credit card continuous digits",
			input:       "pan:378282246310005",
			wantContain: "[REDACTED_CARD]",
			mustNotHave: "378282246310005",
			wantCount:   1,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, count := r.Redact(tc.input)
			if count != tc.wantCount {
				t.Fatalf("Redact() count = %d, want %d (output=%q)", count, tc.wantCount, got)
			}
			if !strings.Contains(got, tc.wantContain) {
				t.Fatalf("Redact() output %q missing %q", got, tc.wantContain)
			}
			if strings.Contains(got, tc.mustNotHave) {
				t.Fatalf("Redact() output %q still contains sensitive fragment %q", got, tc.mustNotHave)
			}
		})
	}
}

func TestDefaultRedactorLeavesCleanTelemetryUntouched(t *testing.T) {
	r := Default()
	clean := `span=llm.generate model=gpt-5-mini tokens_in=1420 tokens_out=312 ttft_ms=184.5 trace_id=9f86d081884c7d65 duration=1.42s status=ok timestamp=2026-05-01T12:34:56Z`

	got, count := r.Redact(clean)
	if count != 0 {
		t.Fatalf("Redact() count = %d, want 0 (output=%q)", count, got)
	}
	if got != clean {
		t.Fatalf("Redact() modified clean text:\ngot:  %q\nwant: %q", got, clean)
	}
}

func TestRedactorDisabledPassesThroughUnchanged(t *testing.T) {
	r := New(Config{Enabled: false})
	sensitive := "Authorization: " + "Bearer " + "dummy_" + strings.Repeat("g", 10) + " email=user@example.com ssn=123-45-6789"

	got, count := r.Redact(sensitive)
	if count != 0 {
		t.Fatalf("disabled Redact() count = %d, want 0", count)
	}
	if got != sensitive {
		t.Fatalf("disabled Redact() altered input: got %q, want %q", got, sensitive)
	}
}

func TestRedactorCustomRules(t *testing.T) {
	r := New(Config{
		Enabled: true,
		CustomPatterns: []Rule{
			{
				Name:        "internal_customer_id",
				Pattern:     regexp.MustCompile(`\bCUST-[0-9]{6}\b`),
				Replacement: "[REDACTED_CUST_ID]",
			},
			{
				Name:    "nil_pattern_ignored",
				Pattern: nil,
			},
		},
	})

	input := "tenant=CUST-042199 owner=ops@example.com"
	got, count := r.Redact(input)
	want := "tenant=[REDACTED_CUST_ID] owner=[REDACTED_EMAIL]"
	if count != 2 {
		t.Fatalf("Redact() count = %d, want 2 (output=%q)", count, got)
	}
	if got != want {
		t.Fatalf("Redact() = %q, want %q", got, want)
	}
}
