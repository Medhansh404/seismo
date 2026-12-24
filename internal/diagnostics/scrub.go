package diagnostics

import (
	"regexp"
	"strings"
	"unicode/utf8"

	"github.com/Medhansh404/seismo/internal/redact"
)

const (
	defaultMaxChars = 512
	maxStackFrames  = 20
	maxStackBytes   = 4096
	modulePrefix    = "github.com/Medhansh404/seismo/"
)

var (
	defaultRedactor = redact.Default()
	reURLCreds      = regexp.MustCompile(`(://)[^\s/?#"'\x60)\]>]+@`)
	reURLQuery      = regexp.MustCompile(`((?:[a-zA-Z][a-zA-Z0-9+.-]*://[^\s"'` + "`" + `)\]>?#]+|/[^\s"'` + "`" + `)\]>?#]*))\?[^\s"'` + "`" + `)\]>#]+`)
	reLooseQuery    = regexp.MustCompile(`\?[A-Za-z0-9_.~%-]+=[^\s"'` + "`" + `)\]>#]*`)
	reUnixHome      = regexp.MustCompile(`(?:/Users|/home)/[^/\s"'` + "`" + `:;)\]]+(?:/)?`)
	reWinHomeBack   = regexp.MustCompile(`(?i)[A-Z]:\\Users\\[^\\\s"'` + "`" + `:;)\]]+(?:\\)?`)
	reWinHomeFwd    = regexp.MustCompile(`(?i)[A-Z]:/Users/[^/\s"'` + "`" + `:;)\]]+(?:/)?`)
	reAbsPathToken  = regexp.MustCompile(`(^|[\s(\["'=,])((?:file://)?(?:~[/\\]|(?i)[A-Z]:[/\\]|/)[^\s"'` + "`" + `)\]>]+)`)
)

// ScrubText redacts secrets, PII, home paths, URL credentials, and query strings.
func ScrubText(s string, maxChars int) string {
	if maxChars <= 0 {
		maxChars = defaultMaxChars
	}
	if s == "" {
		return ""
	}
	return truncateRunes(scrubUnbounded(s), maxChars)
}

func scrubUnbounded(s string) string {
	if s == "" {
		return ""
	}
	// Strip URL credentials and query strings before email redaction so userinfo cannot split.
	out := reURLCreds.ReplaceAllString(s, "$1")
	out = reURLQuery.ReplaceAllString(out, "$1")
	out = reLooseQuery.ReplaceAllString(out, "")
	out = reUnixHome.ReplaceAllStringFunc(out, func(m string) string {
		if strings.HasSuffix(m, "/") {
			return "~/"
		}
		return "~"
	})
	out = reWinHomeBack.ReplaceAllStringFunc(out, func(m string) string {
		if strings.HasSuffix(m, `\`) {
			return `~\`
		}
		return "~"
	})
	out = reWinHomeFwd.ReplaceAllStringFunc(out, func(m string) string {
		if strings.HasSuffix(m, "/") {
			return "~/"
		}
		return "~"
	})
	out, _ = defaultRedactor.Redact(out)
	return out
}

// ScrubStack scrubs sensitive content and absolute paths from a stack trace within frame and byte caps.
func ScrubStack(raw []byte) string {
	if len(raw) == 0 {
		return ""
	}
	text := strings.ReplaceAll(string(raw), "\r\n", "\n")
	text = strings.TrimSpace(text)
	if text == "" {
		return ""
	}

	rawLines := strings.Split(text, "\n")
	scrubbed := make([]string, 0, len(rawLines))
	for _, line := range rawLines {
		cleaned := scrubUnbounded(line)
		cleaned = normalizeStackPaths(cleaned)
		scrubbed = append(scrubbed, cleaned)
	}

	capped := capStackFrames(scrubbed, maxStackFrames)
	joined := strings.Join(capped, "\n")
	return truncateBytes(joined, maxStackBytes)
}

func normalizeStackPaths(line string) string {
	return reAbsPathToken.ReplaceAllStringFunc(line, func(match string) string {
		subs := reAbsPathToken.FindStringSubmatch(match)
		if len(subs) != 3 {
			return match
		}
		prefix, tok := subs[1], subs[2]
		clean := strings.TrimPrefix(tok, "file://")
		norm := strings.ReplaceAll(clean, `\`, "/")

		if idx := strings.Index(norm, modulePrefix); idx >= 0 {
			return prefix + norm[idx:]
		}
		if idx := strings.Index(norm, "/src/"); idx >= 0 {
			rest := norm[idx+len("/src/"):]
			if rest != "" {
				return prefix + rest
			}
		}
		if idx := strings.Index(norm, "/internal/"); idx >= 0 {
			return prefix + modulePrefix + norm[idx+1:]
		}
		if idx := strings.Index(norm, "/cmd/"); idx >= 0 {
			return prefix + modulePrefix + norm[idx+1:]
		}

		trimmed := strings.TrimRight(norm, "/")
		if slash := strings.LastIndex(trimmed, "/"); slash >= 0 && slash+1 < len(trimmed) {
			return prefix + trimmed[slash+1:]
		}
		return prefix + trimmed
	})
}

func capStackFrames(lines []string, limit int) []string {
	if len(lines) == 0 || limit <= 0 {
		return nil
	}

	isGoStack := strings.HasPrefix(lines[0], "goroutine ")
	if !isGoStack {
		out := make([]string, 0, min(len(lines), limit+2))
		frames := 0
		for i, line := range lines {
			if i == 0 && !strings.HasPrefix(strings.TrimSpace(line), "at ") && !strings.HasPrefix(line, "\t") {
				out = append(out, line)
				continue
			}
			if strings.TrimSpace(line) == "" {
				continue
			}
			if frames >= limit {
				out = append(out, "... (truncated)")
				break
			}
			out = append(out, line)
			frames++
		}
		return out
	}

	out := make([]string, 0, min(len(lines), limit*2+2))
	frames := 0
	for i := 0; i < len(lines); i++ {
		line := lines[i]
		if strings.HasPrefix(line, "goroutine ") {
			if frames >= limit {
				out = append(out, "... (truncated)")
				break
			}
			out = append(out, line)
			continue
		}
		if strings.TrimSpace(line) == "" {
			if frames >= limit {
				out = append(out, "... (truncated)")
				break
			}
			out = append(out, line)
			continue
		}
		if frames >= limit {
			out = append(out, "... (truncated)")
			break
		}
		out = append(out, line)
		if i+1 < len(lines) && strings.HasPrefix(lines[i+1], "\t") {
			i++
			out = append(out, lines[i])
		}
		frames++
	}
	return out
}

func truncateRunes(s string, maxChars int) string {
	if maxChars <= 0 {
		return ""
	}
	if utf8.RuneCountInString(s) <= maxChars {
		return s
	}
	runes := []rune(s)
	if maxChars <= 3 {
		return string(runes[:maxChars])
	}
	return string(runes[:maxChars-3]) + "..."
}

func truncateBytes(s string, maxBytes int) string {
	if maxBytes <= 0 {
		return ""
	}
	if len(s) <= maxBytes {
		return s
	}
	const suffix = "\n... (truncated)"
	budget := maxBytes - len(suffix)
	if budget <= 0 {
		return sliceUTF8Bytes(s, maxBytes)
	}
	return sliceUTF8Bytes(s, budget) + suffix
}

func sliceUTF8Bytes(s string, limit int) string {
	if len(s) <= limit {
		return s
	}
	end := limit
	for end > 0 && !utf8.RuneStart(s[end]) {
		end--
	}
	return s[:end]
}
