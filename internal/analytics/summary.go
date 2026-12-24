package analytics

import (
	"errors"
	"fmt"
	"math"
	"net/url"
	"sort"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	discussionsNewURL  = "https://github.com/Medhansh404/seismo/discussions/new"
	maxShareURLLen     = 6000
	maxTopTransitions  = 15
	maxTopSequences    = 10
	maxSequenceSteps   = 8
	shareTruncateNote  = "\n... (truncated)"
	maxShareToolsShown = 10
)

// Summary aggregates all locally stored sessions without creating any files or directories.
func (s *Store) Summary() (Summary, error) {
	if s == nil {
		return Summary{}, errors.New("analytics: nil store")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.dirErr != nil {
		return Summary{}, s.dirErr
	}

	loaded, err := s.loadSessionsLocked()
	if err != nil {
		return Summary{}, err
	}

	type toolAccum struct {
		calls         int
		sessions      int
		errorCount    int
		totalDuration int64
	}
	accums := make(map[string]*toolAccum, len(KnownTools))
	for _, t := range KnownTools {
		accums[t] = &toolAccum{}
	}

	entryPoints := make(map[string]int)
	sourceKinds := make(map[string]int)
	type transKey struct{ from, to string }
	transCounts := make(map[transKey]int)
	seqCounts := make(map[string]int)

	mcpSessions := 0
	cliSessions := 0
	totalCalls := 0

	exportLimit := min(len(loaded), MaxExportSessions)
	exportSessions := make([]SessionRecord, 0, exportLimit)

	for idx, item := range loaded {
		sess := item.record
		if idx < exportLimit {
			exportSessions = append(exportSessions, sess)
		}
		switch sess.Surface {
		case "mcp":
			mcpSessions++
		case "cli":
			cliSessions++
		}

		seenInSession := make(map[string]struct{}, len(sess.Calls))
		if len(sess.Calls) > 0 {
			entryPoints[sess.Calls[0].Tool]++
		}
		for i, c := range sess.Calls {
			totalCalls++
			a := accums[c.Tool]
			if a != nil {
				a.calls++
				if !c.OK {
					a.errorCount++
				}
				a.totalDuration += c.DurationMs
				seenInSession[c.Tool] = struct{}{}
			}
			sk := c.SourceKind
			if sk == "" {
				sk = "unknown"
			}
			sourceKinds[sk]++
			if i > 0 {
				transCounts[transKey{from: sess.Calls[i-1].Tool, to: c.Tool}]++
			}
		}
		for t := range seenInSession {
			accums[t].sessions++
		}
		if seq := buildSequenceLabel(sess.Calls); seq != "" {
			seqCounts[seq]++
		}
	}

	totalSessions := len(loaded)
	avgCalls := 0.0
	if totalSessions > 0 {
		avgCalls = round2(float64(totalCalls) / float64(totalSessions))
	}

	byTool := make([]ToolStat, 0, len(KnownTools))
	unused := make([]string, 0)
	for _, t := range KnownTools {
		a := accums[t]
		pct := 0.0
		if totalSessions > 0 {
			pct = round2(float64(a.sessions) * 100.0 / float64(totalSessions))
		}
		avgDur := 0.0
		if a.calls > 0 {
			avgDur = round2(float64(a.totalDuration) / float64(a.calls))
		}
		if a.calls == 0 {
			unused = append(unused, t)
		}
		byTool = append(byTool, ToolStat{
			Tool:          t,
			Calls:         a.calls,
			Sessions:      a.sessions,
			SessionPct:    pct,
			ErrorCount:    a.errorCount,
			AvgDurationMs: avgDur,
		})
	}

	topTransitions := make([]TransitionStat, 0, len(transCounts))
	for k, count := range transCounts {
		topTransitions = append(topTransitions, TransitionStat{
			From:  k.from,
			To:    k.to,
			Count: count,
		})
	}
	sort.Slice(topTransitions, func(i, j int) bool {
		if topTransitions[i].Count != topTransitions[j].Count {
			return topTransitions[i].Count > topTransitions[j].Count
		}
		if topTransitions[i].From != topTransitions[j].From {
			return topTransitions[i].From < topTransitions[j].From
		}
		return topTransitions[i].To < topTransitions[j].To
	})
	if len(topTransitions) > maxTopTransitions {
		topTransitions = topTransitions[:maxTopTransitions]
	}

	topSequences := make([]SequenceStat, 0, len(seqCounts))
	for seq, count := range seqCounts {
		topSequences = append(topSequences, SequenceStat{
			Sequence: seq,
			Count:    count,
		})
	}
	sort.Slice(topSequences, func(i, j int) bool {
		if topSequences[i].Count != topSequences[j].Count {
			return topSequences[i].Count > topSequences[j].Count
		}
		return topSequences[i].Sequence < topSequences[j].Sequence
	})
	if len(topSequences) > maxTopSequences {
		topSequences = topSequences[:maxTopSequences]
	}

	out := Summary{
		Schema:             SchemaVersion,
		GeneratedAt:        s.clockNow().UTC().Truncate(time.Second).Format(time.RFC3339),
		Version:            currentSanitizedVersion(),
		TotalSessions:      totalSessions,
		MCPSessions:        mcpSessions,
		CLISessions:        cliSessions,
		TotalCalls:         totalCalls,
		AvgCallsPerSession: avgCalls,
		ByTool:             byTool,
		UnusedTools:        unused,
		EntryPoints:        entryPoints,
		SourceKinds:        sourceKinds,
		TopTransitions:     topTransitions,
		TopSequences:       topSequences,
		Sessions:           exportSessions,
	}
	out.ShareURL = buildShareURL(out)
	return out, nil
}

// FormatMarkdown renders a compact, aggregate-only Markdown report for manual sharing.
func FormatMarkdown(s Summary) string {
	var b strings.Builder
	fmt.Fprintf(&b, "## Seismo Local Tool Analytics\n\n")
	fmt.Fprintf(&b, "- Schema: `%s`\n", s.Schema)
	fmt.Fprintf(&b, "- Version: `%s`\n", s.Version)
	fmt.Fprintf(&b, "- Generated: `%s`\n", s.GeneratedAt)
	fmt.Fprintf(&b, "- Sessions: **%d** (MCP: %d, CLI: %d)\n", s.TotalSessions, s.MCPSessions, s.CLISessions)
	fmt.Fprintf(&b, "- Total Calls: **%d** (avg %.2f/session)\n\n", s.TotalCalls, s.AvgCallsPerSession)

	b.WriteString("### Tool Usage\n\n")
	b.WriteString("| Tool | Calls | Sessions | Session % | Errors | Avg ms |\n")
	b.WriteString("| --- | ---: | ---: | ---: | ---: | ---: |\n")
	for i, ts := range s.ByTool {
		if i >= maxShareToolsShown {
			break
		}
		fmt.Fprintf(&b, "| %s | %d | %d | %.1f%% | %d | %.1f |\n",
			ts.Tool, ts.Calls, ts.Sessions, ts.SessionPct, ts.ErrorCount, ts.AvgDurationMs)
	}

	if len(s.UnusedTools) > 0 {
		fmt.Fprintf(&b, "\n**Unused tools:** %s\n", strings.Join(s.UnusedTools, ", "))
	}

	if len(s.SourceKinds) > 0 {
		keys := make([]string, 0, len(s.SourceKinds))
		for k := range s.SourceKinds {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		parts := make([]string, 0, len(keys))
		for _, k := range keys {
			parts = append(parts, fmt.Sprintf("%s=%d", k, s.SourceKinds[k]))
		}
		fmt.Fprintf(&b, "\n**Sources:** %s\n", strings.Join(parts, ", "))
	}

	if len(s.TopTransitions) > 0 {
		b.WriteString("\n### Top Transitions\n\n")
		limit := min(len(s.TopTransitions), 5)
		for _, tr := range s.TopTransitions[:limit] {
			fmt.Fprintf(&b, "- `%s -> %s`: %d\n", tr.From, tr.To, tr.Count)
		}
	}

	if len(s.TopSequences) > 0 {
		b.WriteString("\n### Top Sequences\n\n")
		limit := min(len(s.TopSequences), 5)
		for _, seq := range s.TopSequences[:limit] {
			fmt.Fprintf(&b, "- `%s`: %d\n", seq.Sequence, seq.Count)
		}
	}

	return b.String()
}

func buildShareURL(s Summary) string {
	title := fmt.Sprintf("Seismo tool usage summary (%s)", sanitizeVersion(s.Version))
	prefix := discussionsNewURL + "?category=ideas&title=" + url.QueryEscape(title) + "&body="
	body := FormatMarkdown(s)
	encoded := url.QueryEscape(body)
	if len(prefix)+len(encoded) <= maxShareURLLen {
		return prefix + encoded
	}
	budget := maxShareURLLen - len(prefix)
	if budget <= 0 {
		return prefix[:min(len(prefix), maxShareURLLen)]
	}
	return prefix + fitQueryEscaped(body, budget)
}

func fitQueryEscaped(body string, maxEncoded int) string {
	noteEsc := url.QueryEscape(shareTruncateNote)
	if len(noteEsc) >= maxEncoded {
		return ""
	}
	lo, hi := 0, len(body)
	best := ""
	for lo <= hi {
		mid := lo + (hi-lo)/2
		cut := floorUTF8Boundary(body, mid)
		candidate := url.QueryEscape(body[:cut]) + noteEsc
		if len(candidate) <= maxEncoded {
			best = candidate
			lo = mid + 1
		} else {
			hi = mid - 1
		}
	}
	return best
}

func floorUTF8Boundary(s string, idx int) int {
	if idx >= len(s) {
		return len(s)
	}
	if idx <= 0 {
		return 0
	}
	for idx > 0 && !utf8.RuneStart(s[idx]) {
		idx--
	}
	return idx
}

func buildSequenceLabel(calls []CallRecord) string {
	if len(calls) == 0 {
		return ""
	}
	steps := make([]string, 0, min(len(calls), maxSequenceSteps))
	truncated := false
	for _, c := range calls {
		if len(steps) > 0 && steps[len(steps)-1] == c.Tool {
			continue
		}
		if len(steps) == maxSequenceSteps {
			truncated = true
			break
		}
		steps = append(steps, c.Tool)
	}
	if truncated {
		return strings.Join(steps, " -> ") + " -> ..."
	}
	return strings.Join(steps, " -> ")
}

func round2(v float64) float64 {
	return math.Round(v*100) / 100
}
