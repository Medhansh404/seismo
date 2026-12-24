package cli

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"strings"

	"github.com/Medhansh404/seismo/internal/diagnostics"
)

const reportUsage = `Usage: seismo report [--last-crash] [--out <file>] [--note <text>] [--json]
       seismo report clear [--json]`

var cliDiagConfigDir = func() string { return "" }

func runReport(args []string, stdout, stderr io.Writer) int {
	if len(args) > 0 {
		switch args[0] {
		case "-h", "--help", "help":
			fmt.Fprintln(stdout, reportUsage)
			return 0
		case "clear":
			return runReportClear(args[1:], stdout, stderr)
		}
	}

	fs := flag.NewFlagSet("seismo report", flag.ContinueOnError)
	lastCrashOnly := fs.Bool("last-crash", false, "Only report if a saved crash exists")
	outPath := fs.String("out", "", "Write sanitized report bundle JSON to file (0600)")
	note := fs.String("note", "", "Optional scrubbed note to include in the report")
	asJSON := fs.Bool("json", false, "Output ReportBundle as JSON")
	if code, ok := parseFlags("report", reportUsage, fs, args, stdout, stderr); !ok {
		return code
	}

	var configDir string
	if cliDiagConfigDir != nil {
		configDir = cliDiagConfigDir()
	}
	latestCrash, crashCount, err := diagnostics.LatestCrash(configDir)
	if err != nil {
		fmt.Fprintf(stderr, "seismo report: %v\n", err)
		return 1
	}

	if *lastCrashOnly && latestCrash == nil {
		if *asJSON {
			fmt.Fprintln(stdout, "null")
			return 0
		}
		fmt.Fprintln(stdout, "No crash reports found.")
		return 0
	}

	bundle := diagnostics.BuildBundle(diagnostics.CurrentEnv(), nil, latestCrash, crashCount, *note)

	if target := strings.TrimSpace(*outPath); target != "" {
		data, err := json.MarshalIndent(bundle, "", "  ")
		if err != nil {
			fmt.Fprintf(stderr, "seismo report: %v\n", err)
			return 1
		}
		data = append(data, '\n')
		if err := writeSecureFile(target, data); err != nil {
			fmt.Fprintf(stderr, "seismo report: %v\n", err)
			return 1
		}
		fmt.Fprintf(stdout, "Wrote diagnostic report to %s\n", target)
		if bundle.GitHubIssueURL != "" {
			fmt.Fprintf(stdout, "GitHub Issue URL: %s\n", bundle.GitHubIssueURL)
		}
		return 0
	}

	if *asJSON {
		if err := writeJSON(stdout, bundle); err != nil {
			fmt.Fprintf(stderr, "seismo report: %v\n", err)
			return 1
		}
		return 0
	}

	fmt.Fprint(stdout, diagnostics.FormatMarkdown(bundle))
	if bundle.GitHubIssueURL != "" {
		fmt.Fprintf(stdout, "\nGitHub Issue URL: %s\n", bundle.GitHubIssueURL)
	}
	return 0
}

func runReportClear(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("seismo report clear", flag.ContinueOnError)
	asJSON := fs.Bool("json", false, "Output result as JSON")
	if code, ok := parseFlags("report clear", "Usage: seismo report clear [--json]", fs, args, stdout, stderr); !ok {
		return code
	}
	var configDir string
	if cliDiagConfigDir != nil {
		configDir = cliDiagConfigDir()
	}
	removed, err := diagnostics.ClearCrashes(configDir)
	if err != nil {
		fmt.Fprintf(stderr, "seismo report clear: %v\n", err)
		return 1
	}
	if *asJSON {
		if err := writeJSON(stdout, map[string]int{"removed": removed}); err != nil {
			fmt.Fprintf(stderr, "seismo report clear: %v\n", err)
			return 1
		}
		return 0
	}
	fmt.Fprintf(stdout, "Cleared %d crash report(s)\n", removed)
	return 0
}
