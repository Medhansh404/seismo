package main

import (
	"bufio"
	"fmt"
	"io"
	"os"
	"runtime/debug"

	"github.com/Medhansh404/seismo/internal/cli"
	"github.com/Medhansh404/seismo/internal/diagnostics"
)

func resolveArgs(args []string, explorer bool) ([]string, bool) {
	if len(args) == 0 && explorer {
		return []string{"ui", "--open"}, true
	}
	return args, false
}

func runCLI(args []string, stdout, stderr io.Writer) (code int) {
	cmdName := ""
	if len(args) > 0 {
		cmdName = args[0]
	}
	defer func() {
		if r := recover(); r != nil {
			_, _, _ = diagnostics.SaveCrash("", "cli", cmdName, r, debug.Stack())
			msg := diagnostics.ScrubText(fmt.Sprint(r), 256)
			fmt.Fprintf(stderr, "seismo: unexpected error: %s\nRun 'seismo report' to inspect or file a sanitized bug report.\n", msg)
			code = 1
		}
	}()
	return cli.Run(args, stdout, stderr)
}

func main() {
	args, isExplorer := resolveArgs(os.Args[1:], launchedByExplorer())
	if isExplorer {
		fmt.Fprintln(os.Stdout, "Starting seismo profiler UI (close this window or press Ctrl+C to stop)...")
	}
	code := runCLI(args, os.Stdout, os.Stderr)
	if isExplorer && code != 0 {
		fmt.Fprint(os.Stderr, "\nPress Enter to close...")
		_, _ = bufio.NewReader(os.Stdin).ReadBytes('\n')
	}
	os.Exit(code)
}
