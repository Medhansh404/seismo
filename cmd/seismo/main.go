package main

import (
	"bufio"
	"fmt"
	"os"

	"github.com/Medhansh404/seismo/internal/cli"
)

func resolveArgs(args []string, explorer bool) ([]string, bool) {
	if len(args) == 0 && explorer {
		return []string{"ui", "--open"}, true
	}
	return args, false
}

func main() {
	args, isExplorer := resolveArgs(os.Args[1:], launchedByExplorer())
	if isExplorer {
		fmt.Fprintln(os.Stdout, "Starting seismo profiler UI (close this window or press Ctrl+C to stop)...")
	}
	code := cli.Run(args, os.Stdout, os.Stderr)
	if isExplorer && code != 0 {
		fmt.Fprint(os.Stderr, "\nPress Enter to close...")
		_, _ = bufio.NewReader(os.Stdin).ReadBytes('\n')
	}
	os.Exit(code)
}
