// Package version exposes build-time version metadata for the seismo binary.
package version

import (
	"fmt"
	"runtime"
)

// Build-time metadata populated via -ldflags.
var (
	Version   = "0.1.0-dev"
	Commit    = "none"
	BuildDate = "unknown"
)

// Info describes the compiled seismo binary version metadata.
type Info struct {
	Version   string `json:"version"`
	Commit    string `json:"commit"`
	BuildDate string `json:"build_date"`
	GoVersion string `json:"go_version"`
}

// Current returns the build metadata for the running binary.
func Current() Info {
	return Info{
		Version:   Version,
		Commit:    Commit,
		BuildDate: BuildDate,
		GoVersion: runtime.Version(),
	}
}

// String returns a human-readable single-line version string.
func String() string {
	return fmt.Sprintf("seismo %s (commit=%s, built=%s, go=%s)", Version, Commit, BuildDate, runtime.Version())
}
