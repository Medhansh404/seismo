package diagnostics

import (
	"runtime"

	"github.com/Medhansh404/seismo/internal/version"
)

const (
	SchemaVersion       = "seismo.diagnostics/v1"
	RepoURL             = "https://github.com/Medhansh404/seismo"
	DefaultRingCapacity = 50
	MaxCrashFiles       = 10
)

type EventContext struct {
	BackendKind     string `json:"backend_kind,omitempty"`
	SpanCountBucket string `json:"span_count_bucket,omitempty"`
	Partial         bool   `json:"partial,omitempty"`
	ActiveTab       string `json:"active_tab,omitempty"`
	HTTPStatus      int    `json:"http_status,omitempty"`
}

type Event struct {
	ID         string       `json:"id"`
	Timestamp  string       `json:"timestamp"`
	Surface    string       `json:"surface"`
	Kind       string       `json:"kind"`
	RouteOrCmd string       `json:"route_or_cmd,omitempty"`
	Message    string       `json:"message"`
	Stack      string       `json:"stack,omitempty"`
	Context    EventContext `json:"context,omitempty"`
}

type BuildEnv struct {
	Version   string `json:"version"`
	Commit    string `json:"commit"`
	BuildDate string `json:"build_date"`
	GoVersion string `json:"go_version"`
	OS        string `json:"os"`
	Arch      string `json:"arch"`
}

type CrashReport struct {
	Schema    string   `json:"schema"`
	ID        string   `json:"id"`
	Timestamp string   `json:"timestamp"`
	Surface   string   `json:"surface"`
	Command   string   `json:"command,omitempty"`
	Message   string   `json:"message"`
	Stack     string   `json:"stack,omitempty"`
	Env       BuildEnv `json:"env"`
}

type ReportBundle struct {
	Schema         string       `json:"schema"`
	GeneratedAt    string       `json:"generated_at"`
	Env            BuildEnv     `json:"env"`
	UserNote       string       `json:"user_note,omitempty"`
	Events         []Event      `json:"events"`
	LatestCrash    *CrashReport `json:"latest_crash,omitempty"`
	CrashCount     int          `json:"crash_count"`
	GitHubIssueURL string       `json:"github_issue_url,omitempty"`
}

// CurrentEnv returns build and runtime metadata for the running binary.
func CurrentEnv() BuildEnv {
	info := version.Current()
	return BuildEnv{
		Version:   info.Version,
		Commit:    info.Commit,
		BuildDate: info.BuildDate,
		GoVersion: info.GoVersion,
		OS:        runtime.GOOS,
		Arch:      runtime.GOARCH,
	}
}

// SpanCountBucket maps a span count into a coarse scale bucket.
func SpanCountBucket(n int) string {
	switch {
	case n <= 0:
		return "0"
	case n <= 100:
		return "1-100"
	case n <= 1000:
		return "101-1k"
	case n <= 10000:
		return "1k-10k"
	case n <= 50000:
		return "10k-50k"
	default:
		return "50k+"
	}
}
