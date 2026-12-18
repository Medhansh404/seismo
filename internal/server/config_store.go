package server

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/Medhansh404/seismo/internal/ingest"
)

const connectionsFileName = "connections.json"

// SavedLangfuseConfig holds opt-in local credentials for a Langfuse instance.
type SavedLangfuseConfig struct {
	BaseURL   string `json:"base_url"`
	PublicKey string `json:"public_key"`
	SecretKey string `json:"secret_key"`
}

// SavedLangSmithConfig holds opt-in local credentials for a LangSmith instance.
type SavedLangSmithConfig struct {
	BaseURL string `json:"base_url"`
	APIKey  string `json:"api_key"`
	Project string `json:"project,omitempty"`
}

// SavedMLflowConfig holds opt-in local credentials for an MLflow Tracking server.
type SavedMLflowConfig struct {
	BaseURL      string `json:"base_url"`
	Token        string `json:"token,omitempty"`
	ExperimentID string `json:"experiment_id,omitempty"`
}

// SavedTempoConfig holds opt-in local credentials for a Grafana Tempo or Jaeger server.
type SavedTempoConfig struct {
	BaseURL string `json:"base_url"`
	Token   string `json:"token,omitempty"`
}

// SavedClickHouseConfig holds opt-in local credentials for a read-only ClickHouse server.
type SavedClickHouseConfig struct {
	BaseURL  string `json:"base_url"`
	Database string `json:"database,omitempty"`
	Table    string `json:"table,omitempty"`
	User     string `json:"user,omitempty"`
	Password string `json:"password,omitempty"`
}

// SavedLangfuseCHConfig holds opt-in local credentials for direct Langfuse v3 ClickHouse access.
type SavedLangfuseCHConfig struct {
	BaseURL   string `json:"base_url"`
	Database  string `json:"database,omitempty"`
	ProjectID string `json:"project_id"`
	User      string `json:"user,omitempty"`
	Password  string `json:"password,omitempty"`
}

// SavedConnections stores opt-in 0600 backend configurations on the local machine.
type SavedConnections struct {
	ActiveBackend string                 `json:"active_backend,omitempty"`
	Langfuse      *SavedLangfuseConfig   `json:"langfuse,omitempty"`
	LangSmith     *SavedLangSmithConfig  `json:"langsmith,omitempty"`
	MLflow        *SavedMLflowConfig     `json:"mlflow,omitempty"`
	Tempo         *SavedTempoConfig      `json:"tempo,omitempty"`
	ClickHouse    *SavedClickHouseConfig `json:"clickhouse,omitempty"`
	LangfuseCH    *SavedLangfuseCHConfig `json:"langfuse_ch,omitempty"`
}

// SavedBackendSummary exposes non-secret metadata for a saved backend to the UI.
type SavedBackendSummary struct {
	Backend      string `json:"backend"`
	BaseURL      string `json:"base_url"`
	AccountHint  string `json:"account_hint,omitempty"`
	Project      string `json:"project,omitempty"`
	ProjectID    string `json:"project_id,omitempty"`
	ExperimentID string `json:"experiment_id,omitempty"`
	Database     string `json:"database,omitempty"`
	Table        string `json:"table,omitempty"`
	User         string `json:"user,omitempty"`
}

func resolveConfigPath(configDir string) (string, error) {
	dir := strings.TrimSpace(configDir)
	if dir == "" {
		base, err := os.UserConfigDir()
		if err != nil {
			return "", fmt.Errorf("resolve user config dir: %w", err)
		}
		dir = filepath.Join(base, "seismo")
	}
	return filepath.Join(dir, connectionsFileName), nil
}

func rejectSymlink(path string) error {
	info, err := os.Lstat(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("refusing symlink at %s", path)
	}
	return nil
}

// LoadSavedConnections loads opt-in local connections, returning an empty store if none exist.
func LoadSavedConnections(configDir string) (*SavedConnections, error) {
	path, err := resolveConfigPath(configDir)
	if err != nil {
		return nil, err
	}
	if err := rejectSymlink(filepath.Dir(path)); err != nil {
		return nil, err
	}
	if err := rejectSymlink(path); err != nil {
		return nil, err
	}
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return &SavedConnections{}, nil
		}
		return nil, fmt.Errorf("read saved connections: %w", err)
	}
	var sc SavedConnections
	if err := json.Unmarshal(data, &sc); err != nil {
		return nil, fmt.Errorf("parse saved connections: %w", err)
	}
	return &sc, nil
}

// SaveConnections writes local connections atomically with 0700 directory and 0600 file permissions.
func SaveConnections(configDir string, sc *SavedConnections) error {
	if sc == nil {
		return errors.New("connections payload is nil")
	}
	path, err := resolveConfigPath(configDir)
	if err != nil {
		return err
	}
	dir := filepath.Dir(path)
	if err := rejectSymlink(dir); err != nil {
		return err
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("create config dir: %w", err)
	}
	if err := rejectSymlink(dir); err != nil {
		return err
	}
	if err := rejectSymlink(path); err != nil {
		return err
	}
	if err := os.Chmod(dir, 0o700); err != nil {
		return fmt.Errorf("chmod config dir: %w", err)
	}

	payload, err := json.MarshalIndent(sc, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal saved connections: %w", err)
	}
	payload = append(payload, '\n')

	tmp, err := os.CreateTemp(dir, ".connections-*.tmp")
	if err != nil {
		return fmt.Errorf("create temp config file: %w", err)
	}
	tmpPath := tmp.Name()
	cleanup := func() { _ = os.Remove(tmpPath) }

	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		cleanup()
		return fmt.Errorf("chmod temp config file: %w", err)
	}
	if _, err := tmp.Write(payload); err != nil {
		_ = tmp.Close()
		cleanup()
		return fmt.Errorf("write temp config file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		cleanup()
		return fmt.Errorf("close temp config file: %w", err)
	}
	if err := os.Chmod(tmpPath, 0o600); err != nil {
		cleanup()
		return fmt.Errorf("enforce 0600 config file: %w", err)
	}
	if err := os.Rename(tmpPath, path); err != nil {
		cleanup()
		return fmt.Errorf("replace config file: %w", err)
	}
	return nil
}

// DeleteSavedBackend removes one saved backend entry and deletes the file if none remain.
func DeleteSavedBackend(configDir, backend string) error {
	sc, err := LoadSavedConnections(configDir)
	if err != nil {
		return err
	}
	b := strings.ToLower(strings.TrimSpace(backend))
	switch b {
	case "langfuse":
		sc.Langfuse = nil
	case "langsmith":
		sc.LangSmith = nil
	case "mlflow":
		sc.MLflow = nil
	case "tempo":
		sc.Tempo = nil
	case "clickhouse":
		sc.ClickHouse = nil
	case "langfuse-ch":
		sc.LangfuseCH = nil
	case "", "all":
		sc.Langfuse = nil
		sc.LangSmith = nil
		sc.MLflow = nil
		sc.Tempo = nil
		sc.ClickHouse = nil
		sc.LangfuseCH = nil
		sc.ActiveBackend = ""
	default:
		return fmt.Errorf("unsupported backend %q", backend)
	}
	if strings.EqualFold(sc.ActiveBackend, b) {
		sc.ActiveBackend = sc.firstSavedBackend()
	}
	if sc.isEmpty() {
		path, err := resolveConfigPath(configDir)
		if err != nil {
			return err
		}
		if err := rejectSymlink(filepath.Dir(path)); err != nil {
			return err
		}
		if err := rejectSymlink(path); err != nil {
			return err
		}
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("remove empty config file: %w", err)
		}
		return nil
	}
	return SaveConnections(configDir, sc)
}

func (sc *SavedConnections) isEmpty() bool {
	return sc == nil || (sc.Langfuse == nil && sc.LangSmith == nil && sc.MLflow == nil && sc.Tempo == nil && sc.ClickHouse == nil && sc.LangfuseCH == nil)
}

func (sc *SavedConnections) firstSavedBackend() string {
	if sc == nil {
		return ""
	}
	switch {
	case sc.Langfuse != nil:
		return "langfuse"
	case sc.LangSmith != nil:
		return "langsmith"
	case sc.MLflow != nil:
		return "mlflow"
	case sc.Tempo != nil:
		return "tempo"
	case sc.ClickHouse != nil:
		return "clickhouse"
	case sc.LangfuseCH != nil:
		return "langfuse-ch"
	default:
		return ""
	}
}

// Summaries returns non-secret metadata for every saved backend configuration.
func (sc *SavedConnections) Summaries() []SavedBackendSummary {
	if sc == nil {
		return []SavedBackendSummary{}
	}
	out := make([]SavedBackendSummary, 0, 6)
	if sc.Langfuse != nil {
		out = append(out, SavedBackendSummary{
			Backend:     "langfuse",
			BaseURL:     firstNonEmpty(sc.Langfuse.BaseURL, "https://cloud.langfuse.com"),
			AccountHint: MaskKeyHint(sc.Langfuse.PublicKey),
		})
	}
	if sc.LangSmith != nil {
		out = append(out, SavedBackendSummary{
			Backend:     "langsmith",
			BaseURL:     firstNonEmpty(sc.LangSmith.BaseURL, "https://api.smith.langchain.com"),
			AccountHint: MaskKeyHint(sc.LangSmith.APIKey),
			Project:     sc.LangSmith.Project,
		})
	}
	if sc.MLflow != nil {
		out = append(out, SavedBackendSummary{
			Backend:      "mlflow",
			BaseURL:      sc.MLflow.BaseURL,
			AccountHint:  MaskKeyHint(sc.MLflow.Token),
			ExperimentID: sc.MLflow.ExperimentID,
		})
	}
	if sc.Tempo != nil {
		out = append(out, SavedBackendSummary{
			Backend:     "tempo",
			BaseURL:     sc.Tempo.BaseURL,
			AccountHint: MaskKeyHint(sc.Tempo.Token),
		})
	}
	if sc.ClickHouse != nil {
		hint := strings.TrimSpace(sc.ClickHouse.User)
		if hint == "" {
			hint = MaskKeyHint(sc.ClickHouse.Password)
		}
		out = append(out, SavedBackendSummary{
			Backend:     "clickhouse",
			BaseURL:     sc.ClickHouse.BaseURL,
			AccountHint: hint,
			Database:    firstNonEmpty(sc.ClickHouse.Database, "default"),
			Table:       firstNonEmpty(sc.ClickHouse.Table, "otel_traces"),
			User:        sc.ClickHouse.User,
		})
	}
	if sc.LangfuseCH != nil {
		hint := strings.TrimSpace(sc.LangfuseCH.User)
		if hint == "" {
			hint = MaskKeyHint(sc.LangfuseCH.Password)
		}
		out = append(out, SavedBackendSummary{
			Backend:     "langfuse-ch",
			BaseURL:     sc.LangfuseCH.BaseURL,
			AccountHint: hint,
			Database:    firstNonEmpty(sc.LangfuseCH.Database, "default"),
			ProjectID:   sc.LangfuseCH.ProjectID,
			User:        sc.LangfuseCH.User,
		})
	}
	return out
}

// BuildConnectorFromSaved constructs a read-only connector from saved credentials without exposing secrets.
func BuildConnectorFromSaved(sc *SavedConnections, backend string) (ingest.Connector, string, string, error) {
	if sc == nil {
		return nil, "", "", errors.New("no saved connections")
	}
	target := strings.ToLower(strings.TrimSpace(backend))
	if target == "" {
		target = strings.ToLower(strings.TrimSpace(sc.ActiveBackend))
	}
	if target == "" {
		target = sc.firstSavedBackend()
	}
	switch target {
	case "langfuse":
		if sc.Langfuse == nil {
			return nil, "", "", errors.New("no saved langfuse connection")
		}
		base := firstNonEmpty(sc.Langfuse.BaseURL, "https://cloud.langfuse.com")
		conn, err := ingest.NewLangfuseConnector(ingest.LangfuseConfig{
			BaseURL:       base,
			PublicKey:     sc.Langfuse.PublicKey,
			SecretKey:     sc.Langfuse.SecretKey,
			CheckpointDir: ingest.DefaultCheckpointDir(),
		})
		return conn, base, MaskKeyHint(sc.Langfuse.PublicKey), err
	case "langsmith":
		if sc.LangSmith == nil {
			return nil, "", "", errors.New("no saved langsmith connection")
		}
		base := firstNonEmpty(sc.LangSmith.BaseURL, "https://api.smith.langchain.com")
		conn, err := ingest.NewLangSmithConnector(ingest.LangSmithConfig{
			BaseURL: base,
			APIKey:  sc.LangSmith.APIKey,
			Project: sc.LangSmith.Project,
		})
		return conn, base, MaskKeyHint(sc.LangSmith.APIKey), err
	case "mlflow":
		if sc.MLflow == nil {
			return nil, "", "", errors.New("no saved mlflow connection")
		}
		conn, err := ingest.NewMLflowConnector(ingest.MLflowConfig{
			BaseURL:      sc.MLflow.BaseURL,
			Token:        sc.MLflow.Token,
			ExperimentID: sc.MLflow.ExperimentID,
		})
		return conn, sc.MLflow.BaseURL, MaskKeyHint(sc.MLflow.Token), err
	case "tempo":
		if sc.Tempo == nil {
			return nil, "", "", errors.New("no saved tempo connection")
		}
		conn, err := ingest.NewTempoConnector(ingest.TempoConfig{
			BaseURL: sc.Tempo.BaseURL,
			Token:   sc.Tempo.Token,
		})
		return conn, sc.Tempo.BaseURL, MaskKeyHint(sc.Tempo.Token), err
	case "clickhouse":
		if sc.ClickHouse == nil {
			return nil, "", "", errors.New("no saved clickhouse connection")
		}
		conn, err := ingest.NewClickHouseConnector(ingest.ClickHouseConfig{
			BaseURL:  sc.ClickHouse.BaseURL,
			Database: sc.ClickHouse.Database,
			Table:    sc.ClickHouse.Table,
			User:     sc.ClickHouse.User,
			Password: sc.ClickHouse.Password,
		})
		hint := strings.TrimSpace(sc.ClickHouse.User)
		if hint == "" {
			hint = MaskKeyHint(sc.ClickHouse.Password)
		}
		return conn, sc.ClickHouse.BaseURL, hint, err
	case "langfuse-ch":
		if sc.LangfuseCH == nil {
			return nil, "", "", errors.New("no saved langfuse-ch connection")
		}
		conn, err := ingest.NewLangfuseCHConnector(ingest.LangfuseCHConfig{
			BaseURL:   sc.LangfuseCH.BaseURL,
			Database:  sc.LangfuseCH.Database,
			ProjectID: sc.LangfuseCH.ProjectID,
			User:      sc.LangfuseCH.User,
			Password:  sc.LangfuseCH.Password,
		})
		hint := strings.TrimSpace(sc.LangfuseCH.User)
		if hint == "" {
			hint = MaskKeyHint(sc.LangfuseCH.Password)
		}
		return conn, sc.LangfuseCH.BaseURL, hint, err
	default:
		return nil, "", "", errors.New("no saved backend configured")
	}
}

// MaskKeyHint returns a short masked suffix suitable for UI display without exposing credentials.
func MaskKeyHint(s string) string {
	trimmed := strings.TrimSpace(s)
	if trimmed == "" {
		return ""
	}
	if len(trimmed) <= 4 {
		return "****"
	}
	return "****" + trimmed[len(trimmed)-4:]
}
