package eval

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// LoadScenarios reads, validates, and resolves all JSON benchmark scenarios in scenariosDir.
func LoadScenarios(scenariosDir string) ([]Scenario, error) {
	if strings.TrimSpace(scenariosDir) == "" {
		return nil, errors.New("scenarios directory is required")
	}

	entries, err := os.ReadDir(scenariosDir)
	if err != nil {
		return nil, fmt.Errorf("read scenarios directory %q: %w", scenariosDir, err)
	}

	var names []string
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		names = append(names, entry.Name())
	}
	sort.Strings(names)

	if len(names) == 0 {
		return nil, fmt.Errorf("no scenario JSON files found in %q", scenariosDir)
	}

	scenarios := make([]Scenario, 0, len(names))
	seenIDs := make(map[string]bool, len(names))
	for _, name := range names {
		fullPath := filepath.Join(scenariosDir, name)
		data, err := os.ReadFile(fullPath)
		if err != nil {
			return nil, fmt.Errorf("read scenario %q: %w", fullPath, err)
		}

		var sc Scenario
		if err := json.Unmarshal(data, &sc); err != nil {
			return nil, fmt.Errorf("decode scenario %q: %w", fullPath, err)
		}
		if err := validateScenario(sc); err != nil {
			return nil, fmt.Errorf("invalid scenario %q: %w", fullPath, err)
		}
		if seenIDs[sc.ID] {
			return nil, fmt.Errorf("duplicate scenario id %q in %q", sc.ID, fullPath)
		}
		seenIDs[sc.ID] = true

		resolved, err := resolveCorpusPath(scenariosDir, sc.CorpusFile)
		if err != nil {
			return nil, fmt.Errorf("resolve corpus for scenario %q: %w", sc.ID, err)
		}
		sc.CorpusFile = resolved
		scenarios = append(scenarios, sc)
	}

	return scenarios, nil
}

func validateScenario(sc Scenario) error {
	switch {
	case strings.TrimSpace(sc.ID) == "":
		return errors.New("id is required")
	case strings.TrimSpace(sc.Category) == "":
		return errors.New("category is required")
	case strings.TrimSpace(sc.Title) == "":
		return errors.New("title is required")
	case strings.TrimSpace(sc.Prompt) == "":
		return errors.New("prompt is required")
	case strings.TrimSpace(sc.CorpusFile) == "":
		return errors.New("corpus_file is required")
	case strings.TrimSpace(sc.ExpectedSpanID) == "":
		return errors.New("expected_span_id is required")
	case strings.TrimSpace(sc.ExpectedFailureMode) == "":
		return errors.New("expected_failure_mode is required")
	case sc.MaxAcceptableTokens <= 0:
		return errors.New("max_acceptable_tokens must be positive")
	}
	return nil
}

func resolveCorpusPath(scenariosDir, corpusFile string) (string, error) {
	if filepath.IsAbs(corpusFile) {
		if fileExists(corpusFile) {
			return filepath.Clean(corpusFile), nil
		}
		return "", fmt.Errorf("corpus file %q not found", corpusFile)
	}

	if fileExists(corpusFile) {
		return filepath.Clean(corpusFile), nil
	}

	direct := filepath.Join(scenariosDir, corpusFile)
	if fileExists(direct) {
		return filepath.Clean(direct), nil
	}

	absDir, err := filepath.Abs(scenariosDir)
	if err != nil {
		return "", fmt.Errorf("resolve scenarios dir %q: %w", scenariosDir, err)
	}

	// Walk upward from scenariosDir so repo-relative paths resolve from any working directory.
	for dir := absDir; ; {
		candidate := filepath.Join(dir, corpusFile)
		if fileExists(candidate) {
			return filepath.Clean(candidate), nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			break
		}
		dir = parent
	}

	return "", fmt.Errorf("corpus file %q not found relative to %q", corpusFile, scenariosDir)
}

func fileExists(path string) bool {
	info, err := os.Stat(path)
	return err == nil && !info.IsDir()
}
