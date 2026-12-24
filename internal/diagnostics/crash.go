package diagnostics

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

const (
	crashDirPerm    = 0o700
	crashFilePerm   = 0o600
	crashFilePrefix = "crash-"
	crashFileSuffix = ".json"
)

// ResolveCrashDir returns the local directory where sanitized crash reports are stored.
func ResolveCrashDir(configDir string) (string, error) {
	dir := strings.TrimSpace(configDir)
	if dir != "" {
		return filepath.Join(dir, "crashes"), nil
	}
	base, err := os.UserConfigDir()
	if err != nil {
		return "", fmt.Errorf("diagnostics: resolve user config dir: %w", err)
	}
	return filepath.Join(base, "seismo", "crashes"), nil
}

// SaveCrash persists a scrubbed crash report atomically with 0700/0600 permissions and prunes older reports.
func SaveCrash(configDir, surface, cmd string, recovered any, stack []byte) (*CrashReport, string, error) {
	dir, err := ResolveCrashDir(configDir)
	if err != nil {
		return nil, "", err
	}
	if err := rejectSymlinkDirIfExists(filepath.Dir(dir)); err != nil {
		return nil, "", err
	}
	if err := ensureSecureDir(dir); err != nil {
		return nil, "", err
	}

	now := time.Now().UTC()
	id := newRandomID()
	msg := "unknown panic"
	if recovered != nil {
		msg = fmt.Sprint(recovered)
	}

	report := &CrashReport{
		Schema:    SchemaVersion,
		ID:        id,
		Timestamp: now.Truncate(time.Second).Format(time.RFC3339),
		Surface:   ScrubText(strings.TrimSpace(surface), 64),
		Command:   ScrubText(strings.TrimSpace(cmd), 256),
		Message:   ScrubText(strings.TrimSpace(msg), 1024),
		Stack:     ScrubStack(stack),
		Env:       CurrentEnv(),
	}

	payload, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		return nil, "", fmt.Errorf("diagnostics: marshal crash report: %w", err)
	}
	payload = append(payload, '\n')

	fileName := fmt.Sprintf("%s%019d-%s%s", crashFilePrefix, now.UnixNano(), id, crashFileSuffix)
	targetPath := filepath.Join(dir, fileName)
	if err := writeFileAtomic(dir, targetPath, payload); err != nil {
		return nil, "", err
	}

	if err := pruneCrashFiles(dir, MaxCrashFiles); err != nil {
		return report, targetPath, err
	}
	return report, targetPath, nil
}

// LatestCrash returns the newest valid crash report and the total count of stored crash files.
func LatestCrash(configDir string) (*CrashReport, int, error) {
	dir, err := ResolveCrashDir(configDir)
	if err != nil {
		return nil, 0, err
	}
	if err := rejectSymlinkDirIfExists(filepath.Dir(dir)); err != nil {
		return nil, 0, err
	}
	exists, err := checkSecureDirIfExists(dir)
	if err != nil || !exists {
		return nil, 0, err
	}

	files, err := listRegularCrashFiles(dir)
	if err != nil {
		return nil, 0, err
	}
	if len(files) == 0 {
		return nil, 0, nil
	}

	for i := len(files) - 1; i >= 0; i-- {
		path := filepath.Join(dir, files[i])
		if err := rejectSymlinkFile(path); err != nil {
			continue
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			continue
		}
		var rep CrashReport
		if err := json.Unmarshal(raw, &rep); err != nil {
			continue
		}
		if rep.ID == "" && rep.Message == "" && rep.Timestamp == "" {
			continue
		}
		return &rep, len(files), nil
	}
	return nil, len(files), nil
}

// ClearCrashes safely deletes all regular crash report files from the crash directory.
func ClearCrashes(configDir string) (int, error) {
	dir, err := ResolveCrashDir(configDir)
	if err != nil {
		return 0, err
	}
	if err := rejectSymlinkDirIfExists(filepath.Dir(dir)); err != nil {
		return 0, err
	}
	exists, err := checkSecureDirIfExists(dir)
	if err != nil || !exists {
		return 0, err
	}

	files, err := listRegularCrashFiles(dir)
	if err != nil {
		return 0, err
	}
	removed := 0
	for _, name := range files {
		path := filepath.Join(dir, name)
		if err := rejectSymlinkFile(path); err != nil {
			continue
		}
		if err := os.Remove(path); err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return removed, fmt.Errorf("diagnostics: remove crash file: %w", err)
		}
		removed++
	}
	return removed, nil
}

func ensureSecureDir(dir string) error {
	if err := rejectSymlinkDirIfExists(dir); err != nil {
		return err
	}
	if err := os.MkdirAll(dir, crashDirPerm); err != nil {
		return fmt.Errorf("diagnostics: create crash dir: %w", err)
	}
	if err := rejectSymlinkDirIfExists(dir); err != nil {
		return err
	}
	if err := os.Chmod(dir, crashDirPerm); err != nil {
		return fmt.Errorf("diagnostics: chmod crash dir: %w", err)
	}
	return nil
}

func checkSecureDirIfExists(dir string) (bool, error) {
	info, err := os.Lstat(dir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, fmt.Errorf("diagnostics: stat crash dir: %w", err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return false, fmt.Errorf("diagnostics: refusing symlink dir %s", dir)
	}
	if !info.IsDir() {
		return false, fmt.Errorf("diagnostics: crash path %s is not a directory", dir)
	}
	return true, nil
}

func rejectSymlinkDirIfExists(dir string) error {
	_, err := checkSecureDirIfExists(dir)
	return err
}

func rejectSymlinkFile(path string) error {
	info, err := os.Lstat(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("diagnostics: stat file: %w", err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("diagnostics: refusing symlink file %s", path)
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("diagnostics: refusing non-regular file %s", path)
	}
	return nil
}

func writeFileAtomic(dir, targetPath string, payload []byte) error {
	if err := rejectSymlinkFile(targetPath); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".crash-*.tmp")
	if err != nil {
		return fmt.Errorf("diagnostics: create temp crash file: %w", err)
	}
	tmpPath := tmp.Name()
	cleanup := func() { _ = os.Remove(tmpPath) }

	if err := tmp.Chmod(crashFilePerm); err != nil {
		_ = tmp.Close()
		cleanup()
		return fmt.Errorf("diagnostics: chmod temp crash file: %w", err)
	}
	if _, err := tmp.Write(payload); err != nil {
		_ = tmp.Close()
		cleanup()
		return fmt.Errorf("diagnostics: write temp crash file: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		cleanup()
		return fmt.Errorf("diagnostics: sync temp crash file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		cleanup()
		return fmt.Errorf("diagnostics: close temp crash file: %w", err)
	}
	if err := os.Chmod(tmpPath, crashFilePerm); err != nil {
		cleanup()
		return fmt.Errorf("diagnostics: enforce 0600 crash file: %w", err)
	}
	if err := rejectSymlinkFile(targetPath); err != nil {
		cleanup()
		return err
	}
	if err := os.Rename(tmpPath, targetPath); err != nil {
		cleanup()
		return fmt.Errorf("diagnostics: rename crash file: %w", err)
	}
	return nil
}

func listRegularCrashFiles(dir string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("diagnostics: read crash dir: %w", err)
	}
	files := make([]string, 0, len(entries))
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasPrefix(name, crashFilePrefix) || !strings.HasSuffix(name, crashFileSuffix) {
			continue
		}
		path := filepath.Join(dir, name)
		info, err := os.Lstat(path)
		if err != nil {
			continue
		}
		if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
			continue
		}
		files = append(files, name)
	}
	sort.Strings(files)
	return files, nil
}

func pruneCrashFiles(dir string, maxFiles int) error {
	if maxFiles <= 0 {
		return nil
	}
	files, err := listRegularCrashFiles(dir)
	if err != nil {
		return err
	}
	if len(files) <= maxFiles {
		return nil
	}
	for _, name := range files[:len(files)-maxFiles] {
		path := filepath.Join(dir, name)
		if err := rejectSymlinkFile(path); err != nil {
			continue
		}
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("diagnostics: prune crash file: %w", err)
		}
	}
	return nil
}
