package staging

import (
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
)

const (
	SubdirName = "doc-puzzle-staging"
	MarkerFile = ".doc-puzzle-staging-marker"
)

type Manager struct {
	dir string
}

// Init creates a dedicated subdirectory `<baseDir>/doc-puzzle-staging` with a marker file.
// If the marker already exists from a previous run, only orphaned `job-*.bin` regular files
// are removed, keeping any unrelated files untouched.
func Init(baseDir string) (*Manager, error) {
	if strings.TrimSpace(baseDir) == "" {
		baseDir = os.TempDir()
	}

	absBase, err := filepath.Abs(baseDir)
	if err != nil {
		return nil, fmt.Errorf("risoluzione staging baseDir: %w", err)
	}

	dir := filepath.Join(absBase, SubdirName)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("creazione directory staging %s: %w", dir, err)
	}

	markerPath := filepath.Join(dir, MarkerFile)
	if _, err := os.Stat(markerPath); err == nil {
		if cleanErr := cleanOrphanedJobs(dir); cleanErr != nil {
			return nil, cleanErr
		}
	} else if os.IsNotExist(err) {
		if writeErr := os.WriteFile(markerPath, []byte("doc-puzzle-staging-v1\n"), 0o600); writeErr != nil {
			return nil, fmt.Errorf("scrittura marker staging: %w", writeErr)
		}
	} else {
		return nil, fmt.Errorf("verifica marker staging: %w", err)
	}

	return &Manager{dir: dir}, nil
}

func (m *Manager) Dir() string {
	return m.dir
}

func (m *Manager) CreateJobTemp(jobID string) (*os.File, string, error) {
	f, err := os.CreateTemp(m.dir, "job-"+jobID+"-*.bin")
	if err != nil {
		return nil, "", err
	}
	return f, f.Name(), nil
}

// SealReadOnly sets 0400 permissions on staged files before Rust/Python read them.
func (m *Manager) SealReadOnly(path string) error {
	return os.Chmod(path, 0o400)
}

// SafeRemove restores write permissions before removing, preventing Windows Access Denied on 0400 files.
func SafeRemove(path string) error {
	if path == "" {
		return nil
	}
	_ = os.Chmod(path, 0o600)
	err := os.Remove(path)
	if os.IsNotExist(err) {
		return nil
	}
	return err
}

func FileURI(absPath string) string {
	slashed := filepath.ToSlash(absPath)
	if !strings.HasPrefix(slashed, "/") {
		slashed = "/" + slashed
	}
	u := url.URL{Scheme: "file", Path: slashed}
	return u.String()
}

func cleanOrphanedJobs(dir string) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return fmt.Errorf("lettura directory staging %s: %w", dir, err)
	}
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if strings.HasPrefix(name, "job-") && strings.HasSuffix(name, ".bin") {
			if remErr := SafeRemove(filepath.Join(dir, name)); remErr != nil {
				return fmt.Errorf("rimozione residuo %s: %w", name, remErr)
			}
		}
	}
	return nil
}
