package staging

import (
	"os"
	"path/filepath"
	"testing"
)

func TestStagingMarkerSelectiveCleanupAndSafeRemove(t *testing.T) {
	base := t.TempDir()

	m1, err := Init(base)
	if err != nil {
		t.Fatalf("first Init failed: %v", err)
	}

	markerPath := filepath.Join(m1.Dir(), MarkerFile)
	if _, err := os.Stat(markerPath); err != nil {
		t.Fatalf("expected marker file to exist: %v", err)
	}

	// Simulate an orphaned read-only job file and an unrelated file
	orphan := filepath.Join(m1.Dir(), "job-orphan-123.bin")
	if err := os.WriteFile(orphan, []byte("orphan"), 0o400); err != nil {
		t.Fatalf("write orphan: %v", err)
	}
	unrelated := filepath.Join(m1.Dir(), "keep-me.txt")
	if err := os.WriteFile(unrelated, []byte("keep"), 0o600); err != nil {
		t.Fatalf("write unrelated: %v", err)
	}

	// Re-init simulates restart after crash
	m2, err := Init(base)
	if err != nil {
		t.Fatalf("second Init failed: %v", err)
	}

	if _, err := os.Stat(orphan); !os.IsNotExist(err) {
		t.Fatalf("expected orphan job file to be removed, got err=%v", err)
	}
	if _, err := os.Stat(unrelated); err != nil {
		t.Fatalf("expected unrelated file to remain intact, got err=%v", err)
	}

	// Verify FileURI formatting
	uri := FileURI(filepath.Join(m2.Dir(), "job-1.bin"))
	if uri[:7] != "file://" {
		t.Fatalf("unexpected FileURI: %s", uri)
	}
}
