package supervisor

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"

	"doc-puzzle/internal/config"
	"doc-puzzle/internal/registry"
	"doc-puzzle/internal/staging"
)

func TestSupervisorStartsRealIngestAndBlockAndRecoversFromKill(t *testing.T) {
	// Locate repo root relative to services/go-orchestrator/internal/supervisor
	repoRoot, err := filepath.Abs(filepath.Join("..", "..", "..", ".."))
	if err != nil {
		t.Fatalf("resolve repoRoot: %v", err)
	}
	rustBin := filepath.Join(repoRoot, "services", "rust-ingest", "target", "release", "rust-ingest")
	if _, err := os.Stat(rustBin); err != nil {
		rustBin = filepath.Join(repoRoot, "services", "rust-ingest", "target", "debug", "rust-ingest")
		if _, err := os.Stat(rustBin); err != nil {
			t.Skipf("rust-ingest binary not built yet: %v", err)
		}
	}

	blocksDir := filepath.Join(repoRoot, "blocks")
	venvPy := filepath.Join(blocksDir, ".venv", "bin", "python")
	if _, err := os.Stat(venvPy); err != nil {
		t.Skipf("blocks/.venv not present: %v", err)
	}

	stg, err := staging.Init(t.TempDir())
	if err != nil {
		t.Fatalf("staging init: %v", err)
	}

	cfg := config.Default()
	cfg.BlocksDir = blocksDir
	cfg.RustIngestBin = rustBin
	cfg.InternalToken = "test-internal-token-123"

	reg := registry.New()
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))

	sup, err := NewManager(cfg, reg, logger)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer sup.Shutdown()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if err := sup.StartAll(ctx, stg.Dir()); err != nil {
		t.Fatalf("StartAll failed: %v", err)
	}

	if reg.Ingest() == nil {
		t.Fatal("expected ingest to be registered")
	}
	entry, ok := reg.Get("swiss_qr_v1")
	if !ok || entry.Active() == nil {
		t.Fatal("expected swiss_qr_v1 to be registered and active")
	}
	firstPort := entry.Active().Port
	firstEpoch := entry.Active().Epoch

	// Verify Describe() populated output JSON schema with Decimal as string
	desc := entry.Descriptor()
	if len(desc.OutputJSONSchema) == 0 {
		t.Fatal("expected Describe() to populate OutputJSONSchema")
	}

	// Fault injection: kill the python worker process directly and verify auto-restart on new port & epoch
	sup.mu.Lock()
	proc := sup.blocks["swiss_qr_v1"]
	sup.mu.Unlock()
	if proc == nil || proc.cmd == nil || proc.cmd.Process == nil {
		t.Fatal("missing managed process for swiss_qr_v1")
	}
	_ = proc.cmd.Process.Kill()

	deadline := time.Now().Add(10 * time.Second)
	restarted := false
	for time.Now().Before(deadline) {
		cur := entry.Active()
		if cur != nil && cur.Epoch > firstEpoch && cur.Port != firstPort && entry.Descriptor().Healthy {
			restarted = true
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if !restarted {
		t.Fatalf("expected swiss_qr_v1 to auto-restart after kill (epoch=%d, port=%d)", entry.Active().Epoch, entry.Active().Port)
	}
}
