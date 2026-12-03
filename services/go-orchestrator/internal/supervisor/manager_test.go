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
	cfg.BlockReplicasOverride = "2"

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

	desc := entry.Descriptor()
	if desc.Replicas != 2 || desc.HealthyReplicas != 2 {
		t.Fatalf("expected 2 healthy replicas, got %+v", desc)
	}
	if desc.NeedsText {
		t.Fatal("expected swiss_qr_v1 NeedsText=false")
	}
	if len(desc.OutputJSONSchema) == 0 {
		t.Fatal("expected Describe() to populate OutputJSONSchema")
	}

	// Fault injection: kill replica 0 and verify replica 0 auto-restarts while replica 1 stays healthy
	key0 := replicaKey("swiss_qr_v1", 0)
	sup.mu.Lock()
	proc := sup.blocks[key0]
	sup.mu.Unlock()
	if proc == nil || proc.cmd == nil || proc.cmd.Process == nil {
		t.Fatalf("missing managed process for %s", key0)
	}
	firstEpoch := proc.epoch
	_ = proc.cmd.Process.Kill()

	deadline := time.Now().Add(10 * time.Second)
	restarted := false
	for time.Now().Before(deadline) {
		sup.mu.Lock()
		curProc := sup.blocks[key0]
		sup.mu.Unlock()
		if curProc != nil && curProc.epoch > firstEpoch && entry.Descriptor().HealthyReplicas == 2 {
			restarted = true
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if !restarted {
		t.Fatalf("expected %s to auto-restart after kill", key0)
	}

	// Verify UDS socket permissions (0600) on Unix for both Rust ingest and Python block
	if sup.useUDS() {
		ingest := reg.Ingest()
		if ingest == nil || len(ingest.Endpoint) < 7 || ingest.Endpoint[:7] != "unix://" {
			t.Fatalf("expected unix:// ingest endpoint, got %+v", ingest)
		}
		info, err := os.Stat(ingest.Endpoint[7:])
		if err != nil {
			t.Fatalf("stat ingest UDS socket: %v", err)
		}
		if info.Mode().Perm() != 0o600 {
			t.Fatalf("expected 0600 permissions on ingest UDS socket, got %o", info.Mode().Perm())
		}

		blk := entry.Active()
		if blk == nil || len(blk.Endpoint) < 7 || blk.Endpoint[:7] != "unix://" {
			t.Fatalf("expected unix:// block endpoint, got %+v", blk)
		}
		bInfo, err := os.Stat(blk.Endpoint[7:])
		if err != nil {
			t.Fatalf("stat block UDS socket: %v", err)
		}
		if bInfo.Mode().Perm() != 0o600 {
			t.Fatalf("expected 0600 permissions on block UDS socket, got %o", bInfo.Mode().Perm())
		}
	}
}

func TestSupervisorLazyBlockWakeAndIdleReap(t *testing.T) {
	repoRoot, err := filepath.Abs(filepath.Join("..", "..", "..", ".."))
	if err != nil {
		t.Fatalf("resolve repoRoot: %v", err)
	}
	rustBin := filepath.Join(repoRoot, "services", "rust-ingest", "target", "release", "rust-ingest")
	if _, err := os.Stat(rustBin); err != nil {
		t.Skipf("rust-ingest binary not built: %v", err)
	}
	venvPy := filepath.Join(repoRoot, "blocks", ".venv", "bin", "python")
	if _, err := os.Stat(venvPy); err != nil {
		t.Skipf("blocks/.venv not present: %v", err)
	}

	// Build a temporary workspace containing a lazy swiss_qr block
	workRoot := t.TempDir()
	blocksRoot := filepath.Join(workRoot, "blocks")
	lazyDir := filepath.Join(blocksRoot, "swiss_qr")
	if err := os.MkdirAll(lazyDir, 0o755); err != nil {
		t.Fatalf("mkdir lazyDir: %v", err)
	}
	// Symlink sdk, gen, .venv, and handler.py from repo blocks
	for _, rel := range []string{"__init__.py", "sdk", "gen", ".venv"} {
		if err := os.Symlink(filepath.Join(repoRoot, "blocks", rel), filepath.Join(blocksRoot, rel)); err != nil {
			t.Fatalf("symlink %s: %v", rel, err)
		}
	}
	for _, rel := range []string{"__init__.py", "handler.py"} {
		if err := os.Symlink(filepath.Join(repoRoot, "blocks", "swiss_qr", rel), filepath.Join(lazyDir, rel)); err != nil {
			t.Fatalf("symlink swiss_qr/%s: %v", rel, err)
		}
	}
	manifest := `name = "swiss_qr_v1"
entrypoint = "handler.py"
max_concurrency = 1
replicas = 1
startup = "lazy"
idle_ttl = "300ms"
version = "1.0.0"
needs_text = false
mimes = ["application/pdf", "image/png"]
`
	if err := os.WriteFile(filepath.Join(lazyDir, "block.toml"), []byte(manifest), 0o600); err != nil {
		t.Fatalf("write lazy block.toml: %v", err)
	}

	stg, err := staging.Init(t.TempDir())
	if err != nil {
		t.Fatalf("staging init: %v", err)
	}

	cfg := config.Default()
	cfg.BlocksDir = blocksRoot
	cfg.RustIngestBin = rustBin
	cfg.InternalToken = "lazy-test-tok"
	cfg.IdleCheckInterval = 80 * time.Millisecond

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
		t.Fatalf("StartAll: %v", err)
	}

	// 1. At boot, lazy block must be SLEEPING with 0 running processes
	entry, ok := reg.Get("swiss_qr_v1")
	if !ok {
		t.Fatal("expected lazy block to be registered at boot")
	}
	if desc := entry.Descriptor(); desc.State != "SLEEPING" || desc.Replicas != 0 || !desc.Healthy {
		t.Fatalf("expected SLEEPING lazy block at boot, got %+v", desc)
	}

	// 2. EnsureBlockAwake wakes the block to RUNNING
	if err := sup.EnsureBlockAwake(ctx, "swiss_qr_v1"); err != nil {
		t.Fatalf("EnsureBlockAwake failed: %v", err)
	}
	if desc := entry.Descriptor(); desc.State != "RUNNING" || desc.HealthyReplicas != 1 {
		t.Fatalf("expected RUNNING after wake, got %+v", desc)
	}

	// 3. After idle_ttl (300ms) with 0 in-flight jobs, reaper must scale back to SLEEPING
	deadline := time.Now().Add(3 * time.Second)
	reaped := false
	for time.Now().Before(deadline) {
		if entry.Descriptor().State == "SLEEPING" {
			reaped = true
			break
		}
		time.Sleep(80 * time.Millisecond)
	}
	if !reaped {
		t.Fatalf("expected lazy block to scale-to-zero back to SLEEPING, state=%s", entry.Descriptor().State)
	}
}

func TestReadProcessRSSMB(t *testing.T) {
	rss := readProcessRSSMB(os.Getpid())
	if rss <= 0 {
		t.Fatalf("expected positive RSS MB for current process pid=%d, got %d", os.Getpid(), rss)
	}
}

func TestSupervisorHealthProbeDoesNotKillBusyWorker(t *testing.T) {
	repoRoot, err := filepath.Abs(filepath.Join("..", "..", "..", ".."))
	if err != nil {
		t.Fatalf("resolve repoRoot: %v", err)
	}
	rustBin := filepath.Join(repoRoot, "services", "rust-ingest", "target", "release", "rust-ingest")
	if _, err := os.Stat(rustBin); err != nil {
		t.Skipf("rust-ingest binary not built: %v", err)
	}
	venvPy := filepath.Join(repoRoot, "blocks", ".venv", "bin", "python")
	if _, err := os.Stat(venvPy); err != nil {
		t.Skipf("blocks/.venv not present: %v", err)
	}

	stg, _ := staging.Init(t.TempDir())
	cfg := config.Default()
	cfg.BlocksDir = filepath.Join(repoRoot, "blocks")
	cfg.RustIngestBin = rustBin
	cfg.InternalToken = "probe-busy-tok"
	cfg.BlockReplicasOverride = "1"
	cfg.HealthCheckInterval = 60 * time.Millisecond
	cfg.WorkerMaxJobs = 0
	cfg.WorkerMaxRSSMB = 0

	reg := registry.New()
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))
	sup, err := NewManager(cfg, reg, logger)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer sup.Shutdown()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := sup.StartAll(ctx, stg.Dir()); err != nil {
		t.Fatalf("StartAll: %v", err)
	}

	entry, _ := reg.Get("swiss_qr_v1")
	worker := entry.Active()
	origPID := worker.WorkerPID
	if origPID <= 0 {
		t.Fatalf("expected WorkerPID > 0, got %d", origPID)
	}

	// Simulate an active in-flight Extract job and let multiple health probe cycles run.
	worker.BeginInFlight()
	time.Sleep(300 * time.Millisecond)
	worker.EndInFlight(true)

	if entry.Active().WorkerPID != origPID {
		t.Fatalf("expected busy worker pid=%d NOT to be killed/restarted by health probe, new pid=%d", origPID, entry.Active().WorkerPID)
	}
}

func TestSupervisorRollingRecycleStartBeforeStopUnderLoad(t *testing.T) {
	repoRoot, err := filepath.Abs(filepath.Join("..", "..", "..", ".."))
	if err != nil {
		t.Fatalf("resolve repoRoot: %v", err)
	}
	rustBin := filepath.Join(repoRoot, "services", "rust-ingest", "target", "release", "rust-ingest")
	if _, err := os.Stat(rustBin); err != nil {
		t.Skipf("rust-ingest binary not built: %v", err)
	}
	venvPy := filepath.Join(repoRoot, "blocks", ".venv", "bin", "python")
	if _, err := os.Stat(venvPy); err != nil {
		t.Skipf("blocks/.venv not present: %v", err)
	}

	stg, _ := staging.Init(t.TempDir())
	cfg := config.Default()
	cfg.BlocksDir = filepath.Join(repoRoot, "blocks")
	cfg.RustIngestBin = rustBin
	cfg.InternalToken = "recycle-tok"
	cfg.BlockReplicasOverride = "1"
	cfg.HealthCheckInterval = 0
	cfg.WorkerMaxJobs = 2

	reg := registry.New()
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))
	sup, err := NewManager(cfg, reg, logger)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer sup.Shutdown()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := sup.StartAll(ctx, stg.Dir()); err != nil {
		t.Fatalf("StartAll: %v", err)
	}

	entry, _ := reg.Get("swiss_qr_v1")
	oldWorker := entry.Active()
	oldPID := oldWorker.WorkerPID

	// Simulate 2 completed jobs PLUS 1 still in-flight while rolling recycle triggers!
	oldWorker.BeginInFlight()
	oldWorker.EndInFlight(true)
	oldWorker.BeginInFlight()
	oldWorker.EndInFlight(true)
	oldWorker.BeginInFlight() // 1 RPC still running on oldWorker during swap!

	sup.runHealthAndRecycleCycle()

	newWorker := entry.Active()
	if newWorker.WorkerPID == oldPID || newWorker.Epoch <= oldWorker.Epoch {
		t.Fatalf("expected new replacement worker via start-before-stop (old pid=%d, new pid=%d)", oldPID, newWorker.WorkerPID)
	}
	if !entry.Descriptor().Healthy {
		t.Fatal("expected zero-downtime Healthy=true immediately after start-before-stop swap")
	}
	// Finish draining oldWorker cleanly
	oldWorker.EndInFlight(true)
}

func TestSupervisorHotReloadFingerprintAndRollbackOnBrokenCode(t *testing.T) {
	repoRoot, err := filepath.Abs(filepath.Join("..", "..", "..", ".."))
	if err != nil {
		t.Fatalf("resolve repoRoot: %v", err)
	}
	rustBin := filepath.Join(repoRoot, "services", "rust-ingest", "target", "release", "rust-ingest")
	if _, err := os.Stat(rustBin); err != nil {
		t.Skipf("rust-ingest binary not built: %v", err)
	}
	venvPy := filepath.Join(repoRoot, "blocks", ".venv", "bin", "python")
	if _, err := os.Stat(venvPy); err != nil {
		t.Skipf("blocks/.venv not present: %v", err)
	}

	workRoot := t.TempDir()
	blocksRoot := filepath.Join(workRoot, "blocks")
	blkDir := filepath.Join(blocksRoot, "swiss_qr")
	_ = os.MkdirAll(blkDir, 0o755)
	for _, rel := range []string{"__init__.py", "sdk", "gen", ".venv"} {
		_ = os.Symlink(filepath.Join(repoRoot, "blocks", rel), filepath.Join(blocksRoot, rel))
	}
	origHandler, _ := os.ReadFile(filepath.Join(repoRoot, "blocks", "swiss_qr", "handler.py"))
	_ = os.WriteFile(filepath.Join(blkDir, "__init__.py"), []byte(""), 0o600)
	_ = os.WriteFile(filepath.Join(blkDir, "handler.py"), origHandler, 0o600)
	origManifest, _ := os.ReadFile(filepath.Join(repoRoot, "blocks", "swiss_qr", "block.toml"))
	_ = os.WriteFile(filepath.Join(blkDir, "block.toml"), origManifest, 0o600)

	stg, _ := staging.Init(t.TempDir())
	cfg := config.Default()
	cfg.BlocksDir = blocksRoot
	cfg.RustIngestBin = rustBin
	cfg.InternalToken = "reload-tok"
	cfg.BlockReplicasOverride = "1"
	cfg.HealthCheckInterval = 0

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
		t.Fatalf("StartAll: %v", err)
	}

	entry, _ := reg.Get("swiss_qr_v1")
	pid1 := entry.Active().WorkerPID

	// 1. Modify handler.py validly (comment change -> fingerprint changes) -> Updated
	_ = os.WriteFile(filepath.Join(blkDir, "handler.py"), append(origHandler, []byte("\n# valid hot reload comment\n")...), 0o600)
	rep1, err := sup.ReloadBlocks(ctx)
	if err != nil {
		t.Fatalf("ReloadBlocks valid: %v", err)
	}
	if len(rep1.Updated) != 1 || rep1.Updated[0] != "swiss_qr_v1" || len(rep1.Errors) != 0 {
		t.Fatalf("expected swiss_qr_v1 in Updated, got %+v", rep1)
	}
	pid2 := entry.Active().WorkerPID
	if pid2 == pid1 {
		t.Fatalf("expected new PID after code fingerprint reload, still %d", pid2)
	}

	// 2. Break handler.py syntax -> Reload must fail safely and KEEP pid2 healthy!
	_ = os.WriteFile(filepath.Join(blkDir, "handler.py"), []byte("def broken(:\n  pass\n"), 0o600)
	rep2, err := sup.ReloadBlocks(ctx)
	if err != nil {
		t.Fatalf("ReloadBlocks returned fatal err: %v", err)
	}
	if _, hasErr := rep2.Errors["swiss_qr_v1"]; !hasErr {
		t.Fatalf("expected swiss_qr_v1 error reported on broken handler.py, got %+v", rep2)
	}
	if entry.Active().WorkerPID != pid2 || !entry.Descriptor().Healthy {
		t.Fatalf("expected existing healthy worker pid=%d kept running on failed reload", pid2)
	}
}
