package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"doc-puzzle/internal/config"
)

func TestBlockCLIScaffoldReservedNameAndList(t *testing.T) {
	blocksDir := t.TempDir()

	// 1. Reserved slug 'auto' must be rejected
	if err := runBlockNew([]string{"--blocks-dir", blocksDir, "auto"}); err == nil {
		t.Fatal("expected reserved block slug 'auto' to be rejected")
	}

	// 2. Valid slug scaffolds block.toml, handler.py, __init__.py, test_handler.py
	if err := runBlockNew([]string{"--blocks-dir", blocksDir, "invoice_sample"}); err != nil {
		t.Fatalf("runBlockNew failed: %v", err)
	}
	for _, fname := range []string{"block.toml", "__init__.py", "handler.py", "test_handler.py"} {
		p := filepath.Join(blocksDir, "invoice_sample", fname)
		if _, err := os.Stat(p); err != nil {
			t.Fatalf("expected scaffolded file %s: %v", fname, err)
		}
	}

	// 3. Duplicate scaffold must fail
	if err := runBlockNew([]string{"--blocks-dir", blocksDir, "invoice_sample"}); err == nil {
		t.Fatal("expected error when scaffolding duplicate block")
	}

	// 4. block list runs cleanly without error
	if err := runBlockList([]string{"--blocks-dir", blocksDir}); err != nil {
		t.Fatalf("runBlockList failed: %v", err)
	}
}

func TestDevUILoopbackDaemonGuard(t *testing.T) {
	t.Setenv("DOC_PUZZLE_TOKEN", "test-daemon-tok")
	_, err := config.Load([]string{"--mode", "daemon", "--listen", "0.0.0.0:8080", "--dev-ui"})
	if err == nil || !strings.Contains(err.Error(), "loopback") {
		t.Fatalf("expected loopback guard error for --dev-ui on 0.0.0.0, got %v", err)
	}

	cfg, err := config.Load([]string{"--mode", "daemon", "--listen", "127.0.0.1:8080", "--dev-ui"})
	if err != nil || !cfg.DevUI {
		t.Fatalf("expected loopback daemon with --dev-ui to succeed, got err=%v devUI=%v", err, cfg.DevUI)
	}
}
