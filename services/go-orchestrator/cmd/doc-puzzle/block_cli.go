package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/BurntSushi/toml"
	"github.com/google/uuid"

	"doc-puzzle/internal/config"
	"doc-puzzle/internal/pipeline"
	"doc-puzzle/internal/registry"
	"doc-puzzle/internal/staging"
	"doc-puzzle/internal/supervisor"
)

var validBlockSlug = regexp.MustCompile(`^[a-z][a-z0-9_]{1,40}$`)

func runBlockCLI(args []string) error {
	if len(args) == 0 {
		return errors.New("uso: doc-puzzle block <new|list|test> [opzioni]")
	}
	sub := args[0]
	rest := args[1:]
	switch sub {
	case "new":
		return runBlockNew(rest)
	case "list":
		return runBlockList(rest)
	case "test":
		return runBlockTest(rest)
	default:
		return fmt.Errorf("sottocomando sconosciuto '%s' (atteso: new | list | test)", sub)
	}
}

func isReservedSlug(name string) bool {
	switch strings.ToLower(strings.TrimSpace(name)) {
	case "auto", "all", "default", "_template", "sdk", "gen":
		return true
	default:
		return false
	}
}

func runBlockNew(args []string) error {
	fs := flag.NewFlagSet("block new", flag.ContinueOnError)
	blocksDir := fs.String("blocks-dir", config.ResolveDefaultBlocksDir(), "Directory blocks/")
	if err := fs.Parse(reorderFlagsFirst(args, map[string]bool{"blocks-dir": true})); err != nil {
		return err
	}
	if fs.NArg() < 1 {
		return errors.New("uso: doc-puzzle block new <slug> [--blocks-dir ./blocks]")
	}
	slug := strings.TrimSpace(fs.Arg(0))
	if !validBlockSlug.MatchString(slug) || isReservedSlug(slug) {
		return fmt.Errorf("nome blocco '%s' non valido o riservato (pattern ^[a-z][a-z0-9_]{1,40}$, esclusi auto/all/default)", slug)
	}

	targetDir := filepath.Join(*blocksDir, slug)
	if _, err := os.Stat(targetDir); err == nil {
		return fmt.Errorf("directory blocco già esistente: %s", targetDir)
	}
	if err := os.MkdirAll(targetDir, 0o755); err != nil {
		return err
	}

	blockID := slug + "_v1"
	classPrefix := toPascalCase(slug)

	manifest := fmt.Sprintf(`name = %q
entrypoint = "handler.py"
max_concurrency = 1
replicas = 1
startup = "eager"
version = "0.1.0"
description = "Blocco di estrazione %s"
needs_text = true
mimes = ["application/pdf", "image/png", "image/jpeg"]
`, blockID, slug)

	handlerPy := fmt.Sprintf(`from __future__ import annotations

from pydantic import BaseModel

from blocks.sdk.base import BaseExtractionBlock, BlockContext, BlockOutput
from blocks.sdk.server import parse_block_args, serve_block


class %sSchema(BaseModel):
    summary: str
    char_count: int


class %sBlock(BaseExtractionBlock[%sSchema]):
    @property
    def name(self) -> str:
        return %q

    @property
    def version(self) -> str:
        return "0.1.0"

    @property
    def description(self) -> str:
        return "Blocco di estrazione %s"

    @property
    def supported_mimes(self) -> list[str]:
        return ["application/pdf", "image/png", "image/jpeg"]

    @property
    def output_model(self) -> type[%sSchema]:
        return %sSchema

    def process(self, ctx: BlockContext) -> BlockOutput[%sSchema]:
        text = ctx.pre_extracted_text.strip()
        return BlockOutput(
            data=%sSchema(summary=text[:120], char_count=len(text)),
            confidence=1.0,
        )


if __name__ == "__main__":
    args = parse_block_args()
    serve_block(%sBlock(), port=args.port, uds_path=args.uds)
`, classPrefix, classPrefix, classPrefix, blockID, slug, classPrefix, classPrefix, classPrefix, classPrefix, classPrefix)

	testPy := fmt.Sprintf(`from __future__ import annotations

from pathlib import Path

from blocks.%s.handler import %sBlock
from blocks.sdk.base import BlockContext


def test_%s_basic(tmp_path: Path) -> None:
    sample = tmp_path / "doc.pdf"
    sample.write_bytes(b"%%PDF-1.4")
    ctx = BlockContext(
        job_id="test-1",
        file_uri=sample.as_uri(),
        file_path=sample,
        mime="application/pdf",
        pre_extracted_text="Hello Doc-Puzzle",
        hints={},
        is_active=lambda: True,
    )
    out = %sBlock().process(ctx)
    assert out.data.char_count == 16
    assert out.confidence == 1.0
`, slug, classPrefix, slug, classPrefix)

	files := map[string]string{
		"block.toml":      manifest,
		"__init__.py":     "",
		"handler.py":      handlerPy,
		"test_handler.py": testPy,
	}
	for fname, content := range files {
		if err := os.WriteFile(filepath.Join(targetDir, fname), []byte(content), 0o644); err != nil {
			return err
		}
	}
	fmt.Printf("Creato blocco %q in %s (id=%s)\n", slug, targetDir, blockID)
	return nil
}

func runBlockList(args []string) error {
	fs := flag.NewFlagSet("block list", flag.ContinueOnError)
	blocksDir := fs.String("blocks-dir", config.ResolveDefaultBlocksDir(), "Directory blocks/")
	if err := fs.Parse(args); err != nil {
		return err
	}

	matches, err := filepath.Glob(filepath.Join(*blocksDir, "*", "block.toml"))
	if err != nil {
		return err
	}
	sort.Strings(matches)

	tw := tabwriter.NewWriter(os.Stdout, 0, 2, 2, ' ', 0)
	_, _ = fmt.Fprintln(tw, "NAME\tSTARTUP\tCONC\tMIMES\tDIR")
	for _, p := range matches {
		dirName := filepath.Base(filepath.Dir(p))
		if strings.HasPrefix(dirName, "_") {
			continue
		}
		var m supervisor.BlockManifest
		if _, decErr := toml.DecodeFile(p, &m); decErr != nil {
			_, _ = fmt.Fprintf(tw, "%s\tINVALID\t0\t%v\t%s\n", dirName, decErr, dirName)
			continue
		}
		startup := strings.TrimSpace(m.Startup)
		if startup == "" {
			startup = "eager"
		}
		conc := m.MaxConcurrency
		if conc <= 0 {
			conc = 1
		}
		_, _ = fmt.Fprintf(tw, "%s\t%s\t%d\t%s\t%s\n", m.Name, startup, conc, strings.Join(m.Mimes, ","), dirName)
	}
	return tw.Flush()
}

func runBlockTest(args []string) error {
	fs := flag.NewFlagSet("block test", flag.ContinueOnError)
	blocksDir := fs.String("blocks-dir", config.ResolveDefaultBlocksDir(), "Directory blocks/")
	rustBin := fs.String("rust-ingest-bin", config.ResolveDefaultRustIngestBin(), "Path to rust-ingest binary")
	if err := fs.Parse(reorderFlagsFirst(args, map[string]bool{"blocks-dir": true, "rust-ingest-bin": true})); err != nil {
		return err
	}
	if fs.NArg() < 2 {
		return errors.New("uso: doc-puzzle block test <block_name> <file_path> [--blocks-dir ./blocks] [--rust-ingest-bin ...]")
	}
	blockName := strings.TrimSpace(fs.Arg(0))
	filePath := strings.TrimSpace(fs.Arg(1))
	if isReservedSlug(blockName) {
		return fmt.Errorf("'%s' è un nome riservato, specifica il nome concreto del blocco", blockName)
	}

	absBlocks, err := filepath.Abs(*blocksDir)
	if err != nil {
		return err
	}
	absRust := *rustBin
	if _, statErr := os.Stat(absRust); statErr == nil {
		if a, absErr := filepath.Abs(absRust); absErr == nil {
			absRust = a
		}
	}

	srcFile, err := os.Open(filePath)
	if err != nil {
		return fmt.Errorf("apertura file %s fallita: %w", filePath, err)
	}
	defer func() { _ = srcFile.Close() }()

	tmpRoot, err := os.MkdirTemp("", "dp-block-test-")
	if err != nil {
		return err
	}
	defer func() { _ = os.RemoveAll(tmpRoot) }()

	stg, err := staging.Init(tmpRoot)
	if err != nil {
		return err
	}

	cfg := config.Default()
	cfg.Mode = config.ModeSidecar
	cfg.BlocksDir = absBlocks
	cfg.RustIngestBin = absRust
	cfg.IPCTransport = "tcp" // Portable loopback TCP across Linux, macOS, and Windows
	cfg.OnlyBlocks = []string{blockName}
	cfg.HealthCheckInterval = 0
	cfg.IdleCheckInterval = 0
	cfg.InternalToken = uuid.NewString()

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	reg := registry.New()
	sup, err := supervisor.NewManager(cfg, reg, logger)
	if err != nil {
		return err
	}
	defer sup.Shutdown()

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	if err := sup.StartAll(ctx, stg.Dir()); err != nil {
		return err
	}
	if _, ok := reg.Get(blockName); !ok {
		return fmt.Errorf("blocco '%s' non trovato in %s", blockName, absBlocks)
	}

	jobID := uuid.NewString()
	tmpStg, stgPath, err := stg.CreateJobTemp(jobID)
	if err != nil {
		return err
	}
	defer func() { _ = staging.SafeRemove(stgPath) }()

	n, shaHex, copyErr := staging.CopyAndHash(tmpStg, srcFile, cfg.MaxUploadBytes+1)
	_ = tmpStg.Close()
	if copyErr != nil || n == 0 || n > cfg.MaxUploadBytes {
		return fmt.Errorf("copia file in staging fallita (bytes=%d, err=%v)", n, copyErr)
	}
	if err := stg.SealReadOnly(stgPath); err != nil {
		return err
	}

	runner := pipeline.NewRunner(cfg, reg, sup, stg.Dir(), logger)
	res, execErr := runner.Execute(ctx, pipeline.JobInput{
		JobID:      jobID,
		FileURI:    staging.FileURI(stgPath),
		FileSHA256: shaHex,
		BlockName:  blockName,
		NoCache:    true,
	})
	if execErr != nil {
		return execErr
	}

	var pretty bytes.Buffer
	if jsonErr := json.Indent(&pretty, []byte(res.JSONOutput), "", "  "); jsonErr != nil {
		pretty.WriteString(res.JSONOutput)
	}
	out := map[string]any{
		"block_name": blockName,
		"mime":       res.MIME,
		"sha256":     res.SHA256,
		"confidence": res.Confidence,
		"timings":    res.Timings,
		"payload":    json.RawMessage(pretty.Bytes()),
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(out)
}

func toPascalCase(slug string) string {
	parts := strings.Split(slug, "_")
	var b strings.Builder
	for _, p := range parts {
		if p == "" {
			continue
		}
		b.WriteString(strings.ToUpper(p[:1]))
		if len(p) > 1 {
			b.WriteString(p[1:])
		}
	}
	return b.String()
}

func reorderFlagsFirst(args []string, valueFlags map[string]bool) []string {
	var flags, pos []string
	for i := 0; i < len(args); i++ {
		a := args[i]
		if a == "--" {
			pos = append(pos, args[i:]...)
			break
		}
		if strings.HasPrefix(a, "-") && len(a) > 1 {
			flags = append(flags, a)
			name := strings.TrimLeft(a, "-")
			if eq := strings.IndexByte(name, '='); eq >= 0 {
				continue
			}
			if valueFlags[name] && i+1 < len(args) {
				i++
				flags = append(flags, args[i])
			}
			continue
		}
		pos = append(pos, a)
	}
	return append(flags, pos...)
}

