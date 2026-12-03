package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"doc-puzzle/internal/auth"
	"doc-puzzle/internal/config"
	"doc-puzzle/internal/gateway"
	"doc-puzzle/internal/metrics"
	"doc-puzzle/internal/pipeline"
	"doc-puzzle/internal/registry"
	"doc-puzzle/internal/staging"
	"doc-puzzle/internal/supervisor"
)

type runtimeDescriptor struct {
	URL   string `json:"url"`
	Token string `json:"token"`
	PID   int    `json:"pid"`
	Mode  string `json:"mode"`
}

func main() {
	if len(os.Args) >= 2 && os.Args[1] == "block" {
		if err := runBlockCLI(os.Args[2:]); err != nil {
			fmt.Fprintf(os.Stderr, "errore: %v\n", err)
			os.Exit(1)
		}
		return
	}
	if err := run(); err != nil {
		slog.Error("doc-puzzle terminato con errore", "err", err)
		os.Exit(1)
	}
}

func run() error {
	logger := slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	cfg, err := config.Load(os.Args[1:])
	if err != nil {
		return fmt.Errorf("configurazione: %w", err)
	}

	stg, err := staging.Init(cfg.StagingDir)
	if err != nil {
		return fmt.Errorf("staging: %w", err)
	}

	mc := metrics.NewCollector()
	reg := registry.New()
	sup, err := supervisor.NewManagerWithMetrics(cfg, reg, mc, logger)
	if err != nil {
		return fmt.Errorf("supervisor: %w", err)
	}
	defer sup.Shutdown()

	if err := sup.StartAll(ctx, stg.Dir()); err != nil {
		return fmt.Errorf("bootstrap servizi: %w", err)
	}

	limiter := auth.NewOwnerLimiter(cfg.RateLimitRPS, cfg.RateLimitBurst, cfg.MaxInFlightPerOwner)
	guard := auth.NewGuardWithSecurity(cfg.AuthTokens, cfg.AdminTokens, cfg.AllowedHosts, cfg.AllowedOrigins, limiter)
	runner := pipeline.NewRunnerWithMetrics(cfg, reg, sup, stg.Dir(), mc, logger)
	gw := gateway.NewServerWithReloader(cfg, reg, runner, stg, guard, sup, logger)
	defer gw.Close()

	ln, err := net.Listen("tcp", cfg.ListenAddr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", cfg.ListenAddr, err)
	}
	actualURL := "http://" + ln.Addr().String()

	httpSrv := &http.Server{
		Handler:           gw.Routes(),
		ReadHeaderTimeout: 10 * time.Second,
	}

	if cfg.Mode == config.ModeSidecar {
		if cfg.RuntimeFile != "" {
			if err := writeRuntimeFile(cfg.RuntimeFile, runtimeDescriptor{
				URL:   actualURL,
				Token: cfg.AuthTokens[0],
				PID:   os.Getpid(),
				Mode:  string(cfg.Mode),
			}); err != nil {
				return fmt.Errorf("scrittura runtime file: %w", err)
			}
			defer func() {
				_ = os.Remove(cfg.RuntimeFile)
			}()
		}

		// Emit single-line JSON ready banner on stdout for desktop sidecar auto-discovery
		readyJSON, _ := json.Marshal(map[string]any{
			"puzzle_ready": true,
			"url":          actualURL,
			"token":        cfg.AuthTokens[0],
			"pid":          os.Getpid(),
			"mode":         cfg.Mode,
		})
		fmt.Println(string(readyJSON))
	}

	errCh := make(chan error, 1)
	go func() {
		logger.Info("Doc-Puzzle Gateway attivo", "mode", cfg.Mode, "url", actualURL)
		if serveErr := httpSrv.Serve(ln); serveErr != nil && serveErr != http.ErrServerClosed {
			errCh <- serveErr
		}
		close(errCh)
	}()

	if cfg.WatchStdin {
		go func() {
			buf := make([]byte, 64)
			for {
				_, readErr := os.Stdin.Read(buf)
				if readErr != nil {
					logger.Info("Stdin EOF rilevato su doc-puzzle, avvio shutdown...")
					stop()
					return
				}
			}
		}()
	}

	select {
	case <-ctx.Done():
		logger.Info("Shutdown Doc-Puzzle in corso...")
	case serveErr := <-errCh:
		if serveErr != nil {
			return serveErr
		}
	}

	shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = httpSrv.Shutdown(shutCtx)
	return nil
}

func writeRuntimeFile(target string, desc runtimeDescriptor) error {
	dir := filepath.Dir(target)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	data, err := json.MarshalIndent(desc, "", "  ")
	if err != nil {
		return err
	}
	tmp := target + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, target)
}
