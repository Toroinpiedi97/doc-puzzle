package config

import (
	"crypto/rand"
	"encoding/hex"
	"flag"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/BurntSushi/toml"
)

type Mode string

const (
	ModeSidecar Mode = "sidecar"
	ModeDaemon  Mode = "daemon"
)

type Config struct {
	Mode                  Mode          `toml:"mode"`
	ListenAddr            string        `toml:"listen_addr"`
	RuntimeFile           string        `toml:"runtime_file"`
	AuthTokens            []string      `toml:"auth_tokens"`
	AdminTokens           []string      `toml:"admin_tokens"`
	AllowedHosts          []string      `toml:"allowed_hosts"`
	AllowedOrigins        []string      `toml:"allowed_origins"`
	BlocksDir             string        `toml:"blocks_dir"`
	StagingDir            string        `toml:"staging_dir"`
	RustIngestBin         string        `toml:"rust_ingest_bin"`
	ExternalIngestAddr    string        `toml:"external_ingest_addr"`
	PythonStandalone      string        `toml:"python_standalone"`
	MaxUploadBytes        int64         `toml:"max_upload_bytes"`
	MaxPages              uint32        `toml:"max_pages"`
	MaxPixels             uint64        `toml:"max_pixels"`
	MaxTextBytes          uint32        `toml:"max_text_bytes"`
	MaxConcurrency        int           `toml:"max_concurrency"`
	MaxQueueDepth         int           `toml:"max_queue_depth"`
	JobTimeout            time.Duration `toml:"job_timeout"`
	IngestTimeout         time.Duration `toml:"ingest_timeout"`
	BlockTimeout          time.Duration `toml:"block_timeout"`
	EventTTL              time.Duration `toml:"event_ttl"`
	QuarantineTTL         time.Duration `toml:"quarantine_ttl"`
	BlockReplicasOverride string        `toml:"block_replicas"`
	CacheMaxEntries       int           `toml:"cache_max_entries"`
	CacheMaxBytes         int           `toml:"cache_max_bytes"`
	CacheTTL              time.Duration `toml:"cache_ttl"`
	IPCTransport          string        `toml:"ipc_transport"` // "auto" | "uds" | "tcp"
	AllowLocalRoots       []string      `toml:"allow_local_roots"`
	MaxBatchSize          int           `toml:"max_batch_size"`
	MaxBatchBytes         int64         `toml:"max_batch_bytes"`
	IdleCheckInterval     time.Duration `toml:"idle_check_interval"`
	HealthCheckInterval   time.Duration `toml:"health_check_interval"`
	WorkerMaxJobs         int64         `toml:"worker_max_jobs"`
	WorkerMaxRSSMB        int64         `toml:"worker_max_rss_mb"`
	RateLimitRPS          float64       `toml:"rate_limit_rps"`
	RateLimitBurst        int           `toml:"rate_limit_burst"`
	MaxInFlightPerOwner   int           `toml:"max_inflight_per_owner"`
	DevUI                 bool          `toml:"dev_ui"`
	WatchStdin            bool          `toml:"watch_stdin"`
	OnlyBlocks            []string      `toml:"-"`
	InternalToken         string        `toml:"-"`
}

func Default() Config {
	return Config{
		Mode:       ModeSidecar,
		ListenAddr: "",
		AllowedHosts: []string{
			"127.0.0.1",
			"localhost",
			"::1",
		},
		AllowedOrigins: []string{
			"tauri://localhost",
			"http://tauri.localhost",
			"https://tauri.localhost",
			"http://localhost:3000",
			"http://localhost:5173",
		},
		MaxUploadBytes:      25 * 1024 * 1024,
		MaxPages:            100,
		MaxPixels:           50_000_000,
		MaxTextBytes:        512 * 1024,
		MaxConcurrency:      4,
		MaxQueueDepth:       32,
		JobTimeout:          2 * time.Minute,
		IngestTimeout:       10 * time.Second,
		BlockTimeout:        45 * time.Second,
		EventTTL:            30 * time.Minute,
		QuarantineTTL:       15 * time.Minute,
		CacheMaxEntries:     256,
		CacheMaxBytes:       32 * 1024 * 1024,
		CacheTTL:            5 * time.Minute,
		IPCTransport:        "auto",
		MaxBatchSize:        20,
		MaxBatchBytes:       100 * 1024 * 1024,
		IdleCheckInterval:   15 * time.Second,
		HealthCheckInterval: 30 * time.Second,
		WorkerMaxJobs:       1000,
		WorkerMaxRSSMB:      512,
		RateLimitRPS:        0,
		RateLimitBurst:      20,
		MaxInFlightPerOwner: -1, // resolved per mode in Load(): 0 in sidecar, MaxQueueDepth/2 in daemon
	}
}

func Load(args []string) (Config, error) {
	cfg := Default()

	fs := flag.NewFlagSet("doc-puzzle", flag.ContinueOnError)
	var configFile string
	var modeStr string
	var listenAddr string
	var runtimeFile string
	var blocksDir string
	var stagingDir string
	var rustIngestBin string
	var externalIngest string
	var ipcTransport string
	var allowLocalRoots string
	var adminTokensCSV string
	var rateLimitRPS float64
	var maxInFlightOwner int
	var devUI bool
	var watchStdin bool

	fs.StringVar(&configFile, "config", "", "Path to optional TOML config file")
	fs.StringVar(&modeStr, "mode", "", "Engine mode: sidecar | daemon")
	fs.StringVar(&listenAddr, "listen", "", "HTTP listen address (e.g. 127.0.0.1:8080)")
	fs.StringVar(&runtimeFile, "runtime-file", "", "Path to write sidecar runtime.json")
	fs.StringVar(&blocksDir, "blocks-dir", "", "Path to blocks directory")
	fs.StringVar(&stagingDir, "staging-dir", "", "Base path for staging directory")
	fs.StringVar(&rustIngestBin, "rust-ingest-bin", "", "Path to rust-ingest binary")
	fs.StringVar(&externalIngest, "ingest-addr", "", "External rust-ingest gRPC address")
	fs.StringVar(&ipcTransport, "ipc-transport", "", "Internal gRPC transport: auto | uds | tcp")
	fs.StringVar(&allowLocalRoots, "allow-local-roots", "", "Comma-separated whitelisted dirs for sidecar /v1/extract/local")
	fs.StringVar(&adminTokensCSV, "admin-tokens", "", "Comma-separated Bearer tokens authorized for /v1/admin/* endpoints")
	fs.Float64Var(&rateLimitRPS, "rate-limit-rps", -1, "Per-token request/file rate limit per second (0 disables)")
	fs.IntVar(&maxInFlightOwner, "max-inflight-per-owner", -1, "Max concurrent jobs per owner token (0 disables)")
	fs.BoolVar(&devUI, "dev-ui", false, "Enable opt-in Dev Playground UI at GET /dev (loopback only)")
	fs.BoolVar(&watchStdin, "watch-stdin", false, "Exit cleanly when stdin reaches EOF (recommended for Tauri sidecar)")

	if err := fs.Parse(args); err != nil {
		return cfg, err
	}
	if watchStdin {
		cfg.WatchStdin = true
	}

	if configFile != "" {
		if _, err := toml.DecodeFile(configFile, &cfg); err != nil {
			return cfg, fmt.Errorf("lettura config %s: %w", configFile, err)
		}
	}

	if v := os.Getenv("DOC_PUZZLE_MODE"); v != "" {
		cfg.Mode = Mode(strings.ToLower(strings.TrimSpace(v)))
	}
	if modeStr != "" {
		cfg.Mode = Mode(strings.ToLower(strings.TrimSpace(modeStr)))
	}
	if cfg.Mode != ModeSidecar && cfg.Mode != ModeDaemon {
		return cfg, fmt.Errorf("mode non valido: %q (atteso sidecar|daemon)", cfg.Mode)
	}

	if v := os.Getenv("DOC_PUZZLE_LISTEN_ADDR"); v != "" {
		cfg.ListenAddr = v
	}
	if listenAddr != "" {
		cfg.ListenAddr = listenAddr
	}
	if cfg.ListenAddr == "" {
		if cfg.Mode == ModeSidecar {
			cfg.ListenAddr = "127.0.0.1:0"
		} else {
			cfg.ListenAddr = "127.0.0.1:8080"
		}
	}

	if v := os.Getenv("DOC_PUZZLE_RUNTIME_FILE"); v != "" {
		cfg.RuntimeFile = v
	}
	if runtimeFile != "" {
		cfg.RuntimeFile = runtimeFile
	}

	if v := os.Getenv("DOC_PUZZLE_TOKEN"); v != "" {
		cfg.AuthTokens = splitCSV(v)
	}
	if v := os.Getenv("DOC_PUZZLE_TOKENS"); v != "" {
		cfg.AuthTokens = splitCSV(v)
	}
	if v := os.Getenv("DOC_PUZZLE_ALLOWED_HOSTS"); v != "" {
		cfg.AllowedHosts = splitCSV(v)
	}
	if v := os.Getenv("DOC_PUZZLE_ALLOWED_ORIGINS"); v != "" {
		cfg.AllowedOrigins = splitCSV(v)
	}

	if v := os.Getenv("DOC_PUZZLE_BLOCKS_DIR"); v != "" {
		cfg.BlocksDir = v
	}
	if blocksDir != "" {
		cfg.BlocksDir = blocksDir
	}
	if cfg.BlocksDir == "" {
		cfg.BlocksDir = resolveDefaultBlocksDir()
	}
	if abs, err := filepath.Abs(cfg.BlocksDir); err == nil {
		cfg.BlocksDir = abs
	}

	if v := os.Getenv("DOC_PUZZLE_STAGING_DIR"); v != "" {
		cfg.StagingDir = v
	}
	if stagingDir != "" {
		cfg.StagingDir = stagingDir
	}

	if v := os.Getenv("DOC_PUZZLE_RUST_INGEST_BIN"); v != "" {
		cfg.RustIngestBin = v
	}
	if rustIngestBin != "" {
		cfg.RustIngestBin = rustIngestBin
	}
	if v := os.Getenv("DOC_PUZZLE_INGEST_ADDR"); v != "" {
		cfg.ExternalIngestAddr = v
	}
	if externalIngest != "" {
		cfg.ExternalIngestAddr = externalIngest
	}
	if cfg.RustIngestBin == "" && cfg.ExternalIngestAddr == "" {
		cfg.RustIngestBin = resolveDefaultRustIngestBin()
	}

	if v := os.Getenv("DOC_PUZZLE_PYTHON_STANDALONE"); v != "" {
		cfg.PythonStandalone = v
	}
	if v := os.Getenv("DOC_PUZZLE_BLOCK_REPLICAS"); v != "" {
		cfg.BlockReplicasOverride = strings.TrimSpace(v)
	}
	if v := os.Getenv("DOC_PUZZLE_CACHE_MAX_ENTRIES"); v != "" {
		if n, err := strconv.Atoi(strings.TrimSpace(v)); err == nil && n >= 0 {
			cfg.CacheMaxEntries = n
		}
	}
	if v := os.Getenv("DOC_PUZZLE_CACHE_TTL"); v != "" {
		if d, err := time.ParseDuration(strings.TrimSpace(v)); err == nil && d >= 0 {
			cfg.CacheTTL = d
		}
	}
	if v := os.Getenv("DOC_PUZZLE_IPC_TRANSPORT"); v != "" {
		cfg.IPCTransport = strings.ToLower(strings.TrimSpace(v))
	}
	if ipcTransport != "" {
		cfg.IPCTransport = strings.ToLower(strings.TrimSpace(ipcTransport))
	}
	if cfg.IPCTransport == "" {
		cfg.IPCTransport = "auto"
	}
	if v := os.Getenv("DOC_PUZZLE_ALLOW_LOCAL_ROOTS"); v != "" {
		cfg.AllowLocalRoots = splitCSV(v)
	}
	if allowLocalRoots != "" {
		cfg.AllowLocalRoots = splitCSV(allowLocalRoots)
	}

	if v := os.Getenv("DOC_PUZZLE_MAX_UPLOAD_BYTES"); v != "" {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil && n > 0 {
			cfg.MaxUploadBytes = n
		}
	}
	if v := os.Getenv("DOC_PUZZLE_MAX_CONCURRENCY"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			cfg.MaxConcurrency = n
		}
	}
	if v := os.Getenv("DOC_PUZZLE_MAX_QUEUE_DEPTH"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			cfg.MaxQueueDepth = n
		}
	}
	if v := os.Getenv("DOC_PUZZLE_MAX_BATCH_FILES"); v != "" {
		if n, err := strconv.Atoi(strings.TrimSpace(v)); err == nil && n > 0 {
			cfg.MaxBatchSize = n
		}
	}
	if v := os.Getenv("DOC_PUZZLE_MAX_BATCH_BYTES"); v != "" {
		if n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64); err == nil && n > 0 {
			cfg.MaxBatchBytes = n
		}
	}
	if v := os.Getenv("DOC_PUZZLE_HEALTH_INTERVAL"); v != "" {
		if d, err := time.ParseDuration(strings.TrimSpace(v)); err == nil && d >= 0 {
			cfg.HealthCheckInterval = d
		}
	}
	if v := os.Getenv("DOC_PUZZLE_WORKER_MAX_JOBS"); v != "" {
		if n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64); err == nil && n >= 0 {
			cfg.WorkerMaxJobs = n
		}
	}
	if v := os.Getenv("DOC_PUZZLE_WORKER_MAX_RSS_MB"); v != "" {
		if n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64); err == nil && n >= 0 {
			cfg.WorkerMaxRSSMB = n
		}
	}
	if v := os.Getenv("DOC_PUZZLE_ADMIN_TOKENS"); v != "" {
		cfg.AdminTokens = splitCSV(v)
	}
	if adminTokensCSV != "" {
		cfg.AdminTokens = splitCSV(adminTokensCSV)
	}
	if v := os.Getenv("DOC_PUZZLE_RATE_LIMIT_RPS"); v != "" {
		if f, err := strconv.ParseFloat(strings.TrimSpace(v), 64); err == nil && f >= 0 {
			cfg.RateLimitRPS = f
		}
	}
	if rateLimitRPS >= 0 {
		cfg.RateLimitRPS = rateLimitRPS
	}
	if v := os.Getenv("DOC_PUZZLE_RATE_LIMIT_BURST"); v != "" {
		if n, err := strconv.Atoi(strings.TrimSpace(v)); err == nil && n > 0 {
			cfg.RateLimitBurst = n
		}
	}
	if v := os.Getenv("DOC_PUZZLE_MAX_INFLIGHT_PER_OWNER"); v != "" {
		if n, err := strconv.Atoi(strings.TrimSpace(v)); err == nil && n >= 0 {
			cfg.MaxInFlightPerOwner = n
		}
	}
	if maxInFlightOwner >= 0 {
		cfg.MaxInFlightPerOwner = maxInFlightOwner
	}

	if len(cfg.AuthTokens) == 0 {
		if cfg.Mode == ModeSidecar {
			tok, err := randomHex(32)
			if err != nil {
				return cfg, err
			}
			cfg.AuthTokens = []string{tok}
		} else {
			return cfg, fmt.Errorf("DOC_PUZZLE_TOKEN obbligatorio in modalità daemon")
		}
	}
	if cfg.Mode == ModeSidecar && len(cfg.AdminTokens) == 0 {
		cfg.AdminTokens = append([]string(nil), cfg.AuthTokens...)
	}
	if cfg.MaxInFlightPerOwner < 0 {
		if cfg.Mode == ModeSidecar {
			cfg.MaxInFlightPerOwner = 0
		} else {
			cfg.MaxInFlightPerOwner = max(2, cfg.MaxQueueDepth/2)
		}
	}

	if v := strings.ToLower(strings.TrimSpace(os.Getenv("DOC_PUZZLE_DEV_UI"))); v == "1" || v == "true" || v == "yes" {
		cfg.DevUI = true
	}
	if devUI {
		cfg.DevUI = true
	}
	if cfg.DevUI && cfg.Mode == ModeDaemon && !isLoopbackListenAddr(cfg.ListenAddr) {
		return cfg, fmt.Errorf("--dev-ui non è consentito in modalità daemon su indirizzo non-loopback (%q)", cfg.ListenAddr)
	}

	internalTok, err := randomHex(32)
	if err != nil {
		return cfg, err
	}
	cfg.InternalToken = internalTok

	return cfg, nil
}

func isLoopbackListenAddr(addr string) bool {
	host, _, err := net.SplitHostPort(strings.TrimSpace(addr))
	if err != nil {
		host = strings.TrimSpace(addr)
	}
	host = strings.ToLower(strings.Trim(host, "[]"))
	return host == "127.0.0.1" || host == "localhost" || host == "::1"
}

func randomHex(nBytes int) (string, error) {
	b := make([]byte, nBytes)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

func splitCSV(raw string) []string {
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if t := strings.TrimSpace(p); t != "" {
			out = append(out, t)
		}
	}
	return out
}

func resolveDefaultBlocksDir() string {
	return ResolveDefaultBlocksDir()
}

func ResolveDefaultBlocksDir() string {
	exe, _ := os.Executable()
	exeDir := filepath.Dir(exe)
	candidates := []string{
		filepath.Join(exeDir, "blocks"),
		filepath.Join(exeDir, "resources", "doc-puzzle", "blocks"),
		filepath.Join(exeDir, "..", "Resources", "doc-puzzle", "blocks"),
		filepath.Join(exeDir, "..", "resources", "doc-puzzle", "blocks"),
		"blocks",
		filepath.Join("..", "..", "blocks"),
	}
	for _, c := range candidates {
		if info, err := os.Stat(c); err == nil && info.IsDir() {
			return c
		}
	}
	return "blocks"
}

func resolveDefaultRustIngestBin() string {
	return ResolveDefaultRustIngestBin()
}

func ResolveDefaultRustIngestBin() string {
	exe, _ := os.Executable()
	exeDir := filepath.Dir(exe)
	binName := "rust-ingest"
	if os.PathSeparator == '\\' {
		binName = "rust-ingest.exe"
	}
	candidates := []string{
		filepath.Join(exeDir, binName),
		filepath.Join("services", "rust-ingest", "target", "release", binName),
		filepath.Join("..", "rust-ingest", "target", "release", binName),
		filepath.Join("..", "..", "services", "rust-ingest", "target", "release", binName),
	}
	for _, c := range candidates {
		if info, err := os.Stat(c); err == nil && !info.IsDir() {
			return c
		}
	}
	return binName
}
