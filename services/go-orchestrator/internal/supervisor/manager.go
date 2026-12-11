package supervisor

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/BurntSushi/toml"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/singleflight"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"

	pb "doc-puzzle/gen/puzzle/v1"
	"doc-puzzle/internal/config"
	"doc-puzzle/internal/metrics"
	"doc-puzzle/internal/registry"
)

type BlockManifest struct {
	Name           string   `toml:"name"`
	Entrypoint     string   `toml:"entrypoint"`
	PythonBin      string   `toml:"python_bin"`
	MaxConcurrency int      `toml:"max_concurrency"`
	Replicas       any      `toml:"replicas"`
	Mimes          []string `toml:"mimes"`
	Startup        string   `toml:"startup"`     // "eager" (default) | "lazy"
	IdleTTL        string   `toml:"idle_ttl"`    // e.g. "5m" (optional, for lazy blocks)
	Version        string   `toml:"version"`     // optional static metadata for lazy blocks
	Description    string   `toml:"description"` // optional static metadata for lazy blocks
	SchemaFile     string   `toml:"schema_file"` // optional static JSON schema for lazy blocks
	NeedsText      *bool    `toml:"needs_text"`  // optional static flag for lazy blocks
}

type blockSpec struct {
	dirName     string
	manifest    BlockManifest
	replicas    int
	lazy        bool
	idleTTL     time.Duration
	fingerprint string
}

type ReloadReport struct {
	Added   []string          `json:"added"`
	Updated []string          `json:"updated"`
	Removed []string          `json:"removed"`
	Errors  map[string]string `json:"errors,omitempty"`
}

type readyHandshake struct {
	PuzzleReady bool   `json:"puzzle_ready"`
	Service     string `json:"service"`
	Block       string `json:"block"`
	Transport   string `json:"transport"`
	Endpoint    string `json:"endpoint"`
	Port        int    `json:"port"`
	PID         int    `json:"pid"`
}

type managedProcess struct {
	key       string
	name      string
	replicaID int
	dirName   string
	manifest  BlockManifest
	cmd       *exec.Cmd
	stdinPipe io.WriteCloser
	conn      *grpc.ClientConn
	udsPath   string
	workerPID int
	epoch     uint64
	startedAt time.Time
	stopCh    chan struct{}
	stopOnce  sync.Once
	waitDone  chan struct{}
	waitErr   error
}

type backoffState struct {
	failures int
}

type Manager struct {
	cfg               config.Config
	reg               *registry.Registry
	metrics           *metrics.Collector
	logger            *slog.Logger
	jobObj            *jobHandle
	mu                sync.Mutex
	reloadMu          sync.Mutex
	ingest            *managedProcess
	blocks            map[string]*managedProcess
	specs             map[string]blockSpec
	restartMus        map[string]*sync.Mutex
	backoffs          map[string]*backoffState
	healthConsecFails map[string]int
	wakeSF            singleflight.Group
	stagingDir        string
	ipcDir            string
	sockSeq           atomic.Uint64
	shutting          bool
	parentCtx         context.Context
	reaperStop        chan struct{}
	reaperOnce        sync.Once
}

func NewManager(cfg config.Config, reg *registry.Registry, logger *slog.Logger) (*Manager, error) {
	return NewManagerWithMetrics(cfg, reg, nil, logger)
}

func NewManagerWithMetrics(cfg config.Config, reg *registry.Registry, mc *metrics.Collector, logger *slog.Logger) (*Manager, error) {
	jh, err := initJobObject()
	if err != nil {
		return nil, fmt.Errorf("inizializzazione job object: %w", err)
	}
	return &Manager{
		cfg:               cfg,
		reg:               reg,
		metrics:           mc,
		logger:            logger,
		jobObj:            jh,
		blocks:            make(map[string]*managedProcess),
		specs:             make(map[string]blockSpec),
		restartMus:        make(map[string]*sync.Mutex),
		backoffs:          make(map[string]*backoffState),
		healthConsecFails: make(map[string]int),
		reaperStop:        make(chan struct{}),
	}, nil
}

func (m *Manager) useUDS() bool {
	if runtime.GOOS == "windows" {
		return false
	}
	switch strings.ToLower(strings.TrimSpace(m.cfg.IPCTransport)) {
	case "tcp":
		return false
	case "uds", "auto", "":
		return true
	default:
		return true
	}
}

func replicaKey(name string, replicaID int) string {
	return fmt.Sprintf("%s#%d", name, replicaID)
}

func resolveReplicaCount(manifestVal any, envOverride string) int {
	parseRaw := func(raw string) int {
		s := strings.ToLower(strings.TrimSpace(raw))
		if s == "auto" {
			n := runtime.NumCPU() / 2
			if n < 1 {
				return 1
			}
			if n > 4 {
				return 4
			}
			return n
		}
		if n, err := strconv.Atoi(s); err == nil && n > 0 {
			if n > 16 {
				return 16
			}
			return n
		}
		return 0
	}

	if envOverride != "" {
		if n := parseRaw(envOverride); n > 0 {
			return n
		}
	}

	switch v := manifestVal.(type) {
	case int64:
		if v > 0 {
			return min(int(v), 16)
		}
	case int:
		if v > 0 {
			return min(v, 16)
		}
	case string:
		if n := parseRaw(v); n > 0 {
			return n
		}
	}
	return 1
}

func (m *Manager) serviceRestartMu(key string) *sync.Mutex {
	m.mu.Lock()
	defer m.mu.Unlock()
	mu, ok := m.restartMus[key]
	if !ok {
		mu = &sync.Mutex{}
		m.restartMus[key] = mu
	}
	return mu
}

func (m *Manager) nextBackoff(key string, uptime time.Duration) time.Duration {
	m.mu.Lock()
	defer m.mu.Unlock()
	st, ok := m.backoffs[key]
	if !ok {
		st = &backoffState{}
		m.backoffs[key] = st
	}
	if uptime >= 60*time.Second {
		st.failures = 0
	}
	st.failures++
	delay := 300 * time.Millisecond << min(st.failures-1, 5)
	if delay > 10*time.Second {
		delay = 10 * time.Second
	}
	return delay
}

func (m *Manager) resetBackoff(key string) {
	m.mu.Lock()
	if st, ok := m.backoffs[key]; ok {
		st.failures = 0
	}
	m.mu.Unlock()
}

func (m *Manager) nextSocketPath(_ string) string {
	seq := m.sockSeq.Add(1)
	return filepath.Join(m.ipcDir, fmt.Sprintf("s%d.sock", seq))
}

func (m *Manager) loadStaticSchema(blockDir string, manifest BlockManifest) json.RawMessage {
	candidates := []string{}
	if manifest.SchemaFile != "" {
		candidates = append(candidates, filepath.Join(blockDir, manifest.SchemaFile))
	}
	rootDir := filepath.Dir(m.cfg.BlocksDir)
	candidates = append(candidates,
		filepath.Join(blockDir, "schema.json"),
		filepath.Join(rootDir, "schemas", manifest.Name+".schema.json"),
	)
	for _, p := range candidates {
		if data, err := os.ReadFile(p); err == nil && json.Valid(data) {
			return json.RawMessage(data)
		}
	}
	return json.RawMessage(`{"type":"object"}`)
}

// StartAll bootstraps rust-ingest and eager blocks in parallel; lazy blocks are registered SLEEPING.
func (m *Manager) StartAll(ctx context.Context, stagingDir string) error {
	ipcDir := ""
	if m.useUDS() {
		ipcDir = filepath.Join(stagingDir, "ipc")
		// Unix sockaddr_un.sun_path is capped at 104 bytes on macOS / 108 bytes on Linux.
		// If stagingDir is deeply nested (e.g. macOS Application Support or test TempDir),
		// use a short dedicated 0700 temp dir cleaned up on Shutdown().
		if len(filepath.Join(ipcDir, "s999999.sock")) > 92 {
			shortDir, err := os.MkdirTemp("", "dp-ipc-")
			if err != nil {
				return fmt.Errorf("creazione directory IPC temporanea: %w", err)
			}
			if err := os.Chmod(shortDir, 0o700); err != nil {
				_ = os.RemoveAll(shortDir)
				return fmt.Errorf("chmod directory IPC %s: %w", shortDir, err)
			}
			ipcDir = shortDir
		} else if err := os.MkdirAll(ipcDir, 0o700); err != nil {
			return fmt.Errorf("creazione directory IPC %s: %w", ipcDir, err)
		}
	}

	m.mu.Lock()
	m.parentCtx = ctx
	m.stagingDir = stagingDir
	m.ipcDir = ipcDir
	m.mu.Unlock()

	pattern := filepath.Join(m.cfg.BlocksDir, "*", "block.toml")
	matches, err := filepath.Glob(pattern)
	if err != nil {
		return fmt.Errorf("scansione blocchi fallita: %w", err)
	}

	type blockLaunch struct {
		spec      blockSpec
		replicaID int
	}

	var launches []blockLaunch
	seenNames := make(map[string]string)
	hasLazyWithTTL := false

	for _, manifestPath := range matches {
		blockDir := filepath.Dir(manifestPath)
		dirName := filepath.Base(blockDir)
		if strings.HasPrefix(dirName, "_") {
			continue
		}

		var cfg BlockManifest
		if _, err := toml.DecodeFile(manifestPath, &cfg); err != nil {
			return fmt.Errorf("manifest invalido %s: %w", manifestPath, err)
		}
		if cfg.Name == "" || cfg.Entrypoint == "" {
			return fmt.Errorf("campi obbligatori (name, entrypoint) mancanti in %s", manifestPath)
		}
		if isReservedBlockName(cfg.Name) {
			return fmt.Errorf("nome blocco riservato non consentito %q in %s", cfg.Name, manifestPath)
		}
		if len(m.cfg.OnlyBlocks) > 0 && !slicesContainsFold(m.cfg.OnlyBlocks, cfg.Name) {
			continue
		}
		if prevDir, dup := seenNames[cfg.Name]; dup {
			return fmt.Errorf("nome blocco duplicato %q in %s e %s", cfg.Name, prevDir, dirName)
		}
		seenNames[cfg.Name] = dirName
		if cfg.MaxConcurrency <= 0 {
			cfg.MaxConcurrency = 1
		}

		isLazy := strings.EqualFold(strings.TrimSpace(cfg.Startup), "lazy")
		var idleTTL time.Duration
		if cfg.IdleTTL != "" {
			d, parseErr := time.ParseDuration(strings.TrimSpace(cfg.IdleTTL))
			if parseErr != nil {
				return fmt.Errorf("idle_ttl non valido in %s: %w", manifestPath, parseErr)
			}
			idleTTL = d
		}
		if isLazy && idleTTL > 0 {
			hasLazyWithTTL = true
		}

		replicas := resolveReplicaCount(cfg.Replicas, m.cfg.BlockReplicasOverride)
		fp, fpErr := computeBlockFingerprint(blockDir)
		if fpErr != nil {
			m.logger.Warn("calcolo fingerprint blocco fallito", "dir", dirName, "err", fpErr)
		}
		spec := blockSpec{
			dirName:     dirName,
			manifest:    cfg,
			replicas:    replicas,
			lazy:        isLazy,
			idleTTL:     idleTTL,
			fingerprint: fp,
		}
		m.mu.Lock()
		m.specs[cfg.Name] = spec
		m.mu.Unlock()

		if isLazy {
			needsText := true
			if cfg.NeedsText != nil {
				needsText = *cfg.NeedsText
			}
			version := cfg.Version
			if version == "" {
				version = "1.0.0"
			}
			m.reg.RegisterLazyBlock(registry.BlockDescriptor{
				Name:             cfg.Name,
				Version:          version,
				Description:      cfg.Description,
				SupportedMimes:   cfg.Mimes,
				MaxConcurrency:   cfg.MaxConcurrency,
				NeedsText:        needsText,
				Startup:          "lazy",
				OutputJSONSchema: m.loadStaticSchema(blockDir, cfg),
			})
			m.logger.Info("blocco python registrato in modalità lazy (SLEEPING)", "name", cfg.Name, "idle_ttl", idleTTL)
			continue
		}

		for rid := 0; rid < replicas; rid++ {
			launches = append(launches, blockLaunch{spec: spec, replicaID: rid})
		}
	}

	g, gCtx := errgroup.WithContext(ctx)
	g.SetLimit(4)

	g.Go(func() error {
		if m.cfg.ExternalIngestAddr != "" {
			conn, err := m.dialGRPC(m.cfg.ExternalIngestAddr)
			if err != nil {
				return fmt.Errorf("connessione external ingest %s: %w", m.cfg.ExternalIngestAddr, err)
			}
			if err := m.waitGRPCHealth(gCtx, conn, ""); err != nil {
				_ = conn.Close()
				return fmt.Errorf("health check external ingest fallito: %w", err)
			}
			m.reg.SetIngestEndpoint(pb.NewIngestServiceClient(conn), conn, 0, m.cfg.ExternalIngestAddr)
			m.logger.Info("connesso a rust-ingest esterno", "addr", m.cfg.ExternalIngestAddr)
			return nil
		}
		return m.startIngest(gCtx, stagingDir)
	})

	for _, item := range launches {
		item := item
		g.Go(func() error {
			return m.startBlockReplica(gCtx, item.spec.dirName, item.spec.manifest, item.replicaID, stagingDir)
		})
	}

	if err := g.Wait(); err != nil {
		return err
	}

	if hasLazyWithTTL {
		go m.idleReaperLoop()
	}
	if m.cfg.HealthCheckInterval > 0 || m.cfg.WorkerMaxJobs > 0 || m.cfg.WorkerMaxRSSMB > 0 {
		go m.healthAndRecycleLoop()
	}

	return nil
}

func computeBlockFingerprint(blockDir string) (string, error) {
	var files []string
	err := filepath.WalkDir(blockDir, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		name := d.Name()
		if d.IsDir() {
			if name == "__pycache__" || name == ".venv" || name == ".pytest_cache" || name == ".mypy_cache" || name == ".ruff_cache" {
				return filepath.SkipDir
			}
			return nil
		}
		if name == "block.toml" || strings.HasSuffix(name, ".py") || name == "schema.json" {
			files = append(files, path)
		}
		return nil
	})
	if err != nil {
		return "", err
	}
	sort.Strings(files)
	h := sha256.New()
	for _, f := range files {
		rel, _ := filepath.Rel(blockDir, f)
		_, _ = h.Write([]byte(rel))
		_, _ = h.Write([]byte{0})
		data, rErr := os.ReadFile(f)
		if rErr != nil {
			return "", rErr
		}
		_, _ = h.Write(data)
		_, _ = h.Write([]byte{0})
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// EnsureBlockAwake wakes a SLEEPING lazy block on demand (coalesced via singleflight).
func (m *Manager) EnsureBlockAwake(ctx context.Context, name string) error {
	entry, ok := m.reg.Get(name)
	if !ok {
		return fmt.Errorf("blocco sconosciuto: %s", name)
	}
	if !entry.IsSleeping() {
		return nil
	}

	m.mu.Lock()
	spec, hasSpec := m.specs[name]
	stagingDir := m.stagingDir
	parentCtx := m.parentCtx
	m.mu.Unlock()
	if !hasSpec {
		return fmt.Errorf("spec blocco mancante: %s", name)
	}

	resCh := m.wakeSF.DoChan(name, func() (any, error) {
		if !entry.IsSleeping() {
			return nil, nil
		}
		wakeCtx := parentCtx
		if wakeCtx == nil {
			wakeCtx = context.Background()
		}
		m.logger.Info("risveglio blocco lazy su richiesta", "name", name, "replicas", spec.replicas)
		g, gCtx := errgroup.WithContext(wakeCtx)
		for rid := 0; rid < spec.replicas; rid++ {
			rid := rid
			g.Go(func() error {
				return m.startBlockReplica(gCtx, spec.dirName, spec.manifest, rid, stagingDir)
			})
		}
		return nil, g.Wait()
	})

	select {
	case res := <-resCh:
		return res.Err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (m *Manager) idleReaperLoop() {
	interval := m.cfg.IdleCheckInterval
	if interval <= 0 {
		interval = 15 * time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-m.reaperStop:
			return
		case now := <-ticker.C:
			m.reapIdleLazyBlocks(now)
		}
	}
}

func (m *Manager) reapIdleLazyBlocks(now time.Time) {
	m.mu.Lock()
	if m.shutting {
		m.mu.Unlock()
		return
	}
	var candidates []blockSpec
	for _, sp := range m.specs {
		if sp.lazy && sp.idleTTL > 0 {
			candidates = append(candidates, sp)
		}
	}
	m.mu.Unlock()

	for _, sp := range candidates {
		entry, ok := m.reg.Get(sp.manifest.Name)
		if !ok || entry.IsSleeping() || entry.InFlight() > 0 {
			continue
		}
		lastUsed := entry.LastUsed()
		if lastUsed.IsZero() || now.Sub(lastUsed) < sp.idleTTL {
			continue
		}

		// Re-check under per-block wake lock and stop replicas cleanly
		var toStop []*managedProcess
		m.mu.Lock()
		if entry.InFlight() == 0 && !entry.IsSleeping() && now.Sub(entry.LastUsed()) >= sp.idleTTL {
			for rid := 0; rid < sp.replicas; rid++ {
				k := replicaKey(sp.manifest.Name, rid)
				if proc, exists := m.blocks[k]; exists {
					toStop = append(toStop, proc)
					delete(m.blocks, k)
				}
			}
			m.reg.MarkSleeping(sp.manifest.Name)
		}
		m.mu.Unlock()

		for _, proc := range toStop {
			m.stopProcess(proc)
		}
		if len(toStop) > 0 {
			m.logger.Info("blocco lazy spento per inattività (scale-to-zero)", "name", sp.manifest.Name, "idle_ttl", sp.idleTTL)
		}
	}
}

func (m *Manager) startIngest(ctx context.Context, stagingDir string) error {
	var args []string
	var udsPath string
	if m.useUDS() {
		udsPath = m.nextSocketPath("rust-ingest")
		args = []string{"--uds", udsPath, "--staging-dir", stagingDir}
	} else {
		args = []string{"--port", "0", "--staging-dir", stagingDir}
	}

	cmd := exec.Command(m.cfg.RustIngestBin, args...)
	cmd.Env = append(os.Environ(), fmt.Sprintf("DOC_PUZZLE_INTERNAL_TOKEN=%s", m.cfg.InternalToken))
	configureProcessGroup(cmd)

	proc, handshake, err := m.launchAndHandshake(ctx, "rust-ingest", cmd, udsPath)
	if err != nil {
		return fmt.Errorf("avvio rust-ingest fallito: %w", err)
	}
	proc.key = "rust-ingest"

	endpoint := resolveHandshakeEndpoint(handshake)
	conn, err := m.dialGRPC(endpoint)
	if err != nil {
		m.stopProcess(proc)
		return fmt.Errorf("dial gRPC rust-ingest fallito: %w", err)
	}
	if err := m.waitGRPCHealth(ctx, conn, ""); err != nil {
		_ = conn.Close()
		m.stopProcess(proc)
		return fmt.Errorf("health check rust-ingest fallito: %w", err)
	}

	proc.conn = conn
	proc.workerPID = handshake.PID
	proc.epoch = m.reg.SetIngestDetails(pb.NewIngestServiceClient(conn), conn, handshake.Port, endpoint, handshake.PID)

	m.mu.Lock()
	old := m.ingest
	m.ingest = proc
	m.mu.Unlock()
	if old != nil {
		m.stopProcess(old)
	}

	go m.watchProcessExit(proc, nil, func() {
		m.handleUnexpectedExit("rust-ingest", proc.epoch, proc.startedAt, func(c context.Context) error {
			return m.startIngest(c, stagingDir)
		})
	})

	m.logger.Info("rust-ingest avviato", "endpoint", endpoint, "pid", handshake.PID, "epoch", proc.epoch)
	return nil
}

func (m *Manager) startBlockReplica(ctx context.Context, dirName string, manifest BlockManifest, replicaID int, stagingDir string) error {
	moduleName := strings.TrimSuffix(manifest.Entrypoint, ".py")
	moduleName = strings.ReplaceAll(moduleName, "/", ".")
	pyModule := fmt.Sprintf("blocks.%s.%s", dirName, moduleName)

	key := replicaKey(manifest.Name, replicaID)
	var udsPath string
	if m.useUDS() {
		udsPath = m.nextSocketPath(key)
	}

	rootDir := filepath.Dir(m.cfg.BlocksDir)
	blockDir := filepath.Join(m.cfg.BlocksDir, dirName)
	pyCmd, pyArgs := m.resolvePythonCommand(blockDir, manifest.PythonBin, pyModule, udsPath)

	cmd := exec.Command(pyCmd, pyArgs...)
	cmd.Dir = rootDir
	pyPath := fmt.Sprintf("%s%c%s", rootDir, os.PathListSeparator, filepath.Join(m.cfg.BlocksDir, "gen"))
	cmd.Env = append(
		os.Environ(),
		fmt.Sprintf("PYTHONPATH=%s", pyPath),
		fmt.Sprintf("DOC_PUZZLE_INTERNAL_TOKEN=%s", m.cfg.InternalToken),
		fmt.Sprintf("DOC_PUZZLE_MAX_CONCURRENCY=%s", strconv.Itoa(manifest.MaxConcurrency)),
		fmt.Sprintf("DOC_PUZZLE_STAGING_DIR=%s", stagingDir),
		"PYTHONUNBUFFERED=1",
	)
	configureProcessGroup(cmd)

	proc, handshake, err := m.launchAndHandshake(ctx, key, cmd, udsPath)
	if err != nil {
		return fmt.Errorf("avvio blocco %s fallito: %w", key, err)
	}
	proc.key = key
	proc.name = manifest.Name
	proc.replicaID = replicaID
	proc.dirName = dirName
	proc.manifest = manifest
	proc.workerPID = handshake.PID

	endpoint := resolveHandshakeEndpoint(handshake)
	conn, err := m.dialGRPC(endpoint)
	if err != nil {
		m.stopProcess(proc)
		return fmt.Errorf("dial gRPC blocco %s fallito: %w", key, err)
	}
	if err := m.waitGRPCHealth(ctx, conn, ""); err != nil {
		_ = conn.Close()
		m.stopProcess(proc)
		return fmt.Errorf("health check blocco %s fallito: %w", key, err)
	}

	client := pb.NewExtractionBlockServiceClient(conn)
	descCtx, cancel := context.WithTimeout(m.withInternalAuth(ctx), 5*time.Second)
	descResp, err := client.Describe(descCtx, &pb.DescribeRequest{})
	cancel()
	if err != nil {
		_ = conn.Close()
		m.stopProcess(proc)
		return fmt.Errorf("Describe() blocco %s fallito: %w", key, err)
	}

	mimes := descResp.SupportedMimes
	if len(mimes) == 0 {
		mimes = manifest.Mimes
	}
	startupMode := "eager"
	if strings.EqualFold(strings.TrimSpace(manifest.Startup), "lazy") {
		startupMode = "lazy"
	}
	descriptor := registry.BlockDescriptor{
		Name:             manifest.Name,
		Version:          descResp.Version,
		Description:      descResp.Description,
		SupportedMimes:   mimes,
		MaxConcurrency:   manifest.MaxConcurrency,
		NeedsText:        descResp.NeedsText,
		Startup:          startupMode,
		Healthy:          true,
		OutputJSONSchema: json.RawMessage(descResp.OutputJsonSchema),
	}

	var oldWorker *registry.ActiveWorker
	if entry, ok := m.reg.Get(manifest.Name); ok {
		for _, s := range entry.Slots() {
			if s.ReplicaID == replicaID {
				oldWorker = s.Active()
				break
			}
		}
	}

	_, nextEpoch := m.reg.UpsertReplicaDetails(descriptor, replicaID, client, conn, handshake.Port, endpoint, handshake.PID)
	proc.conn = conn
	proc.epoch = nextEpoch

	m.mu.Lock()
	old := m.blocks[key]
	m.blocks[key] = proc
	m.mu.Unlock()
	if old != nil {
		go m.drainAndStopProcess(old, oldWorker)
	}

	go m.watchProcessExit(proc, func() {
		m.reg.ClearReplicaIfEpoch(manifest.Name, replicaID, proc.epoch)
	}, func() {
		m.handleUnexpectedExit(key, proc.epoch, proc.startedAt, func(c context.Context) error {
			return m.startBlockReplica(c, dirName, manifest, replicaID, stagingDir)
		})
	})

	m.logger.Info(
		"blocco python avviato",
		"name", manifest.Name,
		"replica", replicaID,
		"endpoint", endpoint,
		"pid", handshake.PID,
		"epoch", proc.epoch,
		"needs_text", descResp.NeedsText,
	)
	return nil
}

func (m *Manager) drainAndStopProcess(old *managedProcess, oldWorker *registry.ActiveWorker) {
	if old == nil {
		return
	}
	// Mark stopCh immediately so watchProcessExit ignores exit during drain.
	old.stopOnce.Do(func() {
		close(old.stopCh)
	})
	// Grace period so any goroutine that read slot.Active() right before swap can call BeginInFlight().
	time.Sleep(50 * time.Millisecond)
	if oldWorker != nil && oldWorker.InFlight() > 0 {
		maxDrain := m.cfg.BlockTimeout + 5*time.Second
		if maxDrain <= 5*time.Second {
			maxDrain = 50 * time.Second
		}
		deadline := time.Now().Add(maxDrain)
		for oldWorker.InFlight() > 0 && time.Now().Before(deadline) {
			time.Sleep(25 * time.Millisecond)
		}
	}
	m.stopProcess(old)
}

func resolveHandshakeEndpoint(hs readyHandshake) string {
	if hs.Endpoint != "" {
		return hs.Endpoint
	}
	return fmt.Sprintf("127.0.0.1:%d", hs.Port)
}

func (m *Manager) RestartBlock(ctx context.Context, name string, expectedEpoch uint64) error {
	return m.RestartBlockReplica(ctx, name, 0, expectedEpoch)
}

func (m *Manager) RestartBlockReplica(ctx context.Context, name string, replicaID int, expectedEpoch uint64) error {
	key := replicaKey(name, replicaID)
	rmu := m.serviceRestartMu(key)
	rmu.Lock()
	defer rmu.Unlock()

	m.mu.Lock()
	if m.shutting {
		m.mu.Unlock()
		return errors.New("supervisor in shutdown")
	}
	proc, ok := m.blocks[key]
	stagingDir := m.stagingDir
	if !ok {
		m.mu.Unlock()
		return fmt.Errorf("replica blocco sconosciuta: %s", key)
	}
	if proc.epoch != expectedEpoch {
		m.mu.Unlock()
		return nil
	}
	dirName := proc.dirName
	manifest := proc.manifest
	m.mu.Unlock()

	if m.metrics != nil {
		m.metrics.WorkerRestarts.Add(1)
	}
	m.logger.Warn("riavvio replica blocco richiesto", "name", name, "replica", replicaID, "epoch", expectedEpoch)
	m.reg.ClearReplicaIfEpoch(name, replicaID, expectedEpoch)
	m.stopProcess(proc)
	return m.startBlockReplica(ctx, dirName, manifest, replicaID, stagingDir)
}

// RecycleReplicaStartBeforeStop starts a fresh replacement worker before draining and stopping the old one,
// enabling zero-downtime memory/job recycling even under continuous load or with replicas=1.
func (m *Manager) RecycleReplicaStartBeforeStop(ctx context.Context, name string, replicaID int, expectedEpoch uint64) error {
	key := replicaKey(name, replicaID)
	rmu := m.serviceRestartMu(key)
	rmu.Lock()
	defer rmu.Unlock()

	m.mu.Lock()
	if m.shutting {
		m.mu.Unlock()
		return errors.New("supervisor in shutdown")
	}
	proc, ok := m.blocks[key]
	stagingDir := m.stagingDir
	if !ok || proc.epoch != expectedEpoch {
		m.mu.Unlock()
		return nil
	}
	dirName := proc.dirName
	manifest := proc.manifest
	m.mu.Unlock()

	if err := m.startBlockReplica(ctx, dirName, manifest, replicaID, stagingDir); err != nil {
		return err
	}
	m.resetBackoff(key)
	if m.metrics != nil {
		m.metrics.WorkerRestarts.Add(1)
	}
	m.logger.Info("rolling recycle worker completato (start-before-stop)", "name", name, "replica", replicaID, "old_epoch", expectedEpoch)
	return nil
}

func (m *Manager) healthAndRecycleLoop() {
	interval := m.cfg.HealthCheckInterval
	if interval <= 0 {
		interval = 30 * time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-m.reaperStop:
			return
		case <-ticker.C:
			m.runHealthAndRecycleCycle()
		}
	}
}

func (m *Manager) runHealthAndRecycleCycle() {
	m.mu.Lock()
	if m.shutting || m.parentCtx == nil || m.parentCtx.Err() != nil {
		m.mu.Unlock()
		return
	}
	parentCtx := m.parentCtx
	stagingDir := m.stagingDir
	ingestProc := m.ingest
	m.mu.Unlock()

	// 1. Active probe on rust-ingest
	if ingestProc != nil && m.cfg.ExternalIngestAddr == "" {
		ing := m.reg.Ingest()
		if ing != nil && ing.Conn != nil {
			hc := healthpb.NewHealthClient(ing.Conn)
			cCtx, cancel := context.WithTimeout(m.withInternalAuth(parentCtx), 2*time.Second)
			resp, err := hc.Check(cCtx, &healthpb.HealthCheckRequest{Service: ""})
			cancel()
			if err != nil || resp.Status != healthpb.HealthCheckResponse_SERVING {
				m.mu.Lock()
				m.healthConsecFails["rust-ingest"]++
				fails := m.healthConsecFails["rust-ingest"]
				m.mu.Unlock()
				if fails >= 2 {
					m.mu.Lock()
					m.healthConsecFails["rust-ingest"] = 0
					m.mu.Unlock()
					_ = m.RestartIngest(parentCtx, ing.Epoch, stagingDir)
				}
			} else {
				m.mu.Lock()
				m.healthConsecFails["rust-ingest"] = 0
				m.mu.Unlock()
			}
		}
	}

	// 2. Non-blocking health probe (skipped while InFlight>0) & start-before-stop recycling per block
	for _, desc := range m.reg.List() {
		entry, ok := m.reg.Get(desc.Name)
		if !ok || entry.IsSleeping() {
			continue
		}
		recycledThisBlock := false
		for _, slot := range entry.Slots() {
			w := slot.Active()
			if w == nil || w.Conn == nil {
				continue
			}
			key := replicaKey(desc.Name, slot.ReplicaID)

			// Check recycling triggers FIRST (works even under continuous load via start-before-stop).
			if !recycledThisBlock {
				needRecycle := false
				reason := ""
				if m.cfg.WorkerMaxJobs > 0 && w.JobsCompleted() >= m.cfg.WorkerMaxJobs {
					needRecycle = true
					reason = "max_jobs"
				} else if m.cfg.WorkerMaxRSSMB > 0 && w.WorkerPID > 0 {
					if rss := readProcessRSSMB(w.WorkerPID); rss > m.cfg.WorkerMaxRSSMB {
						needRecycle = true
						reason = fmt.Sprintf("max_rss_%dMB", rss)
					}
				}
				if needRecycle {
					recycledThisBlock = true
					m.logger.Info("avvio rolling recycle worker", "key", key, "reason", reason, "jobs", w.JobsCompleted())
					if err := m.RecycleReplicaStartBeforeStop(parentCtx, desc.Name, slot.ReplicaID, w.Epoch); err != nil {
						m.logger.Warn("rolling recycle worker fallito", "key", key, "err", err)
					}
					continue
				}
			}

			// Skip active health probe when replica has in-flight Extract RPCs (already protected by BlockTimeout).
			if w.InFlight() > 0 {
				m.mu.Lock()
				m.healthConsecFails[key] = 0
				m.mu.Unlock()
				continue
			}

			hc := healthpb.NewHealthClient(w.Conn)
			cCtx, cancel := context.WithTimeout(m.withInternalAuth(parentCtx), 2*time.Second)
			resp, err := hc.Check(cCtx, &healthpb.HealthCheckRequest{Service: ""})
			cancel()
			if err != nil || resp.Status != healthpb.HealthCheckResponse_SERVING {
				m.mu.Lock()
				m.healthConsecFails[key]++
				fails := m.healthConsecFails[key]
				m.mu.Unlock()
				if fails >= 2 {
					m.mu.Lock()
					m.healthConsecFails[key] = 0
					m.mu.Unlock()
					_ = m.RestartBlockReplica(parentCtx, desc.Name, slot.ReplicaID, w.Epoch)
				}
			} else {
				m.mu.Lock()
				m.healthConsecFails[key] = 0
				m.mu.Unlock()
			}
		}
	}
}

// ReloadBlocks rescans blocks/ and hot-reloads added, code-modified (via SHA-256 fingerprint),
// or removed blocks with start-before-swap safety and active-request draining.
func (m *Manager) ReloadBlocks(ctx context.Context) (ReloadReport, error) {
	m.reloadMu.Lock()
	defer m.reloadMu.Unlock()

	report := ReloadReport{
		Added:   []string{},
		Updated: []string{},
		Removed: []string{},
		Errors:  make(map[string]string),
	}

	m.mu.Lock()
	if m.shutting {
		m.mu.Unlock()
		return report, errors.New("supervisor in shutdown")
	}
	stagingDir := m.stagingDir
	oldSpecs := make(map[string]blockSpec, len(m.specs))
	for k, v := range m.specs {
		oldSpecs[k] = v
	}
	m.mu.Unlock()

	matches, err := filepath.Glob(filepath.Join(m.cfg.BlocksDir, "*", "block.toml"))
	if err != nil {
		return report, err
	}

	newSpecs := make(map[string]blockSpec)
	for _, manifestPath := range matches {
		blockDir := filepath.Dir(manifestPath)
		dirName := filepath.Base(blockDir)
		if strings.HasPrefix(dirName, "_") {
			continue
		}
		var cfg BlockManifest
		if _, decErr := toml.DecodeFile(manifestPath, &cfg); decErr != nil {
			report.Errors[dirName] = decErr.Error()
			continue
		}
		if cfg.Name == "" || cfg.Entrypoint == "" {
			report.Errors[dirName] = "name/entrypoint mancanti"
			continue
		}
		if isReservedBlockName(cfg.Name) {
			report.Errors[dirName] = fmt.Sprintf("nome blocco riservato non consentito: %q", cfg.Name)
			continue
		}
		if cfg.MaxConcurrency <= 0 {
			cfg.MaxConcurrency = 1
		}
		isLazy := strings.EqualFold(strings.TrimSpace(cfg.Startup), "lazy")
		var idleTTL time.Duration
		if cfg.IdleTTL != "" {
			if d, pErr := time.ParseDuration(strings.TrimSpace(cfg.IdleTTL)); pErr == nil {
				idleTTL = d
			}
		}
		fp, _ := computeBlockFingerprint(blockDir)
		newSpecs[cfg.Name] = blockSpec{
			dirName:     dirName,
			manifest:    cfg,
			replicas:    resolveReplicaCount(cfg.Replicas, m.cfg.BlockReplicasOverride),
			lazy:        isLazy,
			idleTTL:     idleTTL,
			fingerprint: fp,
		}
	}

	// 1. Removed blocks
	for oldName, oldSpec := range oldSpecs {
		if _, stillThere := newSpecs[oldName]; stillThere {
			continue
		}
		entry := m.reg.RemoveBlock(oldName)
		var workers []*registry.ActiveWorker
		if entry != nil {
			for _, s := range entry.Slots() {
				workers = append(workers, s.Active())
			}
		}
		m.mu.Lock()
		delete(m.specs, oldName)
		var procs []*managedProcess
		for rid := 0; rid < oldSpec.replicas+4; rid++ {
			k := replicaKey(oldName, rid)
			if p, ok := m.blocks[k]; ok {
				procs = append(procs, p)
				delete(m.blocks, k)
			}
		}
		m.mu.Unlock()
		for i, p := range procs {
			var w *registry.ActiveWorker
			if i < len(workers) {
				w = workers[i]
			}
			go m.drainAndStopProcess(p, w)
		}
		report.Removed = append(report.Removed, oldName)
	}

	// 2. Added or updated blocks (start-before-swap so broken code keeps the old worker running!)
	for name, spec := range newSpecs {
		oldSpec, existed := oldSpecs[name]
		changed := !existed ||
			oldSpec.fingerprint != spec.fingerprint ||
			oldSpec.replicas != spec.replicas ||
			oldSpec.lazy != spec.lazy ||
			oldSpec.idleTTL != spec.idleTTL ||
			oldSpec.manifest.MaxConcurrency != spec.manifest.MaxConcurrency
		if !changed {
			continue
		}

		if spec.lazy {
			// Stop old running processes if transitioning eager->lazy or code changed while lazy
			m.mu.Lock()
			m.specs[name] = spec
			var oldProcs []*managedProcess
			for rid := 0; rid < max(oldSpec.replicas, spec.replicas); rid++ {
				k := replicaKey(name, rid)
				if p, ok := m.blocks[k]; ok {
					oldProcs = append(oldProcs, p)
					delete(m.blocks, k)
				}
			}
			m.mu.Unlock()
			for _, p := range oldProcs {
				go m.drainAndStopProcess(p, nil)
			}

			needsText := true
			if spec.manifest.NeedsText != nil {
				needsText = *spec.manifest.NeedsText
			}
			ver := spec.manifest.Version
			if ver == "" {
				ver = "1.0.0"
			}
			m.reg.RegisterLazyBlock(registry.BlockDescriptor{
				Name:             spec.manifest.Name,
				Version:          ver,
				Description:      spec.manifest.Description,
				SupportedMimes:   spec.manifest.Mimes,
				MaxConcurrency:   spec.manifest.MaxConcurrency,
				NeedsText:        needsText,
				Startup:          "lazy",
				OutputJSONSchema: m.loadStaticSchema(filepath.Join(m.cfg.BlocksDir, spec.dirName), spec.manifest),
			})
			if existed {
				report.Updated = append(report.Updated, name)
			} else {
				report.Added = append(report.Added, name)
			}
			continue
		}

		var swapErr error
		for rid := 0; rid < spec.replicas; rid++ {
			if err := m.startBlockReplica(ctx, spec.dirName, spec.manifest, rid, stagingDir); err != nil {
				swapErr = err
				break
			}
		}
		if swapErr != nil {
			report.Errors[name] = swapErr.Error()
			continue
		}
		m.mu.Lock()
		m.specs[name] = spec
		if existed && oldSpec.replicas > spec.replicas {
			for rid := spec.replicas; rid < oldSpec.replicas; rid++ {
				k := replicaKey(name, rid)
				if p, ok := m.blocks[k]; ok {
					delete(m.blocks, k)
					go m.drainAndStopProcess(p, nil)
				}
			}
		}
		m.mu.Unlock()
		if existed {
			report.Updated = append(report.Updated, name)
		} else {
			report.Added = append(report.Added, name)
		}
	}

	sort.Strings(report.Added)
	sort.Strings(report.Updated)
	sort.Strings(report.Removed)
	if len(report.Errors) == 0 {
		report.Errors = nil
	}
	return report, nil
}

func (m *Manager) RestartIngest(ctx context.Context, expectedEpoch uint64, stagingDir string) error {
	if m.cfg.ExternalIngestAddr != "" {
		return nil
	}
	rmu := m.serviceRestartMu("rust-ingest")
	rmu.Lock()
	defer rmu.Unlock()

	m.mu.Lock()
	if m.shutting || m.ingest == nil {
		m.mu.Unlock()
		return nil
	}
	if m.ingest.epoch != expectedEpoch {
		m.mu.Unlock()
		return nil
	}
	old := m.ingest
	m.mu.Unlock()

	if m.metrics != nil {
		m.metrics.WorkerRestarts.Add(1)
	}
	m.logger.Warn("riavvio rust-ingest richiesto per timeout", "epoch", expectedEpoch)
	m.stopProcess(old)
	return m.startIngest(ctx, stagingDir)
}

func (m *Manager) Shutdown() {
	m.reaperOnce.Do(func() {
		close(m.reaperStop)
	})

	m.mu.Lock()
	m.shutting = true
	var all []*managedProcess
	if m.ingest != nil {
		all = append(all, m.ingest)
		m.ingest = nil
	}
	for k, p := range m.blocks {
		all = append(all, p)
		delete(m.blocks, k)
	}
	ipcDir := m.ipcDir
	m.mu.Unlock()

	var wg sync.WaitGroup
	for _, p := range all {
		p := p
		wg.Add(1)
		go func() {
			defer wg.Done()
			m.stopProcess(p)
		}()
	}
	wg.Wait()
	if ipcDir != "" {
		_ = os.RemoveAll(ipcDir)
	}
	closeJobObject(m.jobObj)
}

func (m *Manager) launchAndHandshake(ctx context.Context, label string, cmd *exec.Cmd, udsPath string) (*managedProcess, readyHandshake, error) {
	stdinPipe, err := cmd.StdinPipe()
	if err != nil {
		return nil, readyHandshake{}, err
	}
	stdoutPipe, err := cmd.StdoutPipe()
	if err != nil {
		_ = stdinPipe.Close()
		return nil, readyHandshake{}, err
	}
	stderrPipe, err := cmd.StderrPipe()
	if err != nil {
		_ = stdinPipe.Close()
		return nil, readyHandshake{}, err
	}

	if err := cmd.Start(); err != nil {
		_ = stdinPipe.Close()
		return nil, readyHandshake{}, err
	}
	_ = assignToJobObject(m.jobObj, cmd)

	proc := &managedProcess{
		name:      label,
		cmd:       cmd,
		stdinPipe: stdinPipe,
		udsPath:   udsPath,
		startedAt: time.Now(),
		stopCh:    make(chan struct{}),
		waitDone:  make(chan struct{}),
	}

	go func() {
		proc.waitErr = cmd.Wait()
		close(proc.waitDone)
	}()

	go m.drainStream(label, "stderr", stderrPipe)

	readyCh := make(chan readyHandshake, 1)
	errCh := make(chan error, 1)

	go func() {
		scanner := bufio.NewScanner(stdoutPipe)
		scanner.Buffer(make([]byte, 64*1024), 1024*1024)
		gotReady := false
		for scanner.Scan() {
			line := scanner.Text()
			if !gotReady {
				var hs readyHandshake
				if jsonErr := json.Unmarshal([]byte(line), &hs); jsonErr == nil && hs.PuzzleReady && (hs.Port > 0 || hs.Endpoint != "") {
					gotReady = true
					readyCh <- hs
					continue
				}
			}
			m.logger.Debug("child stdout", "service", label, "line", line)
		}
		if !gotReady {
			if scanErr := scanner.Err(); scanErr != nil {
				errCh <- fmt.Errorf("lettura stdout %s: %w", label, scanErr)
			} else {
				errCh <- fmt.Errorf("stdout %s chiuso prima del banner ready", label)
			}
		}
	}()

	timer := time.NewTimer(15 * time.Second)
	defer timer.Stop()

	select {
	case hs := <-readyCh:
		return proc, hs, nil
	case err := <-errCh:
		m.stopProcess(proc)
		return nil, readyHandshake{}, err
	case <-proc.waitDone:
		m.stopProcess(proc)
		return nil, readyHandshake{}, fmt.Errorf("processo %s terminato prematuramente: %w", label, proc.waitErr)
	case <-timer.C:
		m.stopProcess(proc)
		return nil, readyHandshake{}, fmt.Errorf("timeout handshake ready per %s", label)
	case <-ctx.Done():
		m.stopProcess(proc)
		return nil, readyHandshake{}, ctx.Err()
	}
}

func (m *Manager) watchProcessExit(proc *managedProcess, onDetach func(), onUnexpected func()) {
	<-proc.waitDone
	select {
	case <-proc.stopCh:
		return
	default:
	}

	m.mu.Lock()
	shutting := m.shutting
	m.mu.Unlock()
	if shutting {
		return
	}

	m.logger.Error("processo figlio terminato inattesamente", "service", proc.key, "err", proc.waitErr)
	if onDetach != nil {
		onDetach()
	}
	if proc.conn != nil {
		_ = proc.conn.Close()
	}
	onUnexpected()
}

func (m *Manager) handleUnexpectedExit(key string, deadEpoch uint64, startedAt time.Time, restartFn func(context.Context) error) {
	rmu := m.serviceRestartMu(key)
	rmu.Lock()
	defer rmu.Unlock()

	m.mu.Lock()
	ctx := m.parentCtx
	shutting := m.shutting
	alreadyReplaced := false
	if key == "rust-ingest" {
		alreadyReplaced = m.ingest != nil && m.ingest.epoch != deadEpoch
	} else if cur, ok := m.blocks[key]; ok {
		alreadyReplaced = cur.epoch != deadEpoch
	} else {
		// Reaped intentionally (lazy scale-to-zero)
		alreadyReplaced = true
	}
	m.mu.Unlock()

	if shutting || alreadyReplaced || ctx == nil || ctx.Err() != nil {
		return
	}

	if m.metrics != nil {
		m.metrics.WorkerRestarts.Add(1)
	}

	delay := m.nextBackoff(key, time.Since(startedAt))
	select {
	case <-time.After(delay):
	case <-ctx.Done():
		return
	}

	if err := restartFn(ctx); err != nil {
		m.logger.Error("auto-restart fallito", "service", key, "delay", delay, "err", err)
	}
}

func (m *Manager) stopProcess(proc *managedProcess) {
	if proc == nil {
		return
	}
	proc.stopOnce.Do(func() {
		close(proc.stopCh)
	})
	if proc.conn != nil {
		_ = proc.conn.Close()
	}
	if proc.stdinPipe != nil {
		_ = proc.stdinPipe.Close()
	}
	if proc.cmd != nil && proc.cmd.Process != nil {
		terminateProcessGroup(proc.cmd)
		select {
		case <-proc.waitDone:
		case <-time.After(2 * time.Second):
			forceKillProcessGroup(proc.cmd)
			<-proc.waitDone
		}
	}
	if proc.udsPath != "" {
		_ = os.Remove(proc.udsPath)
	}
}

func (m *Manager) drainStream(service, stream string, r io.Reader) {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 32*1024), 512*1024)
	for scanner.Scan() {
		m.logger.Info("child log", "service", service, "stream", stream, "msg", scanner.Text())
	}
}

func (m *Manager) dialGRPC(endpoint string) (*grpc.ClientConn, error) {
	return grpc.NewClient(
		endpoint,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(
			grpc.MaxCallRecvMsgSize(8*1024*1024),
			grpc.MaxCallSendMsgSize(8*1024*1024),
		),
	)
}

func (m *Manager) waitGRPCHealth(ctx context.Context, conn *grpc.ClientConn, service string) error {
	hc := healthpb.NewHealthClient(conn)
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		callCtx, cancel := context.WithTimeout(m.withInternalAuth(ctx), 1*time.Second)
		resp, err := hc.Check(callCtx, &healthpb.HealthCheckRequest{Service: service})
		cancel()
		if err == nil && resp.Status == healthpb.HealthCheckResponse_SERVING {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
	return fmt.Errorf("timeout gRPC health check (%s)", service)
}

func (m *Manager) withInternalAuth(ctx context.Context) context.Context {
	if m.cfg.InternalToken == "" {
		return ctx
	}
	return metadata.AppendToOutgoingContext(ctx, "x-puzzle-internal-token", m.cfg.InternalToken)
}

func (m *Manager) resolvePythonCommand(blockDir, manifestBin, pyModule, udsPath string) (string, []string) {
	transportArgs := []string{"--port", "0"}
	if udsPath != "" {
		transportArgs = []string{"--uds", udsPath}
	}

	if m.cfg.PythonStandalone != "" {
		if _, err := os.Stat(m.cfg.PythonStandalone); err == nil {
			return m.cfg.PythonStandalone, append([]string{"-m", pyModule}, transportArgs...)
		}
	}

	exe, _ := os.Executable()
	exeDir := filepath.Dir(exe)
	bundledCandidates := []string{
		filepath.Join(exeDir, "python", "bin", "python3"),
		filepath.Join(exeDir, "python", "python.exe"),
		filepath.Join(exeDir, "resources", "doc-puzzle", "python", "bin", "python3"),
		filepath.Join(exeDir, "resources", "doc-puzzle", "python", "python.exe"),
		filepath.Join(exeDir, "..", "Resources", "doc-puzzle", "python", "bin", "python3"),
		filepath.Join(exeDir, "..", "resources", "doc-puzzle", "python", "bin", "python3"),
		filepath.Join(exeDir, "..", "resources", "doc-puzzle", "python", "python.exe"),
	}
	for _, c := range bundledCandidates {
		if _, err := os.Stat(c); err == nil {
			return c, append([]string{"-m", pyModule}, transportArgs...)
		}
	}

	if manifestBin != "" {
		return manifestBin, append([]string{"-m", pyModule}, transportArgs...)
	}

	venvRel := filepath.Join(".venv", "bin", "python")
	if runtime.GOOS == "windows" {
		venvRel = filepath.Join(".venv", "Scripts", "python.exe")
	}

	for _, base := range []string{blockDir, m.cfg.BlocksDir} {
		candidate := filepath.Join(base, venvRel)
		if _, err := os.Stat(candidate); err == nil {
			return candidate, append([]string{"-m", pyModule}, transportArgs...)
		}
	}

	baseArgs := []string{"run", "--project", m.cfg.BlocksDir, "--no-sync", "python", "-m", pyModule}
	return "uv", append(baseArgs, transportArgs...)
}

func isReservedBlockName(name string) bool {
	switch strings.ToLower(strings.TrimSpace(name)) {
	case "auto", "all", "default":
		return true
	default:
		return false
	}
}

func slicesContainsFold(items []string, target string) bool {
	for _, it := range items {
		if strings.EqualFold(strings.TrimSpace(it), strings.TrimSpace(target)) {
			return true
		}
	}
	return false
}
