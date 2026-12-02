package supervisor

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/BurntSushi/toml"
	"golang.org/x/sync/errgroup"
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
}

type readyHandshake struct {
	PuzzleReady bool   `json:"puzzle_ready"`
	Service     string `json:"service"`
	Block       string `json:"block"`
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
	cfg        config.Config
	reg        *registry.Registry
	metrics    *metrics.Collector
	logger     *slog.Logger
	jobObj     *jobHandle
	mu         sync.Mutex
	ingest     *managedProcess
	blocks     map[string]*managedProcess // keyed by replicaKey(name, replicaID)
	restartMus map[string]*sync.Mutex
	backoffs   map[string]*backoffState
	stagingDir string
	shutting   bool
	parentCtx  context.Context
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
		cfg:        cfg,
		reg:        reg,
		metrics:    mc,
		logger:     logger,
		jobObj:     jh,
		blocks:     make(map[string]*managedProcess),
		restartMus: make(map[string]*sync.Mutex),
		backoffs:   make(map[string]*backoffState),
	}, nil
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

// StartAll bootstraps rust-ingest and all block replicas concurrently (bounded errgroup).
func (m *Manager) StartAll(ctx context.Context, stagingDir string) error {
	m.mu.Lock()
	m.parentCtx = ctx
	m.stagingDir = stagingDir
	m.mu.Unlock()

	pattern := filepath.Join(m.cfg.BlocksDir, "*", "block.toml")
	matches, err := filepath.Glob(pattern)
	if err != nil {
		return fmt.Errorf("scansione blocchi fallita: %w", err)
	}

	type blockLaunch struct {
		dirName   string
		manifest  BlockManifest
		replicaID int
	}

	var launches []blockLaunch
	seenNames := make(map[string]string)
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
		if prevDir, dup := seenNames[cfg.Name]; dup {
			return fmt.Errorf("nome blocco duplicato %q in %s e %s", cfg.Name, prevDir, dirName)
		}
		seenNames[cfg.Name] = dirName
		if cfg.MaxConcurrency <= 0 {
			cfg.MaxConcurrency = 1
		}

		replicas := resolveReplicaCount(cfg.Replicas, m.cfg.BlockReplicasOverride)
		for rid := 0; rid < replicas; rid++ {
			launches = append(launches, blockLaunch{
				dirName:   dirName,
				manifest:  cfg,
				replicaID: rid,
			})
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
			m.reg.SetIngest(pb.NewIngestServiceClient(conn), conn, 0)
			m.logger.Info("connesso a rust-ingest esterno", "addr", m.cfg.ExternalIngestAddr)
			return nil
		}
		return m.startIngest(gCtx, stagingDir)
	})

	for _, item := range launches {
		item := item
		g.Go(func() error {
			return m.startBlockReplica(gCtx, item.dirName, item.manifest, item.replicaID, stagingDir)
		})
	}

	return g.Wait()
}

func (m *Manager) startIngest(ctx context.Context, stagingDir string) error {
	args := []string{"--port", "0", "--staging-dir", stagingDir}
	cmd := exec.Command(m.cfg.RustIngestBin, args...)
	cmd.Env = append(os.Environ(), fmt.Sprintf("DOC_PUZZLE_INTERNAL_TOKEN=%s", m.cfg.InternalToken))
	configureProcessGroup(cmd)

	proc, handshake, err := m.launchAndHandshake(ctx, "rust-ingest", cmd)
	if err != nil {
		return fmt.Errorf("avvio rust-ingest fallito: %w", err)
	}
	proc.key = "rust-ingest"

	addr := fmt.Sprintf("127.0.0.1:%d", handshake.Port)
	conn, err := m.dialGRPC(addr)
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
	proc.epoch = m.reg.SetIngest(pb.NewIngestServiceClient(conn), conn, handshake.Port)

	m.mu.Lock()
	old := m.ingest
	m.ingest = proc
	m.mu.Unlock()
	if old != nil {
		m.stopProcess(old)
	}

	go m.watchProcessExit(proc, func() {
		m.handleUnexpectedExit("rust-ingest", proc.epoch, proc.startedAt, func(c context.Context) error {
			return m.startIngest(c, stagingDir)
		})
	})

	m.logger.Info("rust-ingest avviato", "port", handshake.Port, "pid", handshake.PID, "epoch", proc.epoch)
	return nil
}

func (m *Manager) startBlockReplica(ctx context.Context, dirName string, manifest BlockManifest, replicaID int, stagingDir string) error {
	moduleName := strings.TrimSuffix(manifest.Entrypoint, ".py")
	moduleName = strings.ReplaceAll(moduleName, "/", ".")
	pyModule := fmt.Sprintf("blocks.%s.%s", dirName, moduleName)

	rootDir := filepath.Dir(m.cfg.BlocksDir)
	blockDir := filepath.Join(m.cfg.BlocksDir, dirName)
	pyCmd, pyArgs := m.resolvePythonCommand(blockDir, manifest.PythonBin, pyModule)

	key := replicaKey(manifest.Name, replicaID)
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

	proc, handshake, err := m.launchAndHandshake(ctx, key, cmd)
	if err != nil {
		return fmt.Errorf("avvio blocco %s fallito: %w", key, err)
	}
	proc.key = key
	proc.name = manifest.Name
	proc.replicaID = replicaID
	proc.dirName = dirName
	proc.manifest = manifest

	addr := fmt.Sprintf("127.0.0.1:%d", handshake.Port)
	conn, err := m.dialGRPC(addr)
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
	descriptor := registry.BlockDescriptor{
		Name:             manifest.Name,
		Version:          descResp.Version,
		Description:      descResp.Description,
		SupportedMimes:   mimes,
		MaxConcurrency:   manifest.MaxConcurrency,
		NeedsText:        descResp.NeedsText,
		Healthy:          true,
		OutputJSONSchema: json.RawMessage(descResp.OutputJsonSchema),
	}

	_, nextEpoch := m.reg.UpsertReplica(descriptor, replicaID, client, conn, handshake.Port)
	proc.conn = conn
	proc.epoch = nextEpoch

	m.mu.Lock()
	old := m.blocks[key]
	m.blocks[key] = proc
	m.mu.Unlock()
	if old != nil {
		m.stopProcess(old)
	}

	go m.watchProcessExit(proc, func() {
		m.reg.SetReplicaHealthy(manifest.Name, replicaID, false)
		m.handleUnexpectedExit(key, proc.epoch, proc.startedAt, func(c context.Context) error {
			return m.startBlockReplica(c, dirName, manifest, replicaID, stagingDir)
		})
	})

	m.logger.Info(
		"blocco python avviato",
		"name", manifest.Name,
		"replica", replicaID,
		"port", handshake.Port,
		"pid", handshake.PID,
		"epoch", proc.epoch,
		"needs_text", descResp.NeedsText,
	)
	return nil
}

func (m *Manager) RestartBlock(ctx context.Context, name string, expectedEpoch uint64) error {
	return m.RestartBlockReplica(ctx, name, 0, expectedEpoch)
}

// RestartBlockReplica restarts only the specific replica if its epoch matches expectedEpoch.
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
	m.reg.SetReplicaHealthy(name, replicaID, false)
	m.stopProcess(proc)
	return m.startBlockReplica(ctx, dirName, manifest, replicaID, stagingDir)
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
	closeJobObject(m.jobObj)
}

func (m *Manager) launchAndHandshake(ctx context.Context, label string, cmd *exec.Cmd) (*managedProcess, readyHandshake, error) {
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
				if jsonErr := json.Unmarshal([]byte(line), &hs); jsonErr == nil && hs.PuzzleReady && hs.Port > 0 {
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

func (m *Manager) watchProcessExit(proc *managedProcess, onUnexpected func()) {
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
}

func (m *Manager) drainStream(service, stream string, r io.Reader) {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 32*1024), 512*1024)
	for scanner.Scan() {
		m.logger.Info("child log", "service", service, "stream", stream, "msg", scanner.Text())
	}
}

func (m *Manager) dialGRPC(addr string) (*grpc.ClientConn, error) {
	return grpc.NewClient(
		addr,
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

func (m *Manager) resolvePythonCommand(blockDir, manifestBin, pyModule string) (string, []string) {
	if m.cfg.PythonStandalone != "" {
		if _, err := os.Stat(m.cfg.PythonStandalone); err == nil {
			return m.cfg.PythonStandalone, []string{"-m", pyModule, "--port", "0"}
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
			return c, []string{"-m", pyModule, "--port", "0"}
		}
	}

	if manifestBin != "" {
		return manifestBin, []string{"-m", pyModule, "--port", "0"}
	}

	venvRel := filepath.Join(".venv", "bin", "python")
	if runtime.GOOS == "windows" {
		venvRel = filepath.Join(".venv", "Scripts", "python.exe")
	}

	for _, base := range []string{blockDir, m.cfg.BlocksDir} {
		candidate := filepath.Join(base, venvRel)
		if _, err := os.Stat(candidate); err == nil {
			return candidate, []string{"-m", pyModule, "--port", "0"}
		}
	}

	return "uv", []string{"run", "--project", m.cfg.BlocksDir, "--no-sync", "python", "-m", pyModule, "--port", "0"}
}
