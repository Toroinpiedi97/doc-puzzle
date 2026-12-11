package pipeline

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"golang.org/x/sync/singleflight"
	"google.golang.org/grpc/metadata"

	pb "doc-puzzle/gen/puzzle/v1"
	"doc-puzzle/internal/auth"
	"doc-puzzle/internal/cache"
	"doc-puzzle/internal/config"
	"doc-puzzle/internal/metrics"
	"doc-puzzle/internal/registry"
)

type Restarter interface {
	RestartBlockReplica(ctx context.Context, name string, replicaID int, expectedEpoch uint64) error
	RestartIngest(ctx context.Context, expectedEpoch uint64, stagingDir string) error
}

type Waker interface {
	EnsureBlockAwake(ctx context.Context, name string) error
}

type StageTimings struct {
	UploadMs    float64 `json:"upload_ms,omitempty"`
	QueueWaitMs float64 `json:"queue_wait_ms"`
	IngestMs    float64 `json:"ingest_ms"`
	BlockWaitMs float64 `json:"block_wait_ms"`
	ExtractMs   float64 `json:"extract_ms"`
	TotalMs     float64 `json:"total_ms"`
	CacheHit    bool    `json:"cache_hit"`
	Coalesced   bool    `json:"coalesced,omitempty"`
}

func msOf(d time.Duration) float64 {
	return float64(d.Microseconds()) / 1000.0
}

type Runner struct {
	cfg        config.Config
	reg        *registry.Registry
	restarter  Restarter
	quarantine *Quarantine
	cache      *cache.ResultCache
	sf         singleflight.Group
	metrics    *metrics.Collector
	stagingDir string
	globalSem  chan struct{}
	queueSem   chan struct{}
	logger     *slog.Logger
}

func NewRunner(
	cfg config.Config,
	reg *registry.Registry,
	restarter Restarter,
	stagingDir string,
	logger *slog.Logger,
) *Runner {
	return NewRunnerWithMetrics(cfg, reg, restarter, stagingDir, metrics.NewCollector(), logger)
}

func NewRunnerWithMetrics(
	cfg config.Config,
	reg *registry.Registry,
	restarter Restarter,
	stagingDir string,
	mc *metrics.Collector,
	logger *slog.Logger,
) *Runner {
	maxConc := cfg.MaxConcurrency
	if maxConc <= 0 {
		maxConc = 4
	}
	maxQueue := cfg.MaxQueueDepth
	if maxQueue <= 0 {
		maxQueue = 32
	}
	if mc == nil {
		mc = metrics.NewCollector()
	}
	return &Runner{
		cfg:        cfg,
		reg:        reg,
		restarter:  restarter,
		quarantine: NewQuarantine(cfg.QuarantineTTL),
		cache:      cache.NewResultCache(cfg.CacheMaxEntries, cfg.CacheMaxBytes, cfg.CacheTTL),
		metrics:    mc,
		stagingDir: stagingDir,
		globalSem:  make(chan struct{}, maxConc),
		queueSem:   make(chan struct{}, maxQueue),
		logger:     logger,
	}
}

func (r *Runner) Metrics() *metrics.Collector {
	return r.metrics
}

type JobInput struct {
	JobID      string
	FileURI    string
	FileSHA256 string
	BlockName  string
	Hints      map[string]string
	NoCache    bool
}

type JobResult struct {
	JobID      string
	SHA256     string
	MIME       string
	JSONOutput string
	Confidence float32
	Timings    StageTimings
}

// TryAcquireQueue reserves a bounded queue slot before uploading/spawning work.
func (r *Runner) TryAcquireQueue() (func(), bool) {
	select {
	case r.queueSem <- struct{}{}:
		var once sync.Once
		return func() {
			once.Do(func() { <-r.queueSem })
		}, true
	default:
		r.metrics.QueueRejectedTotal.Add(1)
		return nil, false
	}
}

func (r *Runner) Execute(ctx context.Context, in JobInput) (*JobResult, error) {
	releaseQueue, ok := r.TryAcquireQueue()
	if !ok {
		return nil, &PipelineError{
			Stage:     "queue",
			Kind:      pb.ErrorKind_ERROR_KIND_TRANSIENT,
			Code:      "QUEUE_FULL",
			Message:   "Coda di elaborazione piena, riprovare tra poco",
			Retryable: true,
		}
	}
	defer releaseQueue()
	return r.ExecuteWithQueueSlot(ctx, in, nil)
}

// ExecuteWithQueueSlot runs a job whose queue slot was already reserved via TryAcquireQueue.
// Integrates LRU/TTL ResultCache, context-aware singleflight coalescing, worker pool routing,
// and per-stage latency telemetry.
func (r *Runner) ExecuteWithQueueSlot(ctx context.Context, in JobInput, onStart func()) (*JobResult, error) {
	totalStart := time.Now()
	r.metrics.JobsTotal.Add(1)
	r.metrics.InFlight.Add(1)
	defer r.metrics.InFlight.Add(-1)

	blockEntry, exists := r.reg.Get(in.BlockName)
	if !exists {
		r.metrics.JobsFailed.Add(1)
		return nil, &PipelineError{
			Stage:     "routing",
			Kind:      pb.ErrorKind_ERROR_KIND_INVALID_FILE,
			Code:      "BLOCK_NOT_FOUND",
			Message:   fmt.Sprintf("Blocco '%s' non registrato", in.BlockName),
			Retryable: false,
		}
	}

	// Fast-path 1: Result Cache check (if streaming SHA-256 is available and caching is allowed)
	var cacheKey string
	if !in.NoCache && in.FileSHA256 != "" && r.cache.Enabled() {
		cacheKey = cache.Key(in.BlockName, blockEntry.Version(), in.FileSHA256, in.Hints)
		if entry, hit := r.cache.Get(cacheKey); hit {
			r.metrics.CacheHits.Add(1)
			tot := time.Since(totalStart)
			r.metrics.ObserveTotal(tot)
			if onStart != nil {
				onStart()
			}
			return &JobResult{
				JobID:      in.JobID,
				SHA256:     entry.SHA256,
				MIME:       entry.MIME,
				JSONOutput: entry.JSONOutput,
				Confidence: entry.Confidence,
				Timings: StageTimings{
					TotalMs:  msOf(tot),
					CacheHit: true,
				},
			}, nil
		}
		r.metrics.CacheMisses.Add(1)
	}

	// Fast-path 2: Singleflight coalescing for identical concurrent requests
	if cacheKey != "" {
		sfCtx := auth.WithTraceContext(context.Background(), auth.TraceFromContext(ctx))
		resCh := r.sf.DoChan(cacheKey, func() (any, error) {
			// Run detached from a single caller's cancel so one disconnect doesn't abort all coalesced callers.
			return r.executeUncached(sfCtx, in, blockEntry, cacheKey, onStart)
		})

		select {
		case sfRes := <-resCh:
			if sfRes.Err != nil {
				r.metrics.JobsFailed.Add(1)
				return nil, sfRes.Err
			}
			orig := sfRes.Val.(*JobResult)
			copied := *orig
			copied.JobID = in.JobID
			if sfRes.Shared {
				r.metrics.CoalescedTotal.Add(1)
				copied.Timings.Coalesced = true
			}
			tot := time.Since(totalStart)
			copied.Timings.TotalMs = msOf(tot)
			r.metrics.ObserveTotal(tot)
			return &copied, nil
		case <-ctx.Done():
			r.metrics.JobsFailed.Add(1)
			return nil, r.mapContextErr("coalesce", ctx.Err())
		}
	}

	res, err := r.executeUncached(ctx, in, blockEntry, "", onStart)
	if err != nil {
		r.metrics.JobsFailed.Add(1)
		return nil, err
	}
	tot := time.Since(totalStart)
	res.Timings.TotalMs = msOf(tot)
	r.metrics.ObserveTotal(tot)
	return res, nil
}

func (r *Runner) executeUncached(
	ctx context.Context,
	in JobInput,
	blockEntry *registry.BlockEntry,
	cacheKey string,
	onStart func(),
) (*JobResult, error) {
	queueStart := time.Now()
	select {
	case r.globalSem <- struct{}{}:
		defer func() { <-r.globalSem }()
	case <-ctx.Done():
		return nil, r.mapContextErr("queue", ctx.Err())
	}
	queueDur := time.Since(queueStart)
	r.metrics.ObserveQueueWait(queueDur)

	if onStart != nil {
		onStart()
	}

	// Start JobTimeout AFTER acquiring concurrency slot
	execCtx := ctx
	var cancelExec context.CancelFunc
	if r.cfg.JobTimeout > 0 {
		execCtx, cancelExec = context.WithTimeout(ctx, r.cfg.JobTimeout)
		defer cancelExec()
	}

	// Stage 1: Rust Ingest (skips pdf_extract when blockEntry.NeedsText() == false)
	ingestStart := time.Now()
	inspectResp, err := r.runIngest(execCtx, in, !blockEntry.NeedsText())
	if err != nil {
		return nil, err
	}
	ingestDur := time.Since(ingestStart)
	r.metrics.ObserveIngest(ingestDur)

	if !blockEntry.SupportsMime(inspectResp.DetectedMime) {
		return nil, &PipelineError{
			Stage:     "routing",
			Kind:      pb.ErrorKind_ERROR_KIND_INVALID_FILE,
			Code:      "BLOCK_UNSUPPORTED_MIME",
			Message:   fmt.Sprintf("Il blocco '%s' non supporta il tipo MIME %s", in.BlockName, inspectResp.DetectedMime),
			Retryable: false,
		}
	}

	if r.quarantine.IsQuarantined(in.BlockName, inspectResp.Sha256) {
		return nil, &PipelineError{
			Stage:     "quarantine",
			Kind:      pb.ErrorKind_ERROR_KIND_INVALID_FILE,
			Code:      "DOCUMENT_QUARANTINED",
			Message:   "Documento in quarantena temporanea dopo crash ripetuti del worker",
			Retryable: false,
		}
	}

	// Track in-flight usage so the idle reaper never stops an active lazy block.
	blockEntry.BeginInFlight()
	defer blockEntry.EndInFlight()

	// Wake lazy block on demand if currently SLEEPING
	if blockEntry.IsSleeping() {
		if waker, ok := r.restarter.(Waker); ok {
			if wakeErr := waker.EnsureBlockAwake(execCtx, in.BlockName); wakeErr != nil {
				return nil, &PipelineError{
					Stage:     "wake",
					Kind:      pb.ErrorKind_ERROR_KIND_TRANSIENT,
					Code:      "BLOCK_WAKE_FAILED",
					Message:   "Impossibile avviare il blocco on-demand",
					Retryable: true,
					Err:       wakeErr,
				}
			}
		}
	}

	// Stage 2: Execute extraction across the block's multi-replica pool with slot failover on crash/recycle
	extractStart := time.Now()
	extractResp, usedReplicaID, blockWaitDur, err := r.runBlockOnEntry(execCtx, in, blockEntry, inspectResp)
	r.metrics.ObserveBlockWait(blockWaitDur)
	if err != nil {
		return nil, err
	}
	extractDur := time.Since(extractStart)
	r.metrics.ObserveExtract(extractDur)

	// Populate ResultCache on successful extraction
	if cacheKey != "" {
		r.cache.Set(cacheKey, cache.Entry{
			SHA256:     inspectResp.Sha256,
			MIME:       inspectResp.DetectedMime,
			JSONOutput: extractResp.PayloadJson,
			Confidence: extractResp.Confidence,
		})
	} else if !in.NoCache && r.cache.Enabled() && inspectResp.Sha256 != "" {
		k := cache.Key(in.BlockName, blockEntry.Version(), inspectResp.Sha256, in.Hints)
		r.cache.Set(k, cache.Entry{
			SHA256:     inspectResp.Sha256,
			MIME:       inspectResp.DetectedMime,
			JSONOutput: extractResp.PayloadJson,
			Confidence: extractResp.Confidence,
		})
	}

	tc := auth.TraceFromContext(ctx)
	r.logger.Info(
		"job completato",
		"job_id", in.JobID,
		"request_id", tc.RequestID,
		"trace_id", tc.TraceID,
		"sha256", inspectResp.Sha256,
		"block", in.BlockName,
		"replica", usedReplicaID,
		"ingest_ms", msOf(ingestDur),
		"extract_ms", msOf(extractDur),
	)

	return &JobResult{
		JobID:      in.JobID,
		SHA256:     inspectResp.Sha256,
		MIME:       inspectResp.DetectedMime,
		JSONOutput: extractResp.PayloadJson,
		Confidence: extractResp.Confidence,
		Timings: StageTimings{
			QueueWaitMs: msOf(queueDur),
			IngestMs:    msOf(ingestDur),
			BlockWaitMs: msOf(blockWaitDur),
			ExtractMs:   msOf(extractDur),
		},
	}, nil
}

func (r *Runner) runIngest(ctx context.Context, in JobInput, skipText bool) (*pb.InspectAndPrepareResponse, error) {
	ingestTimeout := r.cfg.IngestTimeout
	if ingestTimeout <= 0 {
		ingestTimeout = 10 * time.Second
	}

	var lastErr error
	for attempt := 0; attempt < 2; attempt++ {
		ingest := r.reg.Ingest()
		if ingest == nil {
			return nil, &PipelineError{
				Stage:     "ingest",
				Kind:      pb.ErrorKind_ERROR_KIND_TRANSIENT,
				Code:      "INGEST_UNAVAILABLE",
				Message:   "Servizio rust-ingest non disponibile",
				Retryable: true,
			}
		}

		callCtx, cancel := context.WithTimeout(r.withInternalAuth(ctx), ingestTimeout)
		resp, rpcErr := ingest.Client.InspectAndPrepare(callCtx, &pb.InspectAndPrepareRequest{
			JobId:              in.JobID,
			FileUri:            in.FileURI,
			MaxBytes:           uint64(r.cfg.MaxUploadBytes),
			MaxPages:           r.cfg.MaxPages,
			MaxPixels:          r.cfg.MaxPixels,
			MaxTextBytes:       r.cfg.MaxTextBytes,
			SkipTextExtraction: skipText,
		})
		cancel()

		if rpcErr == nil {
			if resp.Error != nil {
				pe := FromDomainError("ingest", resp.Error)
				lastErr = pe
				if !pe.Retryable || attempt == 1 {
					return nil, pe
				}
				continue
			}
			return resp, nil
		}

		if ctx.Err() != nil {
			return nil, r.mapContextErr("ingest", ctx.Err())
		}

		pe := ClassifyGRPCError("ingest", rpcErr)
		lastErr = pe

		if IsDeadlineExceeded(rpcErr) {
			if r.restarter != nil {
				_ = r.restarter.RestartIngest(ctx, ingest.Epoch, r.stagingDir)
			}
			return nil, pe
		}

		if !pe.Retryable || attempt == 1 {
			return nil, pe
		}

		if err := sleepCtx(ctx, 150*time.Millisecond); err != nil {
			return nil, r.mapContextErr("ingest", err)
		}
	}
	return nil, lastErr
}

func (r *Runner) runBlockOnEntry(
	ctx context.Context,
	in JobInput,
	blockEntry *registry.BlockEntry,
	inspectResp *pb.InspectAndPrepareResponse,
) (*pb.ExtractResponse, int, time.Duration, error) {
	blockTimeout := r.cfg.BlockTimeout
	if blockTimeout <= 0 {
		blockTimeout = 45 * time.Second
	}

	var totalWait time.Duration
	crashedAttempts := 0
	connClosingAttempts := 0
	for attempt := 0; attempt < 4; attempt++ {
		waitStart := time.Now()
		slot, releaseSlot, err := blockEntry.AcquireSlot(ctx)
		totalWait += time.Since(waitStart)
		if err != nil {
			return nil, 0, totalWait, r.mapContextErr("block_queue", err)
		}

		worker := slot.Active()
		for waitStep := 0; worker == nil && waitStep < 40; waitStep++ {
			if err := sleepCtx(ctx, 50*time.Millisecond); err != nil {
				releaseSlot()
				return nil, slot.ReplicaID, totalWait, r.mapContextErr("extract", err)
			}
			worker = slot.Active()
		}
		if worker == nil {
			releaseSlot()
			return nil, slot.ReplicaID, totalWait, &PipelineError{
				Stage:     "extract",
				Kind:      pb.ErrorKind_ERROR_KIND_TRANSIENT,
				Code:      "BLOCK_UNAVAILABLE",
				Message:   "Worker del blocco temporaneamente non disponibile",
				Retryable: true,
			}
		}

		worker.BeginInFlight()
		callCtx, cancel := context.WithTimeout(r.withInternalAuth(ctx), blockTimeout)
		resp, rpcErr := worker.Client.Extract(callCtx, &pb.ExtractRequest{
			JobId:            in.JobID,
			FileUri:          in.FileURI,
			DetectedMime:     inspectResp.DetectedMime,
			PreExtractedText: inspectResp.ExtractedText,
			Hints:            in.Hints,
		})
		cancel()
		worker.EndInFlight(rpcErr == nil)
		replicaID := slot.ReplicaID
		releaseSlot()

		if rpcErr == nil {
			if resp.Error != nil {
				pe := FromDomainError("extract", resp.Error)
				if !pe.Retryable || attempt >= 1 {
					return nil, replicaID, totalWait, pe
				}
				if err := sleepCtx(ctx, 200*time.Millisecond); err != nil {
					return nil, replicaID, totalWait, r.mapContextErr("extract", err)
				}
				continue
			}
			return resp, replicaID, totalWait, nil
		}

		if ctx.Err() != nil {
			return nil, replicaID, totalWait, r.mapContextErr("extract", ctx.Err())
		}

		pe := ClassifyGRPCError("extract", rpcErr)

		if IsDeadlineExceeded(rpcErr) {
			if r.restarter != nil {
				_ = r.restarter.RestartBlockReplica(ctx, in.BlockName, replicaID, worker.Epoch)
			}
			return nil, replicaID, totalWait, &PipelineError{
				Stage:     "extract",
				Kind:      pb.ErrorKind_ERROR_KIND_TRANSIENT,
				Code:      "JOB_TIMEOUT",
				Message:   "Timeout elaborazione del blocco di estrazione",
				Retryable: true,
				Err:       rpcErr,
			}
		}

		if IsConnClosing(rpcErr) {
			connClosingAttempts++
			if connClosingAttempts <= 8 {
				attempt-- // connection swap is not a job failure
				if err := sleepCtx(ctx, 60*time.Millisecond); err != nil {
					return nil, replicaID, totalWait, r.mapContextErr("extract", err)
				}
				continue
			}
		}

		if IsUnavailable(rpcErr) {
			crashedAttempts++
			if crashedAttempts >= 2 {
				r.quarantine.Mark(in.BlockName, inspectResp.Sha256)
				return nil, replicaID, totalWait, &PipelineError{
					Stage:     "extract",
					Kind:      pb.ErrorKind_ERROR_KIND_INVALID_FILE,
					Code:      "DOCUMENT_QUARANTINED",
					Message:   "Documento messo in quarantena dopo crash ripetuto del worker",
					Retryable: false,
					Err:       rpcErr,
				}
			}
			if r.restarter != nil {
				_ = r.restarter.RestartBlockReplica(ctx, in.BlockName, replicaID, worker.Epoch)
			}
			if err := sleepCtx(ctx, 150*time.Millisecond); err != nil {
				return nil, replicaID, totalWait, r.mapContextErr("extract", err)
			}
			continue
		}

		return nil, replicaID, totalWait, pe
	}

	return nil, 0, totalWait, &PipelineError{
		Stage:     "extract",
		Kind:      pb.ErrorKind_ERROR_KIND_TRANSIENT,
		Code:      "EXTRACT_EXHAUSTED",
		Message:   "Tentativi di estrazione esauriti",
		Retryable: true,
	}
}

func (r *Runner) withInternalAuth(ctx context.Context) context.Context {
	pairs := make([]string, 0, 6)
	if r.cfg.InternalToken != "" {
		pairs = append(pairs, "x-puzzle-internal-token", r.cfg.InternalToken)
	}
	tc := auth.TraceFromContext(ctx)
	if tc.Traceparent != "" {
		pairs = append(pairs, "traceparent", tc.Traceparent)
	}
	if tc.RequestID != "" {
		pairs = append(pairs, "x-request-id", tc.RequestID)
	}
	if len(pairs) == 0 {
		return ctx
	}
	return metadata.AppendToOutgoingContext(ctx, pairs...)
}

func (r *Runner) mapContextErr(stage string, err error) *PipelineError {
	if err == context.DeadlineExceeded {
		return &PipelineError{
			Stage:     stage,
			Kind:      pb.ErrorKind_ERROR_KIND_TRANSIENT,
			Code:      "JOB_TIMEOUT",
			Message:   "Tempo massimo del job scaduto",
			Retryable: true,
			Err:       err,
		}
	}
	return &PipelineError{
		Stage:     stage,
		Kind:      pb.ErrorKind_ERROR_KIND_TRANSIENT,
		Code:      "JOB_CANCELED",
		Message:   "Job annullato",
		Retryable: false,
		Err:       err,
	}
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
