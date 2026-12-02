package pipeline

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"google.golang.org/grpc/metadata"

	pb "doc-puzzle/gen/puzzle/v1"
	"doc-puzzle/internal/config"
	"doc-puzzle/internal/registry"
)

type Restarter interface {
	RestartBlock(ctx context.Context, name string, expectedEpoch uint64) error
	RestartIngest(ctx context.Context, expectedEpoch uint64, stagingDir string) error
}

type Runner struct {
	cfg        config.Config
	reg        *registry.Registry
	restarter  Restarter
	quarantine *Quarantine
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
	maxConc := cfg.MaxConcurrency
	if maxConc <= 0 {
		maxConc = 4
	}
	maxQueue := cfg.MaxQueueDepth
	if maxQueue <= 0 {
		maxQueue = 32
	}
	return &Runner{
		cfg:        cfg,
		reg:        reg,
		restarter:  restarter,
		quarantine: NewQuarantine(cfg.QuarantineTTL),
		stagingDir: stagingDir,
		globalSem:  make(chan struct{}, maxConc),
		queueSem:   make(chan struct{}, maxQueue),
		logger:     logger,
	}
}

type JobInput struct {
	JobID     string
	FileURI   string
	BlockName string
	Hints     map[string]string
}

type JobResult struct {
	JobID      string
	SHA256     string
	MIME       string
	JSONOutput string
	Confidence float32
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
// JobTimeout starts strictly after acquiring the global concurrency slot.
func (r *Runner) ExecuteWithQueueSlot(ctx context.Context, in JobInput, onStart func()) (*JobResult, error) {
	// 1. Validate block exists before acquiring heavy resources
	blockEntry, exists := r.reg.Get(in.BlockName)
	if !exists {
		return nil, &PipelineError{
			Stage:     "routing",
			Kind:      pb.ErrorKind_ERROR_KIND_INVALID_FILE,
			Code:      "BLOCK_NOT_FOUND",
			Message:   fmt.Sprintf("Blocco '%s' non registrato", in.BlockName),
			Retryable: false,
		}
	}

	// 2. Global concurrency slot
	select {
	case r.globalSem <- struct{}{}:
		defer func() { <-r.globalSem }()
	case <-ctx.Done():
		return nil, r.mapContextErr("queue", ctx.Err())
	}

	if onStart != nil {
		onStart()
	}

	// 3. Start JobTimeout AFTER acquiring concurrency slot (respecting parent cancel/deadline)
	execCtx := ctx
	var cancelExec context.CancelFunc
	if r.cfg.JobTimeout > 0 {
		execCtx, cancelExec = context.WithTimeout(ctx, r.cfg.JobTimeout)
		defer cancelExec()
	}

	// 4. Stage 1: Rust Ingest (max 1 attempt if DeadlineExceeded)
	inspectResp, err := r.runIngest(execCtx, in)
	if err != nil {
		return nil, err
	}

	// 5. MIME compatibility check against block manifest
	if !blockEntry.SupportsMime(inspectResp.DetectedMime) {
		return nil, &PipelineError{
			Stage:     "routing",
			Kind:      pb.ErrorKind_ERROR_KIND_INVALID_FILE,
			Code:      "BLOCK_UNSUPPORTED_MIME",
			Message:   fmt.Sprintf("Il blocco '%s' non supporta il tipo MIME %s", in.BlockName, inspectResp.DetectedMime),
			Retryable: false,
		}
	}

	// 6. Quarantine check for poison pill documents
	if r.quarantine.IsQuarantined(in.BlockName, inspectResp.Sha256) {
		return nil, &PipelineError{
			Stage:     "quarantine",
			Kind:      pb.ErrorKind_ERROR_KIND_INVALID_FILE,
			Code:      "DOCUMENT_QUARANTINED",
			Message:   "Documento in quarantena temporanea dopo crash ripetuti del worker",
			Retryable: false,
		}
	}

	// 7. Acquire per-block semaphore BEFORE starting block timeout
	blockSem := blockEntry.Semaphore()
	select {
	case blockSem <- struct{}{}:
		defer func() { <-blockSem }()
	case <-execCtx.Done():
		return nil, r.mapContextErr("block_queue", execCtx.Err())
	}

	// 8. Stage 2: Python Extraction Block with atomic epoch lookup & crash/timeout recovery
	extractResp, err := r.runBlock(execCtx, in, blockEntry, inspectResp)
	if err != nil {
		return nil, err
	}

	r.logger.Info("job completato", "job_id", in.JobID, "sha256", inspectResp.Sha256, "block", in.BlockName)

	return &JobResult{
		JobID:      in.JobID,
		SHA256:     inspectResp.Sha256,
		MIME:       inspectResp.DetectedMime,
		JSONOutput: extractResp.PayloadJson,
		Confidence: extractResp.Confidence,
	}, nil
}

func (r *Runner) runIngest(ctx context.Context, in JobInput) (*pb.InspectAndPrepareResponse, error) {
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
			JobId:        in.JobID,
			FileUri:      in.FileURI,
			MaxBytes:     uint64(r.cfg.MaxUploadBytes),
			MaxPages:     r.cfg.MaxPages,
			MaxPixels:    r.cfg.MaxPixels,
			MaxTextBytes: r.cfg.MaxTextBytes,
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
			// Restart hung rust-ingest and do NOT retry hostile PDF parsing repeatedly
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

func (r *Runner) runBlock(
	ctx context.Context,
	in JobInput,
	blockEntry *registry.BlockEntry,
	inspectResp *pb.InspectAndPrepareResponse,
) (*pb.ExtractResponse, error) {
	blockTimeout := r.cfg.BlockTimeout
	if blockTimeout <= 0 {
		blockTimeout = 45 * time.Second
	}

	crashedAttempts := 0
	for attempt := 0; attempt < 2; attempt++ {
		worker := blockEntry.Active()
		if worker == nil {
			if err := sleepCtx(ctx, 200*time.Millisecond); err != nil {
				return nil, r.mapContextErr("extract", err)
			}
			worker = blockEntry.Active()
			if worker == nil {
				return nil, &PipelineError{
					Stage:     "extract",
					Kind:      pb.ErrorKind_ERROR_KIND_TRANSIENT,
					Code:      "BLOCK_UNAVAILABLE",
					Message:   "Worker del blocco temporaneamente non disponibile",
					Retryable: true,
				}
			}
		}

		callCtx, cancel := context.WithTimeout(r.withInternalAuth(ctx), blockTimeout)
		resp, rpcErr := worker.Client.Extract(callCtx, &pb.ExtractRequest{
			JobId:            in.JobID,
			FileUri:          in.FileURI,
			DetectedMime:     inspectResp.DetectedMime,
			PreExtractedText: inspectResp.ExtractedText,
			Hints:            in.Hints,
		})
		cancel()

		if rpcErr == nil {
			if resp.Error != nil {
				pe := FromDomainError("extract", resp.Error)
				if !pe.Retryable || attempt == 1 {
					return nil, pe
				}
				if err := sleepCtx(ctx, 200*time.Millisecond); err != nil {
					return nil, r.mapContextErr("extract", err)
				}
				continue
			}
			return resp, nil
		}

		if ctx.Err() != nil {
			return nil, r.mapContextErr("extract", ctx.Err())
		}

		pe := ClassifyGRPCError("extract", rpcErr)

		if IsDeadlineExceeded(rpcErr) {
			// Only restart if this exact worker epoch timed out while actively running
			if r.restarter != nil {
				_ = r.restarter.RestartBlock(ctx, in.BlockName, worker.Epoch)
			}
			return nil, &PipelineError{
				Stage:     "extract",
				Kind:      pb.ErrorKind_ERROR_KIND_TRANSIENT,
				Code:      "JOB_TIMEOUT",
				Message:   "Timeout elaborazione del blocco di estrazione",
				Retryable: true,
				Err:       rpcErr,
			}
		}

		if IsUnavailable(rpcErr) {
			crashedAttempts++
			if crashedAttempts >= 2 {
				r.quarantine.Mark(in.BlockName, inspectResp.Sha256)
				return nil, &PipelineError{
					Stage:     "extract",
					Kind:      pb.ErrorKind_ERROR_KIND_INVALID_FILE,
					Code:      "DOCUMENT_QUARANTINED",
					Message:   "Documento messo in quarantena dopo crash ripetuto del worker",
					Retryable: false,
					Err:       rpcErr,
				}
			}
			if r.restarter != nil {
				_ = r.restarter.RestartBlock(ctx, in.BlockName, worker.Epoch)
			}
			if err := sleepCtx(ctx, 250*time.Millisecond); err != nil {
				return nil, r.mapContextErr("extract", err)
			}
			continue
		}

		return nil, pe
	}

	return nil, &PipelineError{
		Stage:     "extract",
		Kind:      pb.ErrorKind_ERROR_KIND_INTERNAL,
		Code:      "EXTRACT_EXHAUSTED",
		Message:   "Tentativi di estrazione esauriti",
		Retryable: false,
	}
}

func (r *Runner) withInternalAuth(ctx context.Context) context.Context {
	if r.cfg.InternalToken == "" {
		return ctx
	}
	return metadata.AppendToOutgoingContext(ctx, "x-puzzle-internal-token", r.cfg.InternalToken)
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
