package gateway

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"doc-puzzle/internal/auth"
	"doc-puzzle/internal/config"
	"doc-puzzle/internal/pipeline"
	"doc-puzzle/internal/registry"
	"doc-puzzle/internal/staging"
)

//go:embed openapi_v1.yaml
var embeddedOpenAPI []byte

type idempotencyRecord struct {
	jobID     string
	ownerID   string
	expiresAt time.Time
}

type Server struct {
	cfg      config.Config
	reg      *registry.Registry
	runner   *pipeline.Runner
	staging  *staging.Manager
	broker   *EventBroker
	guard    *auth.Guard
	logger   *slog.Logger
	wg       sync.WaitGroup
	idemMu   sync.Mutex
	idemKeys map[string]idempotencyRecord
}

func NewServer(
	cfg config.Config,
	reg *registry.Registry,
	runner *pipeline.Runner,
	stg *staging.Manager,
	guard *auth.Guard,
	logger *slog.Logger,
) *Server {
	return &Server{
		cfg:      cfg,
		reg:      reg,
		runner:   runner,
		staging:  stg,
		broker:   NewEventBroker(cfg.EventTTL),
		guard:    guard,
		logger:   logger,
		idemKeys: make(map[string]idempotencyRecord),
	}
}

func (s *Server) Close() {
	s.wg.Wait()
	s.broker.Close()
}

func (s *Server) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/health/live", s.handleHealthLive)
	mux.HandleFunc("GET /v1/health", s.handleHealth)
	mux.HandleFunc("GET /v1/openapi.yaml", s.handleOpenAPI)
	mux.HandleFunc("GET /v1/blocks", s.handleListBlocks)
	mux.HandleFunc("GET /v1/blocks/{name}/schema", s.handleBlockSchema)
	mux.HandleFunc("POST /v1/extract", s.handleExtractSync)
	mux.HandleFunc("POST /v1/jobs", s.handleCreateJob)
	mux.HandleFunc("GET /v1/jobs/{id}", s.handleGetJob)
	mux.HandleFunc("DELETE /v1/jobs/{id}", s.handleCancelJob)
	mux.HandleFunc("POST /v1/jobs/{id}/ticket", s.handleIssueTicket)
	mux.HandleFunc("GET /v1/jobs/{id}/stream", s.handleJobStreamSSE)
	return s.guard.Middleware(mux)
}

func (s *Server) handleHealthLive(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"status": "ok"})
}

func (s *Server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	ingest := s.reg.Ingest()
	blocks := s.reg.List()
	blockStates := make(map[string]bool, len(blocks))
	allHealthy := ingest != nil
	for _, b := range blocks {
		blockStates[b.Name] = b.Healthy
		if !b.Healthy {
			allHealthy = false
		}
	}
	statusStr := "ok"
	code := http.StatusOK
	if !allHealthy {
		statusStr = "degraded"
		code = http.StatusServiceUnavailable
	}
	writeJSON(w, code, map[string]any{
		"status": statusStr,
		"ingest": ingest != nil,
		"blocks": blockStates,
	})
}

func (s *Server) handleOpenAPI(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/yaml; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(embeddedOpenAPI)
}

func (s *Server) handleListBlocks(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"blocks": s.reg.List(),
	})
}

func (s *Server) handleBlockSchema(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	entry, ok := s.reg.Get(name)
	if !ok {
		writeJSONError(w, http.StatusNotFound, "BLOCK_NOT_FOUND", "Blocco non trovato", false)
		return
	}
	desc := entry.Descriptor()
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(desc.OutputJSONSchema)
}

func (s *Server) handleExtractSync(w http.ResponseWriter, r *http.Request) {
	releaseQueue, ok := s.runner.TryAcquireQueue()
	if !ok {
		w.Header().Set("Retry-After", "2")
		writeJSONError(w, http.StatusServiceUnavailable, "QUEUE_FULL", "Coda di elaborazione piena, riprovare tra poco", true)
		return
	}
	defer releaseQueue()

	rc := http.NewResponseController(w)
	_ = rc.SetReadDeadline(time.Now().Add(60 * time.Second))
	defer func() { _ = rc.SetReadDeadline(time.Time{}) }()

	jobID := uuid.NewString()
	blockName, hints, stagingPath, err := s.readMultipartUpload(w, r, jobID)
	if err != nil {
		writeUploadError(w, err)
		return
	}
	defer func() {
		if remErr := staging.SafeRemove(stagingPath); remErr != nil {
			s.logger.Warn("pulizia staging sync fallita", "err", remErr)
		}
	}()

	res, execErr := s.runner.ExecuteWithQueueSlot(r.Context(), pipeline.JobInput{
		JobID:     jobID,
		FileURI:   staging.FileURI(stagingPath),
		BlockName: blockName,
		Hints:     hints,
	}, nil)
	if execErr != nil {
		if r.Context().Err() != nil {
			return // Client disconnected
		}
		httpCode := pipeline.HTTPStatus(execErr)
		code, msg, retryable := sanitizeError(execErr)
		if httpCode == http.StatusServiceUnavailable {
			w.Header().Set("Retry-After", "2")
		}
		writeJSONError(w, httpCode, code, msg, retryable)
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"job_id":     res.JobID,
		"block_name": blockName,
		"sha256":     res.SHA256,
		"mime":       res.MIME,
		"payload":    json.RawMessage(res.JSONOutput),
		"confidence": res.Confidence,
	})
}

func (s *Server) handleCreateJob(w http.ResponseWriter, r *http.Request) {
	ownerID := auth.OwnerIDFromContext(r.Context())
	idemKey := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	jobID := uuid.NewString()

	if idemKey != "" {
		if existingID, existed := s.reserveIdempotency(ownerID, idemKey, jobID); existed {
			writeJSON(w, http.StatusAccepted, map[string]string{"job_id": existingID})
			return
		}
	}

	releaseIdemOnErr := func() {
		if idemKey != "" {
			s.releaseIdempotency(ownerID, idemKey, jobID)
		}
	}

	releaseQueue, ok := s.runner.TryAcquireQueue()
	if !ok {
		releaseIdemOnErr()
		w.Header().Set("Retry-After", "2")
		writeJSONError(w, http.StatusServiceUnavailable, "QUEUE_FULL", "Coda di elaborazione piena, riprovare tra poco", true)
		return
	}

	rc := http.NewResponseController(w)
	_ = rc.SetReadDeadline(time.Now().Add(60 * time.Second))
	blockName, hints, stagingPath, err := s.readMultipartUpload(w, r, jobID)
	_ = rc.SetReadDeadline(time.Time{})
	if err != nil {
		releaseQueue()
		releaseIdemOnErr()
		writeUploadError(w, err)
		return
	}

	// Execution timeout starts inside Runner after acquiring concurrency slot; cancel is for DELETE /v1/jobs/{id}.
	jobCtx, cancel := context.WithCancel(context.Background())
	s.broker.CreateJob(jobID, ownerID, cancel)
	s.broker.Publish(JobEvent{JobID: jobID, Status: StatusQueued, BlockName: blockName})

	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		defer releaseQueue()
		defer cancel()
		defer func() {
			if remErr := staging.SafeRemove(stagingPath); remErr != nil {
				s.logger.Warn("pulizia staging async fallita", "err", remErr)
			}
		}()

		res, execErr := s.runner.ExecuteWithQueueSlot(jobCtx, pipeline.JobInput{
			JobID:     jobID,
			FileURI:   staging.FileURI(stagingPath),
			BlockName: blockName,
			Hints:     hints,
		}, func() {
			s.broker.Publish(JobEvent{JobID: jobID, Status: StatusProcessing, BlockName: blockName})
		})
		if execErr != nil {
			code, msg, retryable := sanitizeError(execErr)
			status := StatusFailed
			if code == "JOB_CANCELED" {
				status = StatusCanceled
			}
			s.broker.Publish(JobEvent{
				JobID:     jobID,
				Status:    status,
				BlockName: blockName,
				ErrorCode: code,
				ErrorMsg:  msg,
				Retryable: retryable,
			})
			return
		}

		s.broker.Publish(JobEvent{
			JobID:      jobID,
			Status:     StatusCompleted,
			BlockName:  blockName,
			SHA256:     res.SHA256,
			Payload:    json.RawMessage(res.JSONOutput),
			Confidence: res.Confidence,
		})
	}()

	writeJSON(w, http.StatusAccepted, map[string]string{"job_id": jobID})
}

func (s *Server) handleGetJob(w http.ResponseWriter, r *http.Request) {
	jobID := r.PathValue("id")
	ownerID := auth.OwnerIDFromContext(r.Context())
	ev, ok := s.broker.GetSnapshot(jobID, ownerID)
	if !ok {
		writeJSONError(w, http.StatusNotFound, "JOB_NOT_FOUND", "Job non trovato", false)
		return
	}
	writeJSON(w, http.StatusOK, ev)
}

func (s *Server) handleCancelJob(w http.ResponseWriter, r *http.Request) {
	jobID := r.PathValue("id")
	ownerID := auth.OwnerIDFromContext(r.Context())
	exists, alreadyTerminal := s.broker.CancelJob(jobID, ownerID)
	if !exists {
		writeJSONError(w, http.StatusNotFound, "JOB_NOT_FOUND", "Job non trovato", false)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"job_id":           jobID,
		"canceled":         !alreadyTerminal,
		"already_terminal": alreadyTerminal,
	})
}

func (s *Server) handleIssueTicket(w http.ResponseWriter, r *http.Request) {
	jobID := r.PathValue("id")
	ownerID := auth.OwnerIDFromContext(r.Context())
	if !s.broker.ExistsForOwner(jobID, ownerID) {
		writeJSONError(w, http.StatusNotFound, "JOB_NOT_FOUND", "Job non trovato", false)
		return
	}
	ticket, err := s.guard.Tickets().Issue(jobID, ownerID)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, "INTERNAL", "Errore generazione ticket", false)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ticket":     ticket,
		"expires_in": 30,
	})
}

func (s *Server) handleJobStreamSSE(w http.ResponseWriter, r *http.Request) {
	jobID := r.PathValue("id")
	ownerID := auth.OwnerIDFromContext(r.Context())

	var afterSeq uint64
	if raw := r.URL.Query().Get("after"); raw != "" {
		afterSeq, _ = strconv.ParseUint(raw, 10, 64)
	} else if lastID := r.Header.Get("Last-Event-ID"); lastID != "" {
		afterSeq, _ = strconv.ParseUint(lastID, 10, 64)
	}

	past, ch, unsub, ok := s.broker.Subscribe(jobID, ownerID, afterSeq)
	if !ok {
		writeJSONError(w, http.StatusNotFound, "JOB_NOT_FOUND", "Job non trovato", false)
		return
	}
	defer unsub()

	flusher, ok := w.(http.Flusher)
	if !ok {
		writeJSONError(w, http.StatusInternalServerError, "SSE_UNSUPPORTED", "Streaming non supportato", false)
		return
	}

	rc := http.NewResponseController(w)
	_ = rc.SetReadDeadline(time.Time{})
	_ = rc.SetWriteDeadline(time.Time{})

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	flusher.Flush()

	writeEvent := func(ev JobEvent) bool {
		payload, err := json.Marshal(ev)
		if err != nil {
			return false
		}
		_, err = fmt.Fprintf(w, "id: %d\nevent: job_event\ndata: %s\n\n", ev.Seq, payload)
		if err != nil {
			return false
		}
		flusher.Flush()
		return true
	}

	for _, ev := range past {
		if !writeEvent(ev) {
			return
		}
		if ev.Status.IsTerminal() {
			return
		}
	}

	heartbeat := time.NewTicker(15 * time.Second)
	defer heartbeat.Stop()

	for {
		select {
		case ev, open := <-ch:
			if !open {
				return
			}
			if !writeEvent(ev) {
				return
			}
			if ev.Status.IsTerminal() {
				return
			}
		case <-heartbeat.C:
			if _, err := fmt.Fprint(w, ": ping\n\n"); err != nil {
				return
			}
			flusher.Flush()
		case <-r.Context().Done():
			return
		}
	}
}

type uploadError struct {
	status int
	code   string
	msg    string
}

func (e *uploadError) Error() string { return e.msg }

// readMultipartUpload streams the uploaded file directly to a 0400 staging file without double buffering.
func (s *Server) readMultipartUpload(w http.ResponseWriter, r *http.Request, jobID string) (string, map[string]string, string, error) {
	maxBytes := s.cfg.MaxUploadBytes + (512 * 1024) // allowance for multipart headers & form fields
	r.Body = http.MaxBytesReader(w, r.Body, maxBytes)

	mr, err := r.MultipartReader()
	if err != nil {
		return "", nil, "", &uploadError{http.StatusBadRequest, "INVALID_MULTIPART", "Richiesta multipart/form-data non valida"}
	}

	var blockName string
	hints := make(map[string]string)
	var stagingPath string
	var fileSaved bool

	cleanupOnErr := func() {
		if stagingPath != "" {
			_ = staging.SafeRemove(stagingPath)
		}
	}

	for {
		part, err := mr.NextPart()
		if err == io.EOF {
			break
		}
		if err != nil {
			cleanupOnErr()
			var maxErr *http.MaxBytesError
			if errors.As(err, &maxErr) {
				return "", nil, "", &uploadError{http.StatusRequestEntityTooLarge, "PAYLOAD_TOO_LARGE", "File supera il limite massimo consentito"}
			}
			return "", nil, "", &uploadError{http.StatusBadRequest, "INVALID_MULTIPART", "Errore lettura streaming multipart"}
		}

		formName := part.FormName()
		switch formName {
		case "block_name":
			raw, readErr := io.ReadAll(io.LimitReader(part, 1024))
			_ = part.Close()
			if readErr != nil {
				cleanupOnErr()
				return "", nil, "", &uploadError{http.StatusBadRequest, "INVALID_ARGUMENT", "Errore lettura block_name"}
			}
			blockName = strings.TrimSpace(string(raw))
		case "hints":
			raw, readErr := io.ReadAll(io.LimitReader(part, 64*1024))
			_ = part.Close()
			if readErr != nil {
				cleanupOnErr()
				return "", nil, "", &uploadError{http.StatusBadRequest, "INVALID_ARGUMENT", "Errore lettura hints"}
			}
			if len(raw) > 0 {
				if jsonErr := json.Unmarshal(raw, &hints); jsonErr != nil {
					cleanupOnErr()
					return "", nil, "", &uploadError{http.StatusBadRequest, "INVALID_HINTS", "Campo hints JSON non valido"}
				}
			}
		case "file":
			if fileSaved {
				_ = part.Close()
				continue
			}
			tmpFile, tmpPath, createErr := s.staging.CreateJobTemp(jobID)
			if createErr != nil {
				_ = part.Close()
				cleanupOnErr()
				return "", nil, "", &uploadError{http.StatusInternalServerError, "STAGING_ERROR", "Errore storage temporaneo"}
			}
			stagingPath = tmpPath

			n, copyErr := io.Copy(tmpFile, io.LimitReader(part, s.cfg.MaxUploadBytes+1))
			_ = part.Close()
			closeErr := tmpFile.Close()
			if copyErr != nil {
				cleanupOnErr()
				var maxErr *http.MaxBytesError
				if errors.As(copyErr, &maxErr) {
					return "", nil, "", &uploadError{http.StatusRequestEntityTooLarge, "PAYLOAD_TOO_LARGE", "File supera il limite massimo consentito"}
				}
				return "", nil, "", &uploadError{http.StatusInternalServerError, "STAGING_WRITE_ERROR", "Errore scrittura file in staging"}
			}
			if closeErr != nil {
				cleanupOnErr()
				return "", nil, "", &uploadError{http.StatusInternalServerError, "STAGING_CLOSE_ERROR", "Errore chiusura file in staging"}
			}
			if n == 0 {
				cleanupOnErr()
				return "", nil, "", &uploadError{http.StatusBadRequest, "EMPTY_FILE", "File vuoto"}
			}
			if n > s.cfg.MaxUploadBytes {
				cleanupOnErr()
				return "", nil, "", &uploadError{http.StatusRequestEntityTooLarge, "PAYLOAD_TOO_LARGE", "File supera il limite massimo consentito"}
			}
			if sealErr := s.staging.SealReadOnly(stagingPath); sealErr != nil {
				cleanupOnErr()
				return "", nil, "", &uploadError{http.StatusInternalServerError, "STAGING_SEAL_ERROR", "Errore permessi file in staging"}
			}
			fileSaved = true
		default:
			_ = part.Close()
		}
	}

	if blockName == "" {
		cleanupOnErr()
		return "", nil, "", &uploadError{http.StatusBadRequest, "INVALID_ARGUMENT", "Campo 'block_name' obbligatorio"}
	}
	if !fileSaved {
		cleanupOnErr()
		return "", nil, "", &uploadError{http.StatusBadRequest, "INVALID_ARGUMENT", "Campo 'file' mancante"}
	}

	return blockName, hints, stagingPath, nil
}

func (s *Server) reserveIdempotency(ownerID, key, jobID string) (string, bool) {
	k := ownerID + ":" + key
	now := time.Now()
	s.idemMu.Lock()
	defer s.idemMu.Unlock()
	for ek, ev := range s.idemKeys {
		if now.After(ev.expiresAt) {
			delete(s.idemKeys, ek)
		}
	}
	if rec, ok := s.idemKeys[k]; ok {
		return rec.jobID, true
	}
	s.idemKeys[k] = idempotencyRecord{
		jobID:     jobID,
		ownerID:   ownerID,
		expiresAt: now.Add(10 * time.Minute),
	}
	return jobID, false
}

func (s *Server) releaseIdempotency(ownerID, key, jobID string) {
	k := ownerID + ":" + key
	s.idemMu.Lock()
	if rec, ok := s.idemKeys[k]; ok && rec.jobID == jobID {
		delete(s.idemKeys, k)
	}
	s.idemMu.Unlock()
}

func sanitizeError(err error) (string, string, bool) {
	var pe *pipeline.PipelineError
	if errors.As(err, &pe) {
		return pe.Code, pe.Message, pe.Retryable
	}
	return "INTERNAL", "Errore interno di elaborazione", false
}

func writeUploadError(w http.ResponseWriter, err error) {
	var ue *uploadError
	if errors.As(err, &ue) {
		writeJSONError(w, ue.status, ue.code, ue.msg, false)
		return
	}
	writeJSONError(w, http.StatusBadRequest, "UPLOAD_ERROR", "Errore upload", false)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeJSONError(w http.ResponseWriter, status int, code, msg string, retryable bool) {
	writeJSON(w, status, map[string]any{
		"error_code":    code,
		"error_message": msg,
		"retryable":     retryable,
	})
}
