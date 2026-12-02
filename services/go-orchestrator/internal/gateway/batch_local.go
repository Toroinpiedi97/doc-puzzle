package gateway

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"doc-puzzle/internal/config"
	"doc-puzzle/internal/pipeline"
	"doc-puzzle/internal/staging"
)

type batchItem struct {
	Index       int
	Filename    string
	StagingPath string
	FileSHA256  string
	UploadDur   time.Duration
}

type batchItemEvent struct {
	Index        int                    `json:"index"`
	Filename     string                 `json:"filename"`
	JobID        string                 `json:"job_id"`
	Status       JobStatus              `json:"status"`
	SHA256       string                 `json:"sha256,omitempty"`
	Payload      json.RawMessage        `json:"payload,omitempty"`
	Confidence   float32                `json:"confidence,omitempty"`
	Timings      *pipeline.StageTimings `json:"timings,omitempty"`
	ErrorCode    string                 `json:"error_code,omitempty"`
	ErrorMessage string                 `json:"error_message,omitempty"`
	Retryable    bool                   `json:"retryable,omitempty"`
}

type batchSummaryEvent struct {
	Total      int     `json:"total"`
	Succeeded  int     `json:"succeeded"`
	Failed     int     `json:"failed"`
	DurationMs float64 `json:"duration_ms"`
}

// handleExtractBatch accepts up to MaxBatchSize files in a single multipart upload,
// processes them concurrently across the worker pool, and streams each completion via SSE.
func (s *Server) handleExtractBatch(w http.ResponseWriter, r *http.Request) {
	batchStart := time.Now()
	maxBatch := s.cfg.MaxBatchSize
	if maxBatch <= 0 {
		maxBatch = 20
	}

	rc := http.NewResponseController(w)
	_ = rc.SetReadDeadline(time.Now().Add(120 * time.Second))

	maxTotalBytes := s.cfg.MaxUploadBytes*int64(maxBatch) + (1024 * 1024)
	r.Body = http.MaxBytesReader(w, r.Body, maxTotalBytes)

	mr, err := r.MultipartReader()
	if err != nil {
		_ = rc.SetReadDeadline(time.Time{})
		writeJSONError(w, http.StatusBadRequest, "INVALID_MULTIPART", "Richiesta multipart/form-data non valida", false)
		return
	}

	var blockName string
	hints := make(map[string]string)
	var items []batchItem

	cleanupAll := func() {
		for _, it := range items {
			_ = staging.SafeRemove(it.StagingPath)
		}
	}

	for {
		part, pErr := mr.NextPart()
		if pErr == io.EOF {
			break
		}
		if pErr != nil {
			_ = rc.SetReadDeadline(time.Time{})
			cleanupAll()
			var maxErr *http.MaxBytesError
			if errors.As(pErr, &maxErr) {
				writeJSONError(w, http.StatusRequestEntityTooLarge, "PAYLOAD_TOO_LARGE", "Batch supera il limite massimo consentito", false)
				return
			}
			writeJSONError(w, http.StatusBadRequest, "INVALID_MULTIPART", "Errore lettura streaming multipart batch", false)
			return
		}

		name := part.FormName()
		switch name {
		case "block_name":
			raw, _ := io.ReadAll(io.LimitReader(part, 1024))
			_ = part.Close()
			blockName = strings.TrimSpace(string(raw))
		case "hints":
			raw, _ := io.ReadAll(io.LimitReader(part, 64*1024))
			_ = part.Close()
			if len(raw) > 0 {
				if jsonErr := json.Unmarshal(raw, &hints); jsonErr != nil {
					_ = rc.SetReadDeadline(time.Time{})
					cleanupAll()
					writeJSONError(w, http.StatusBadRequest, "INVALID_HINTS", "Campo hints JSON non valido", false)
					return
				}
			}
		case "file", "files":
			if len(items) >= maxBatch {
				_ = part.Close()
				_ = rc.SetReadDeadline(time.Time{})
				cleanupAll()
				writeJSONError(w, http.StatusRequestEntityTooLarge, "BATCH_LIMIT_EXCEEDED", fmt.Sprintf("Massimo %d file per batch", maxBatch), false)
				return
			}

			upStart := time.Now()
			fname := part.FileName()
			if fname == "" {
				fname = fmt.Sprintf("file-%d.bin", len(items))
			}
			itemID := uuid.NewString()
			tmpFile, tmpPath, createErr := s.staging.CreateJobTemp(itemID)
			if createErr != nil {
				_ = part.Close()
				_ = rc.SetReadDeadline(time.Time{})
				cleanupAll()
				writeJSONError(w, http.StatusInternalServerError, "STAGING_ERROR", "Errore storage temporaneo", false)
				return
			}

			n, shaHex, copyErr := staging.CopyAndHash(tmpFile, part, s.cfg.MaxUploadBytes+1)
			_ = part.Close()
			closeErr := tmpFile.Close()
			if copyErr != nil || closeErr != nil || n == 0 || n > s.cfg.MaxUploadBytes {
				_ = staging.SafeRemove(tmpPath)
				_ = rc.SetReadDeadline(time.Time{})
				cleanupAll()
				if n > s.cfg.MaxUploadBytes {
					writeJSONError(w, http.StatusRequestEntityTooLarge, "PAYLOAD_TOO_LARGE", "File nel batch supera il limite consentito", false)
					return
				}
				writeJSONError(w, http.StatusBadRequest, "INVALID_FILE", "File vuoto o non leggibile nel batch", false)
				return
			}
			if sealErr := s.staging.SealReadOnly(tmpPath); sealErr != nil {
				_ = staging.SafeRemove(tmpPath)
				_ = rc.SetReadDeadline(time.Time{})
				cleanupAll()
				writeJSONError(w, http.StatusInternalServerError, "STAGING_SEAL_ERROR", "Errore permessi staging", false)
				return
			}

			items = append(items, batchItem{
				Index:       len(items),
				Filename:    fname,
				StagingPath: tmpPath,
				FileSHA256:  shaHex,
				UploadDur:   time.Since(upStart),
			})
		default:
			_ = part.Close()
		}
	}

	_ = rc.SetReadDeadline(time.Time{})
	_ = rc.SetWriteDeadline(time.Time{})

	if blockName == "" {
		cleanupAll()
		writeJSONError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "Campo 'block_name' obbligatorio", false)
		return
	}
	if len(items) == 0 {
		cleanupAll()
		writeJSONError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "Almeno un campo 'file' o 'files' obbligatorio", false)
		return
	}
	if _, exists := s.reg.Get(blockName); !exists {
		cleanupAll()
		writeJSONError(w, http.StatusNotFound, "BLOCK_NOT_FOUND", "Blocco non registrato", false)
		return
	}

	flusher, ok := w.(http.Flusher)
	if !ok {
		cleanupAll()
		writeJSONError(w, http.StatusInternalServerError, "SSE_UNSUPPORTED", "Streaming non supportato", false)
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	flusher.Flush()

	defer cleanupAll()

	noCache := isNoCache(r)
	fanout := s.cfg.MaxConcurrency
	if fanout <= 0 {
		fanout = 4
	}
	if fanout > len(items) {
		fanout = len(items)
	}
	fanSem := make(chan struct{}, fanout)
	eventsCh := make(chan batchItemEvent, len(items))

	var wg sync.WaitGroup
	for _, it := range items {
		it := it
		wg.Add(1)
		go func() {
			defer wg.Done()
			select {
			case fanSem <- struct{}{}:
				defer func() { <-fanSem }()
			case <-r.Context().Done():
				return
			}

			jobID := uuid.NewString()
			res, execErr := s.runner.Execute(r.Context(), pipeline.JobInput{
				JobID:      jobID,
				FileURI:    staging.FileURI(it.StagingPath),
				FileSHA256: it.FileSHA256,
				BlockName:  blockName,
				Hints:      hints,
				NoCache:    noCache,
			})
			_ = staging.SafeRemove(it.StagingPath)

			if execErr != nil {
				code, msg, retryable := sanitizeError(execErr)
				eventsCh <- batchItemEvent{
					Index:        it.Index,
					Filename:     it.Filename,
					JobID:        jobID,
					Status:       StatusFailed,
					ErrorCode:    code,
					ErrorMessage: msg,
					Retryable:    retryable,
				}
				return
			}

			res.Timings.UploadMs = float64(it.UploadDur.Microseconds()) / 1000.0
			timings := res.Timings
			eventsCh <- batchItemEvent{
				Index:      it.Index,
				Filename:   it.Filename,
				JobID:      jobID,
				Status:     StatusCompleted,
				SHA256:     res.SHA256,
				Payload:    json.RawMessage(res.JSONOutput),
				Confidence: res.Confidence,
				Timings:    &timings,
			}
		}()
	}

	go func() {
		wg.Wait()
		close(eventsCh)
	}()

	succeeded := 0
	failed := 0
	for ev := range eventsCh {
		if ev.Status == StatusCompleted {
			succeeded++
		} else {
			failed++
		}
		raw, _ := json.Marshal(ev)
		if _, err := fmt.Fprintf(w, "event: batch_item\ndata: %s\n\n", raw); err != nil {
			return
		}
		flusher.Flush()
	}

	summary := batchSummaryEvent{
		Total:      len(items),
		Succeeded:  succeeded,
		Failed:     failed,
		DurationMs: float64(time.Since(batchStart).Microseconds()) / 1000.0,
	}
	rawSum, _ := json.Marshal(summary)
	_, _ = fmt.Fprintf(w, "event: batch_summary\ndata: %s\n\n", rawSum)
	flusher.Flush()
}

type localExtractRequest struct {
	BlockName string            `json:"block_name"`
	FilePath  string            `json:"file_path"`
	Hints     map[string]string `json:"hints,omitempty"`
}

// handleExtractLocal is strictly opt-in for --mode sidecar + --allow-local-roots.
// Avoids HTTP multipart upload overhead on desktop apps while preventing TOCTOU via read-only staging copy.
func (s *Server) handleExtractLocal(w http.ResponseWriter, r *http.Request) {
	if s.cfg.Mode != config.ModeSidecar || len(s.cfg.AllowLocalRoots) == 0 {
		writeJSONError(w, http.StatusNotFound, "LOCAL_FAST_PATH_DISABLED", "Endpoint locale abilitato solo in modalità sidecar con --allow-local-roots", false)
		return
	}

	releaseQueue, ok := s.runner.TryAcquireQueue()
	if !ok {
		w.Header().Set("Retry-After", "2")
		writeJSONError(w, http.StatusServiceUnavailable, "QUEUE_FULL", "Coda di elaborazione piena, riprovare tra poco", true)
		return
	}
	defer releaseQueue()

	var req localExtractRequest
	if err := json.NewDecoder(io.LimitReader(r.Body, 64*1024)).Decode(&req); err != nil {
		writeJSONError(w, http.StatusBadRequest, "INVALID_JSON", "Payload JSON non valido", false)
		return
	}
	req.BlockName = strings.TrimSpace(req.BlockName)
	req.FilePath = strings.TrimSpace(req.FilePath)
	if req.BlockName == "" || req.FilePath == "" {
		writeJSONError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "Campi 'block_name' e 'file_path' obbligatori", false)
		return
	}

	resolvedPath, err := filepath.EvalSymlinks(req.FilePath)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, "FILE_NOT_FOUND", "File locale non trovato o inaccessibile", false)
		return
	}
	resolvedPath, err = filepath.Abs(resolvedPath)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, "INVALID_PATH", "Percorso file non valido", false)
		return
	}

	if !isWithinAllowedRoots(resolvedPath, s.cfg.AllowLocalRoots) {
		writeJSONError(w, http.StatusForbidden, "FORBIDDEN_LOCAL_PATH", "Percorso file esterno alle directory consentite", false)
		return
	}

	srcFile, err := os.Open(resolvedPath)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, "FILE_OPEN_FAILED", "Impossibile aprire il file locale", false)
		return
	}
	info, statErr := srcFile.Stat()
	if statErr != nil || info.IsDir() {
		_ = srcFile.Close()
		writeJSONError(w, http.StatusBadRequest, "INVALID_FILE", "Il percorso non punta a un file regolare", false)
		return
	}
	if info.Size() == 0 {
		_ = srcFile.Close()
		writeJSONError(w, http.StatusBadRequest, "EMPTY_FILE", "File vuoto", false)
		return
	}
	if info.Size() > s.cfg.MaxUploadBytes {
		_ = srcFile.Close()
		writeJSONError(w, http.StatusRequestEntityTooLarge, "PAYLOAD_TOO_LARGE", "File supera il limite massimo consentito", false)
		return
	}

	copyStart := time.Now()
	jobID := uuid.NewString()
	tmpFile, stagingPath, createErr := s.staging.CreateJobTemp(jobID)
	if createErr != nil {
		_ = srcFile.Close()
		writeJSONError(w, http.StatusInternalServerError, "STAGING_ERROR", "Errore storage temporaneo", false)
		return
	}

	n, shaHex, copyErr := staging.CopyAndHash(tmpFile, srcFile, s.cfg.MaxUploadBytes+1)
	_ = srcFile.Close()
	closeErr := tmpFile.Close()
	if copyErr != nil || closeErr != nil || n == 0 || n > s.cfg.MaxUploadBytes {
		_ = staging.SafeRemove(stagingPath)
		writeJSONError(w, http.StatusInternalServerError, "STAGING_WRITE_ERROR", "Errore copia file locale in staging", false)
		return
	}
	if sealErr := s.staging.SealReadOnly(stagingPath); sealErr != nil {
		_ = staging.SafeRemove(stagingPath)
		writeJSONError(w, http.StatusInternalServerError, "STAGING_SEAL_ERROR", "Errore permessi staging", false)
		return
	}
	copyDur := time.Since(copyStart)
	s.runner.Metrics().ObserveUpload(copyDur)
	defer func() { _ = staging.SafeRemove(stagingPath) }()

	res, execErr := s.runner.ExecuteWithQueueSlot(r.Context(), pipeline.JobInput{
		JobID:      jobID,
		FileURI:    staging.FileURI(stagingPath),
		FileSHA256: shaHex,
		BlockName:  req.BlockName,
		Hints:      req.Hints,
		NoCache:    isNoCache(r),
	}, nil)
	if execErr != nil {
		if r.Context().Err() != nil {
			return
		}
		httpCode := pipeline.HTTPStatus(execErr)
		code, msg, retryable := sanitizeError(execErr)
		if httpCode == http.StatusServiceUnavailable {
			w.Header().Set("Retry-After", "2")
		}
		writeJSONError(w, httpCode, code, msg, retryable)
		return
	}

	res.Timings.UploadMs = float64(copyDur.Microseconds()) / 1000.0
	w.Header().Set("Server-Timing", formatServerTiming(res.Timings))

	writeJSON(w, http.StatusOK, map[string]any{
		"job_id":     res.JobID,
		"block_name": req.BlockName,
		"sha256":     res.SHA256,
		"mime":       res.MIME,
		"payload":    json.RawMessage(res.JSONOutput),
		"confidence": res.Confidence,
		"timings":    res.Timings,
	})
}

func isWithinAllowedRoots(canonicalTarget string, roots []string) bool {
	for _, root := range roots {
		cleanRoot := strings.TrimSpace(root)
		if cleanRoot == "" {
			continue
		}
		evalRoot, err := filepath.EvalSymlinks(cleanRoot)
		if err != nil {
			continue
		}
		absRoot, err := filepath.Abs(evalRoot)
		if err != nil {
			continue
		}
		rel, err := filepath.Rel(absRoot, canonicalTarget)
		if err != nil {
			continue
		}
		if rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) && !filepath.IsAbs(rel) {
			return true
		}
	}
	return false
}
