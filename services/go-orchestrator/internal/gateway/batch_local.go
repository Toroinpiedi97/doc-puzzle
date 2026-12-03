package gateway

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"doc-puzzle/internal/auth"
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

// handleExtractBatch accepts up to MaxBatchSize files and MaxBatchBytes total,
// enables HTTP/1.1 FullDuplex pipelining, enforces per-file rate/quota limits, isolates per-part
// oversize errors, and streams each result incrementally via SSE.
func (s *Server) handleExtractBatch(w http.ResponseWriter, r *http.Request) {
	batchStart := time.Now()
	maxFiles := s.cfg.MaxBatchSize
	if maxFiles <= 0 {
		maxFiles = 20
	}
	maxBatchBytes := s.cfg.MaxBatchBytes
	if maxBatchBytes <= 0 {
		maxBatchBytes = s.cfg.MaxUploadBytes*int64(maxFiles) + (1024 * 1024)
	}

	rc := http.NewResponseController(w)
	_ = rc.EnableFullDuplex()
	_ = rc.SetReadDeadline(time.Now().Add(120 * time.Second))

	mr, err := r.MultipartReader()
	if err != nil {
		_ = rc.SetReadDeadline(time.Time{})
		writeJSONError(w, http.StatusBadRequest, "INVALID_MULTIPART", "Richiesta multipart/form-data non valida", false)
		return
	}

	ownerID := auth.OwnerIDFromContext(r.Context())
	limiter := s.guard.Limiter()
	noCache := isNoCache(r)

	fanout := s.cfg.MaxConcurrency
	if fanout <= 0 {
		fanout = 4
	}
	fanSem := make(chan struct{}, fanout)

	var (
		blockName     string
		hints         = make(map[string]string)
		bufferedItems []batchItem
		bufferedFails []batchItemEvent
		sseStarted    bool
		flusher       http.Flusher
		eventsCh      chan batchItemEvent
		writerDone    chan struct{}
		wg            sync.WaitGroup
		totalFiles    int
		totalBytes    int64
	)

	cleanupBuffered := func() {
		for _, it := range bufferedItems {
			_ = staging.SafeRemove(it.StagingPath)
		}
	}

	startSSE := func() bool {
		if sseStarted {
			return true
		}
		if _, exists := s.reg.Get(blockName); !exists {
			return false
		}
		f, ok := w.(http.Flusher)
		if !ok {
			return false
		}
		flusher = f
		_ = rc.SetWriteDeadline(time.Time{})
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("Connection", "keep-alive")
		w.Header().Set("X-Accel-Buffering", "no")
		w.WriteHeader(http.StatusOK)
		flusher.Flush()
		sseStarted = true

		eventsCh = make(chan batchItemEvent, maxFiles*2)
		writerDone = make(chan struct{})
		return true
	}

	var succeeded, failed int
	launchSSEWriter := func() {
		go func() {
			defer close(writerDone)
			for ev := range eventsCh {
				if ev.Status == StatusCompleted {
					succeeded++
				} else {
					failed++
				}
				raw, _ := json.Marshal(ev)
				if _, wErr := fmt.Fprintf(w, "event: batch_item\ndata: %s\n\n", raw); wErr != nil {
					return
				}
				flusher.Flush()
			}
		}()
	}

	emitOrBufferEvent := func(ev batchItemEvent) {
		if sseStarted {
			eventsCh <- ev
		} else {
			bufferedFails = append(bufferedFails, ev)
		}
	}

	dispatchItem := func(it batchItem) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { _ = staging.SafeRemove(it.StagingPath) }()

			jobID := uuid.NewString()
			if limiter != nil {
				if allowed, retrySec := limiter.AllowN(ownerID, 1); !allowed {
					eventsCh <- batchItemEvent{
						Index:        it.Index,
						Filename:     it.Filename,
						JobID:        jobID,
						Status:       StatusFailed,
						ErrorCode:    "RATE_LIMITED",
						ErrorMessage: fmt.Sprintf("Limite per token superato (riprovare tra %ds)", retrySec),
						Retryable:    true,
					}
					return
				}
			}

			var releaseOwner = func() {}
			if limiter != nil {
				for {
					rel, okOwner := limiter.AcquireInFlight(ownerID)
					if okOwner {
						releaseOwner = rel
						break
					}
					select {
					case <-time.After(25 * time.Millisecond):
					case <-r.Context().Done():
						return
					}
				}
			}
			defer releaseOwner()

			select {
			case fanSem <- struct{}{}:
				defer func() { <-fanSem }()
			case <-r.Context().Done():
				return
			}

			res, execErr := s.runner.Execute(r.Context(), pipeline.JobInput{
				JobID:      jobID,
				FileURI:    staging.FileURI(it.StagingPath),
				FileSHA256: it.FileSHA256,
				BlockName:  blockName,
				Hints:      hints,
				NoCache:    noCache,
			})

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

	for {
		part, pErr := mr.NextPart()
		if pErr == io.EOF {
			break
		}
		if pErr != nil {
			_ = rc.SetReadDeadline(time.Time{})
			cleanupBuffered()
			if sseStarted {
				emitOrBufferEvent(batchItemEvent{
					Index:        totalFiles,
					Filename:     "",
					JobID:        uuid.NewString(),
					Status:       StatusFailed,
					ErrorCode:    "INVALID_MULTIPART",
					ErrorMessage: "Stream multipart interrotto o non valido",
					Retryable:    false,
				})
				break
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
			if blockName != "" && len(bufferedItems) == 0 && len(bufferedFails) == 0 {
				if _, exists := s.reg.Get(blockName); exists && startSSE() {
					launchSSEWriter()
				}
			}
		case "hints":
			raw, _ := io.ReadAll(io.LimitReader(part, 64*1024))
			_ = part.Close()
			if len(raw) > 0 {
				if jsonErr := json.Unmarshal(raw, &hints); jsonErr != nil {
					_ = rc.SetReadDeadline(time.Time{})
					cleanupBuffered()
					if !sseStarted {
						writeJSONError(w, http.StatusBadRequest, "INVALID_HINTS", "Campo hints JSON non valido", false)
						return
					}
				}
			}
		case "file", "files":
			if totalFiles >= maxFiles {
				_ = part.Close()
				_ = rc.SetReadDeadline(time.Time{})
				if !sseStarted {
					cleanupBuffered()
					writeJSONError(w, http.StatusRequestEntityTooLarge, "BATCH_LIMIT_EXCEEDED", fmt.Sprintf("Massimo %d file per batch", maxFiles), false)
					return
				}
				// Ignore trailing parts past maxFiles after SSE started, or break safely
				emitOrBufferEvent(batchItemEvent{
					Index:        totalFiles,
					Filename:     part.FileName(),
					JobID:        uuid.NewString(),
					Status:       StatusFailed,
					ErrorCode:    "BATCH_LIMIT_EXCEEDED",
					ErrorMessage: fmt.Sprintf("Massimo %d file per batch", maxFiles),
					Retryable:    false,
				})
				totalFiles++
				goto finishLoop
			}

			itemIdx := totalFiles
			totalFiles++
			upStart := time.Now()
			fname := part.FileName()
			if fname == "" {
				fname = fmt.Sprintf("file-%d.bin", itemIdx)
			}

			remBatch := maxBatchBytes - totalBytes
			if remBatch <= 0 {
				_ = part.Close()
				if !sseStarted {
					cleanupBuffered()
					writeJSONError(w, http.StatusRequestEntityTooLarge, "BATCH_BYTES_EXCEEDED", "Dimensione totale batch superata", false)
					return
				}
				emitOrBufferEvent(batchItemEvent{
					Index:        itemIdx,
					Filename:     fname,
					JobID:        uuid.NewString(),
					Status:       StatusFailed,
					ErrorCode:    "BATCH_BYTES_EXCEEDED",
					ErrorMessage: "Dimensione totale batch superata",
					Retryable:    false,
				})
				goto finishLoop
			}

			itemID := uuid.NewString()
			tmpFile, tmpPath, createErr := s.staging.CreateJobTemp(itemID)
			if createErr != nil {
				_ = part.Close()
				emitOrBufferEvent(batchItemEvent{
					Index:        itemIdx,
					Filename:     fname,
					JobID:        itemID,
					Status:       StatusFailed,
					ErrorCode:    "STAGING_ERROR",
					ErrorMessage: "Errore storage temporaneo",
					Retryable:    false,
				})
				continue
			}

			readLimit := min(s.cfg.MaxUploadBytes, remBatch) + 1
			n, shaHex, copyErr := staging.CopyAndHash(tmpFile, part, readLimit)
			closeErr := tmpFile.Close()
			totalBytes += n

			if n > s.cfg.MaxUploadBytes {
				_ = staging.SafeRemove(tmpPath)
				// Drain remainder of this oversized part up to a bounded cap so subsequent parts remain readable.
				drainCap := min(s.cfg.MaxUploadBytes*2, maxBatchBytes-totalBytes)
				if drainCap < 0 {
					drainCap = 0
				}
				drained, _ := io.Copy(io.Discard, io.LimitReader(part, drainCap+1))
				_ = part.Close()
				totalBytes += drained

				emitOrBufferEvent(batchItemEvent{
					Index:        itemIdx,
					Filename:     fname,
					JobID:        itemID,
					Status:       StatusFailed,
					ErrorCode:    "PAYLOAD_TOO_LARGE",
					ErrorMessage: "File nel batch supera il limite massimo consentito",
					Retryable:    false,
				})
				if drained > drainCap || totalBytes > maxBatchBytes {
					goto finishLoop
				}
				continue
			}

			_ = part.Close()

			if totalBytes > maxBatchBytes {
				_ = staging.SafeRemove(tmpPath)
				emitOrBufferEvent(batchItemEvent{
					Index:        itemIdx,
					Filename:     fname,
					JobID:        itemID,
					Status:       StatusFailed,
					ErrorCode:    "BATCH_BYTES_EXCEEDED",
					ErrorMessage: "Dimensione totale batch superata",
					Retryable:    false,
				})
				goto finishLoop
			}

			if copyErr != nil || closeErr != nil || n == 0 {
				_ = staging.SafeRemove(tmpPath)
				emitOrBufferEvent(batchItemEvent{
					Index:        itemIdx,
					Filename:     fname,
					JobID:        itemID,
					Status:       StatusFailed,
					ErrorCode:    "INVALID_FILE",
					ErrorMessage: "File vuoto o non leggibile nel batch",
					Retryable:    false,
				})
				continue
			}

			if sealErr := s.staging.SealReadOnly(tmpPath); sealErr != nil {
				_ = staging.SafeRemove(tmpPath)
				emitOrBufferEvent(batchItemEvent{
					Index:        itemIdx,
					Filename:     fname,
					JobID:        itemID,
					Status:       StatusFailed,
					ErrorCode:    "STAGING_SEAL_ERROR",
					ErrorMessage: "Errore permessi staging",
					Retryable:    false,
				})
				continue
			}

			item := batchItem{
				Index:       itemIdx,
				Filename:    fname,
				StagingPath: tmpPath,
				FileSHA256:  shaHex,
				UploadDur:   time.Since(upStart),
			}
			if sseStarted {
				dispatchItem(item)
			} else {
				bufferedItems = append(bufferedItems, item)
			}
		default:
			_ = part.Close()
		}
	}

finishLoop:
	_ = rc.SetReadDeadline(time.Time{})

	if !sseStarted {
		if blockName == "" {
			cleanupBuffered()
			writeJSONError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "Campo 'block_name' obbligatorio", false)
			return
		}
		if totalFiles == 0 {
			cleanupBuffered()
			writeJSONError(w, http.StatusBadRequest, "INVALID_ARGUMENT", "Almeno un campo 'file' o 'files' obbligatorio", false)
			return
		}
		if _, exists := s.reg.Get(blockName); !exists {
			cleanupBuffered()
			writeJSONError(w, http.StatusNotFound, "BLOCK_NOT_FOUND", "Blocco non registrato", false)
			return
		}
		if !startSSE() {
			cleanupBuffered()
			writeJSONError(w, http.StatusInternalServerError, "SSE_UNSUPPORTED", "Streaming non supportato", false)
			return
		}
		launchSSEWriter()
		for _, failEv := range bufferedFails {
			eventsCh <- failEv
		}
		for _, it := range bufferedItems {
			dispatchItem(it)
		}
	}

	wg.Wait()
	close(eventsCh)
	<-writerDone

	summary := batchSummaryEvent{
		Total:      totalFiles,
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

	ownerID := auth.OwnerIDFromContext(r.Context())
	releaseOwner, okOwner := s.acquireOwnerInFlight(w, ownerID)
	if !okOwner {
		return
	}
	defer releaseOwner()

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
