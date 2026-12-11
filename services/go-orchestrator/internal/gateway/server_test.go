package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"

	pb "doc-puzzle/gen/puzzle/v1"
	"doc-puzzle/internal/auth"
	"doc-puzzle/internal/config"
	"doc-puzzle/internal/pipeline"
	"doc-puzzle/internal/registry"
	"doc-puzzle/internal/staging"
	"doc-puzzle/internal/supervisor"
)

type mockIngest struct {
	mime string
}

func (m *mockIngest) InspectAndPrepare(_ context.Context, _ *pb.InspectAndPrepareRequest, _ ...grpc.CallOption) (*pb.InspectAndPrepareResponse, error) {
	return &pb.InspectAndPrepareResponse{
		Sha256:       "deadbeef",
		DetectedMime: m.mime,
		PageCount:    1,
	}, nil
}

type mockBlock struct {
	delay time.Duration
}

func (m *mockBlock) Describe(_ context.Context, _ *pb.DescribeRequest, _ ...grpc.CallOption) (*pb.DescribeResponse, error) {
	return &pb.DescribeResponse{
		Name:             "swiss_qr_v1",
		Version:          "1.0.0",
		SupportedMimes:   []string{"image/png"},
		OutputJsonSchema: `{"type":"object"}`,
	}, nil
}

func (m *mockBlock) Extract(ctx context.Context, _ *pb.ExtractRequest, _ ...grpc.CallOption) (*pb.ExtractResponse, error) {
	if m.delay > 0 {
		select {
		case <-time.After(m.delay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return &pb.ExtractResponse{
		BlockName:   "swiss_qr_v1",
		PayloadJson: `{"iban":"CH4431999123000889012"}`,
		Confidence:  1.0,
	}, nil
}

func buildMultipartBody(t *testing.T, blockName string, content []byte) (bytes.Buffer, string) {
	t.Helper()
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	_ = mw.WriteField("block_name", blockName)
	fw, _ := mw.CreateFormFile("file", "doc.png")
	_, _ = fw.Write(content)
	_ = mw.Close()
	return buf, mw.FormDataContentType()
}

func setupTestServer(t *testing.T, blockDelay time.Duration) (*Server, http.Handler) {
	t.Helper()
	cfg := config.Default()
	cfg.AuthTokens = []string{"tok-a", "tok-b"}
	cfg.AllowedHosts = []string{"127.0.0.1", "localhost", "example.com"}

	stg, err := staging.Init(t.TempDir())
	if err != nil {
		t.Fatalf("staging init: %v", err)
	}
	reg := registry.New()
	reg.SetIngest(&mockIngest{mime: "image/png"}, nil, 1001)
	reg.UpsertBlock(registry.BlockDescriptor{
		Name:             "swiss_qr_v1",
		Version:          "1.0.0",
		SupportedMimes:   []string{"image/png"},
		MaxConcurrency:   1,
		OutputJSONSchema: json.RawMessage(`{"type":"object"}`),
	}, &mockBlock{delay: blockDelay}, nil, 1002)

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	runner := pipeline.NewRunner(cfg, reg, nil, stg.Dir(), logger)
	guard := auth.NewGuard(cfg.AuthTokens, cfg.AllowedHosts, cfg.AllowedOrigins)
	srv := NewServer(cfg, reg, runner, stg, guard, logger)
	return srv, srv.Routes()
}

func TestGatewaySyncExtractAsyncSSEMultiTokenAndCancel(t *testing.T) {
	srv, handler := setupTestServer(t, 0)
	defer srv.Close()

	// 1. Sync /v1/extract
	body, ctype := buildMultipartBody(t, "swiss_qr_v1", []byte("png-bytes"))
	req := httptest.NewRequest(http.MethodPost, "/v1/extract", &body)
	req.Host = "127.0.0.1:8080"
	req.Header.Set("Authorization", "Bearer tok-a")
	req.Header.Set("Content-Type", ctype)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on /v1/extract, got %d: %s", rec.Code, rec.Body.String())
	}
	if st := rec.Header().Get("Server-Timing"); !strings.Contains(st, "upload;dur=") || !strings.Contains(st, "cache;desc=") {
		t.Fatalf("expected Server-Timing header, got %q", st)
	}

	// Verify GET /v1/metrics JSON and Prometheus
	mReq := httptest.NewRequest(http.MethodGet, "/v1/metrics", nil)
	mReq.Host = "127.0.0.1:8080"
	mReq.Header.Set("Authorization", "Bearer tok-a")
	mRec := httptest.NewRecorder()
	handler.ServeHTTP(mRec, mReq)
	if mRec.Code != http.StatusOK || !strings.Contains(mRec.Body.String(), `"jobs_total":1`) {
		t.Fatalf("unexpected /v1/metrics JSON: %d %s", mRec.Code, mRec.Body.String())
	}

	pReq := httptest.NewRequest(http.MethodGet, "/v1/metrics?format=prometheus", nil)
	pReq.Host = "127.0.0.1:8080"
	pReq.Header.Set("Authorization", "Bearer tok-a")
	pRec := httptest.NewRecorder()
	handler.ServeHTTP(pRec, pReq)
	if pRec.Code != http.StatusOK || !strings.Contains(pRec.Body.String(), "doc_puzzle_jobs_total 1") {
		t.Fatalf("unexpected /v1/metrics?format=prometheus: %d %s", pRec.Code, pRec.Body.String())
	}

	// 2. Async POST /v1/jobs + SSE stream via one-time ticket + multi-token 404 isolation
	body2, ctype2 := buildMultipartBody(t, "swiss_qr_v1", []byte("png-bytes-2"))
	req2 := httptest.NewRequest(http.MethodPost, "/v1/jobs", &body2)
	req2.Host = "127.0.0.1:8080"
	req2.Header.Set("Authorization", "Bearer tok-a")
	req2.Header.Set("Content-Type", ctype2)
	req2.Header.Set("Idempotency-Key", "idem-1")
	rec2 := httptest.NewRecorder()
	handler.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusAccepted {
		t.Fatalf("expected 202, got %d", rec2.Code)
	}
	var created map[string]string
	_ = json.Unmarshal(rec2.Body.Bytes(), &created)
	jobID := created["job_id"]
	if jobID == "" {
		t.Fatal("missing job_id")
	}

	// Multi-token isolation: tok-b must get 404
	reqOther := httptest.NewRequest(http.MethodGet, "/v1/jobs/"+jobID, nil)
	reqOther.Host = "127.0.0.1:8080"
	reqOther.Header.Set("Authorization", "Bearer tok-b")
	recOther := httptest.NewRecorder()
	handler.ServeHTTP(recOther, reqOther)
	if recOther.Code != http.StatusNotFound {
		t.Fatalf("expected 404 for tok-b on tok-a job, got %d", recOther.Code)
	}

	// Issue one-time ticket and consume via SSE stream
	reqTkt := httptest.NewRequest(http.MethodPost, "/v1/jobs/"+jobID+"/ticket", nil)
	reqTkt.Host = "127.0.0.1:8080"
	reqTkt.Header.Set("Authorization", "Bearer tok-a")
	recTkt := httptest.NewRecorder()
	handler.ServeHTTP(recTkt, reqTkt)
	if recTkt.Code != http.StatusOK {
		t.Fatalf("expected 200 on ticket, got %d", recTkt.Code)
	}
	var tktResp map[string]any
	_ = json.Unmarshal(recTkt.Body.Bytes(), &tktResp)
	ticket := tktResp["ticket"].(string)

	ts := httptest.NewServer(handler)
	defer ts.Close()
	sseResp, err := http.Get(ts.URL + "/v1/jobs/" + jobID + "/stream?ticket=" + ticket)
	if err != nil {
		t.Fatalf("GET SSE stream: %v", err)
	}
	defer sseResp.Body.Close()
	sseBytes, _ := io.ReadAll(sseResp.Body)
	if !strings.Contains(string(sseBytes), `"status":"COMPLETED"`) {
		t.Fatalf("expected COMPLETED event in SSE stream, got:\n%s", string(sseBytes))
	}
}

func TestGatewayDeleteCancelsRunningJob(t *testing.T) {
	srv, handler := setupTestServer(t, 400*time.Millisecond)
	defer srv.Close()

	body, ctype := buildMultipartBody(t, "swiss_qr_v1", []byte("png-slow"))
	req := httptest.NewRequest(http.MethodPost, "/v1/jobs", &body)
	req.Host = "127.0.0.1:8080"
	req.Header.Set("Authorization", "Bearer tok-a")
	req.Header.Set("Content-Type", ctype)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	var created map[string]string
	_ = json.Unmarshal(rec.Body.Bytes(), &created)
	jobID := created["job_id"]

	time.Sleep(40 * time.Millisecond)

	delReq := httptest.NewRequest(http.MethodDelete, "/v1/jobs/"+jobID, nil)
	delReq.Host = "127.0.0.1:8080"
	delReq.Header.Set("Authorization", "Bearer tok-a")
	delRec := httptest.NewRecorder()
	handler.ServeHTTP(delRec, delReq)
	if delRec.Code != http.StatusOK {
		t.Fatalf("expected 200 on DELETE, got %d", delRec.Code)
	}

	time.Sleep(80 * time.Millisecond)

	getReq := httptest.NewRequest(http.MethodGet, "/v1/jobs/"+jobID, nil)
	getReq.Host = "127.0.0.1:8080"
	getReq.Header.Set("Authorization", "Bearer tok-a")
	getRec := httptest.NewRecorder()
	handler.ServeHTTP(getRec, getReq)
	var snap JobEvent
	_ = json.Unmarshal(getRec.Body.Bytes(), &snap)
	if snap.Status != StatusCanceled {
		t.Fatalf("expected CANCELED status after DELETE, got %s", snap.Status)
	}
}

func TestGatewayQueueFullReturns503Immediately(t *testing.T) {
	cfg := config.Default()
	cfg.AuthTokens = []string{"tok-a"}
	cfg.AllowedHosts = []string{"127.0.0.1", "localhost"}
	cfg.MaxQueueDepth = 1
	cfg.MaxConcurrency = 1

	stg, err := staging.Init(t.TempDir())
	if err != nil {
		t.Fatalf("staging init: %v", err)
	}
	reg := registry.New()
	reg.SetIngest(&mockIngest{mime: "image/png"}, nil, 1001)
	reg.UpsertBlock(registry.BlockDescriptor{
		Name:             "swiss_qr_v1",
		Version:          "1.0.0",
		SupportedMimes:   []string{"image/png"},
		MaxConcurrency:   1,
		OutputJSONSchema: json.RawMessage(`{"type":"object"}`),
	}, &mockBlock{delay: 250 * time.Millisecond}, nil, 1002)

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	runner := pipeline.NewRunner(cfg, reg, nil, stg.Dir(), logger)
	guard := auth.NewGuard(cfg.AuthTokens, cfg.AllowedHosts, cfg.AllowedOrigins)
	srv := NewServer(cfg, reg, runner, stg, guard, logger)
	defer srv.Close()
	handler := srv.Routes()

	b1, ct1 := buildMultipartBody(t, "swiss_qr_v1", []byte("one"))
	r1 := httptest.NewRequest(http.MethodPost, "/v1/jobs", &b1)
	r1.Host = "127.0.0.1:8080"
	r1.Header.Set("Authorization", "Bearer tok-a")
	r1.Header.Set("Content-Type", ct1)
	rec1 := httptest.NewRecorder()
	handler.ServeHTTP(rec1, r1)
	if rec1.Code != http.StatusAccepted {
		t.Fatalf("expected 202 for first job, got %d", rec1.Code)
	}

	b2, ct2 := buildMultipartBody(t, "swiss_qr_v1", []byte("two"))
	r2 := httptest.NewRequest(http.MethodPost, "/v1/jobs", &b2)
	r2.Host = "127.0.0.1:8080"
	r2.Header.Set("Authorization", "Bearer tok-a")
	r2.Header.Set("Content-Type", ct2)
	rec2 := httptest.NewRecorder()
	handler.ServeHTTP(rec2, r2)
	if rec2.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected immediate 503 when queue is full, got %d: %s", rec2.Code, rec2.Body.String())
	}
	if rec2.Header().Get("Retry-After") == "" {
		t.Fatal("expected Retry-After header on 503")
	}
}

type selectiveIngest struct{}

func (s *selectiveIngest) InspectAndPrepare(_ context.Context, req *pb.InspectAndPrepareRequest, _ ...grpc.CallOption) (*pb.InspectAndPrepareResponse, error) {
	// Read staged file content to fail files containing "BAD"
	p := strings.TrimPrefix(req.FileUri, "file://")
	if parsed, err := url.Parse(req.FileUri); err == nil && parsed.Scheme == "file" {
		p = parsed.Path
	}
	if runtime.GOOS == "windows" && len(p) >= 3 && p[0] == '/' && p[2] == ':' {
		p = filepath.FromSlash(p[1:])
	}
	data, _ := os.ReadFile(p)
	if strings.Contains(string(data), "BAD") {
		return &pb.InspectAndPrepareResponse{
			Error: &pb.DomainError{
				Kind:    pb.ErrorKind_ERROR_KIND_INVALID_FILE,
				Code:    "INGEST_PDF_CORRUPTED",
				Message: "PDF corrotto",
			},
		}, nil
	}
	return &pb.InspectAndPrepareResponse{
		Sha256:       "ok-" + string(data),
		DetectedMime: "image/png",
		PageCount:    1,
	}, nil
}

func TestGatewayBatchStreamingSSEAndPartialErrors(t *testing.T) {
	cfg := config.Default()
	cfg.AuthTokens = []string{"tok-a"}
	cfg.AllowedHosts = []string{"127.0.0.1", "localhost"}

	stg, _ := staging.Init(t.TempDir())
	reg := registry.New()
	reg.SetIngest(&selectiveIngest{}, nil, 1001)
	reg.UpsertBlock(registry.BlockDescriptor{
		Name:             "swiss_qr_v1",
		Version:          "1.0.0",
		SupportedMimes:   []string{"image/png"},
		MaxConcurrency:   2,
		OutputJSONSchema: json.RawMessage(`{"type":"object"}`),
	}, &mockBlock{}, nil, 1002)

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	runner := pipeline.NewRunner(cfg, reg, nil, stg.Dir(), logger)
	guard := auth.NewGuard(cfg.AuthTokens, cfg.AllowedHosts, cfg.AllowedOrigins)
	srv := NewServer(cfg, reg, runner, stg, guard, logger)
	defer srv.Close()

	ts := httptest.NewServer(srv.Routes())
	defer ts.Close()

	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	_ = mw.WriteField("block_name", "swiss_qr_v1")
	for _, item := range []struct{ name, body string }{
		{"ok1.png", "GOOD-1"},
		{"bad.png", "BAD-FILE"},
		{"ok2.png", "GOOD-2"},
		{"ok3.png", "GOOD-3"},
	} {
		fw, _ := mw.CreateFormFile("files", item.name)
		_, _ = fw.Write([]byte(item.body))
	}
	_ = mw.Close()

	req, _ := http.NewRequest(http.MethodPost, ts.URL+"/v1/extract/batch", &buf)
	req.Header.Set("Authorization", "Bearer tok-a")
	req.Header.Set("Content-Type", mw.FormDataContentType())
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST /v1/extract/batch: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 SSE on batch, got %d", resp.StatusCode)
	}
	raw, _ := io.ReadAll(resp.Body)
	text := string(raw)
	if strings.Count(text, "event: batch_item") != 4 {
		t.Fatalf("expected 4 batch_item events, got:\n%s", text)
	}
	if !strings.Contains(text, `"succeeded":3,"failed":1`) {
		t.Fatalf("expected batch_summary with succeeded=3, failed=1, got:\n%s", text)
	}
}

func TestGatewayLocalFastPathSecurity(t *testing.T) {
	allowedDir := t.TempDir()
	outsideDir := t.TempDir()
	okFile := filepath.Join(allowedDir, "bill.png")
	secretFile := filepath.Join(outsideDir, "secret.png")
	_ = os.WriteFile(okFile, []byte("png-ok"), 0o600)
	_ = os.WriteFile(secretFile, []byte("png-secret"), 0o600)

	blockedPaths := []string{secretFile}
	symlinkEscape := filepath.Join(allowedDir, "escape.png")
	if err := os.Symlink(secretFile, symlinkEscape); err == nil {
		blockedPaths = append(blockedPaths, symlinkEscape)
	}

	mustJSONBody := func(filePath string) *bytes.Reader {
		b, mErr := json.Marshal(map[string]string{
			"block_name": "swiss_qr_v1",
			"file_path":  filePath,
		})
		if mErr != nil {
			t.Fatalf("json.Marshal: %v", mErr)
		}
		return bytes.NewReader(b)
	}

	// 1. Daemon mode must reject /v1/extract/local with 404
	cfgDaemon := config.Default()
	cfgDaemon.Mode = config.ModeDaemon
	cfgDaemon.AuthTokens = []string{"tok-a"}
	cfgDaemon.AllowedHosts = []string{"127.0.0.1"}
	cfgDaemon.AllowLocalRoots = []string{allowedDir}
	stgD, _ := staging.Init(t.TempDir())
	regD := registry.New()
	regD.SetIngest(&mockIngest{mime: "image/png"}, nil, 1001)
	regD.UpsertBlock(registry.BlockDescriptor{Name: "swiss_qr_v1", SupportedMimes: []string{"image/png"}, MaxConcurrency: 1}, &mockBlock{}, nil, 1002)
	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	srvD := NewServer(cfgDaemon, regD, pipeline.NewRunner(cfgDaemon, regD, nil, stgD.Dir(), logger), stgD, auth.NewGuard(cfgDaemon.AuthTokens, cfgDaemon.AllowedHosts, nil), logger)
	defer srvD.Close()

	reqD := httptest.NewRequest(http.MethodPost, "/v1/extract/local", mustJSONBody(okFile))
	reqD.Host = "127.0.0.1:8080"
	reqD.Header.Set("Authorization", "Bearer tok-a")
	recD := httptest.NewRecorder()
	srvD.Routes().ServeHTTP(recD, reqD)
	if recD.Code != http.StatusNotFound {
		t.Fatalf("expected 404 in daemon mode, got %d", recD.Code)
	}

	// 2. Sidecar mode with AllowLocalRoots: allows okFile (200), blocks outside & symlink (403)
	cfgSidecar := cfgDaemon
	cfgSidecar.Mode = config.ModeSidecar
	stgS, _ := staging.Init(t.TempDir())
	srvS := NewServer(cfgSidecar, regD, pipeline.NewRunner(cfgSidecar, regD, nil, stgS.Dir(), logger), stgS, auth.NewGuard(cfgSidecar.AuthTokens, cfgSidecar.AllowedHosts, nil), logger)
	defer srvS.Close()
	hS := srvS.Routes()

	for _, blocked := range blockedPaths {
		reqB := httptest.NewRequest(http.MethodPost, "/v1/extract/local", mustJSONBody(blocked))
		reqB.Host = "127.0.0.1:8080"
		reqB.Header.Set("Authorization", "Bearer tok-a")
		recB := httptest.NewRecorder()
		hS.ServeHTTP(recB, reqB)
		if recB.Code != http.StatusForbidden {
			t.Fatalf("expected 403 for %s, got %d: %s", blocked, recB.Code, recB.Body.String())
		}
	}

	reqOK := httptest.NewRequest(http.MethodPost, "/v1/extract/local", mustJSONBody(okFile))
	reqOK.Host = "127.0.0.1:8080"
	reqOK.Header.Set("Authorization", "Bearer tok-a")
	recOK := httptest.NewRecorder()
	hS.ServeHTTP(recOK, reqOK)
	if recOK.Code != http.StatusOK {
		t.Fatalf("expected 200 for allowed local file, got %d: %s", recOK.Code, recOK.Body.String())
	}
}

type traceInspectIngest struct {
	seenReqID chan string
	seenTP    chan string
}

func (m *traceInspectIngest) InspectAndPrepare(ctx context.Context, _ *pb.InspectAndPrepareRequest, _ ...grpc.CallOption) (*pb.InspectAndPrepareResponse, error) {
	if md, ok := metadata.FromOutgoingContext(ctx); ok {
		if vals := md.Get("x-request-id"); len(vals) > 0 {
			select {
			case m.seenReqID <- vals[0]:
			default:
			}
		}
		if vals := md.Get("traceparent"); len(vals) > 0 {
			select {
			case m.seenTP <- vals[0]:
			default:
			}
		}
	}
	return &pb.InspectAndPrepareResponse{Sha256: "trace-sha", DetectedMime: "image/png", PageCount: 1}, nil
}

func TestGatewayAsyncJobPreservesTraceMetadataInGRPC(t *testing.T) {
	stg, _ := staging.Init(t.TempDir())
	reg := registry.New()
	ing := &traceInspectIngest{seenReqID: make(chan string, 1), seenTP: make(chan string, 1)}
	reg.SetIngest(ing, nil, 1)
	reg.UpsertBlock(registry.BlockDescriptor{Name: "swiss_qr_v1", SupportedMimes: []string{"image/png"}, MaxConcurrency: 1}, &mockBlock{}, nil, 2)

	cfg := config.Default()
	cfg.AuthTokens = []string{"tok-a"}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	runner := pipeline.NewRunner(cfg, reg, nil, stg.Dir(), logger)
	guard := auth.NewGuard(cfg.AuthTokens, cfg.AllowedHosts, cfg.AllowedOrigins)
	srv := NewServer(cfg, reg, runner, stg, guard, logger)
	defer srv.Close()

	h := srv.Routes()
	body, ct := buildMultipartBody(t, "swiss_qr_v1", []byte("png-trace"))
	req := httptest.NewRequest(http.MethodPost, "/v1/jobs", &body)
	req.Host = "127.0.0.1:8080"
	req.Header.Set("Authorization", "Bearer tok-a")
	req.Header.Set("Content-Type", ct)
	wantTP := "00-11111111111111111111111111111111-2222222222222222-01"
	req.Header.Set("traceparent", wantTP)
	req.Header.Set("X-Request-Id", "async-req-999")

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("expected 202, got %d: %s", rec.Code, rec.Body.String())
	}

	select {
	case got := <-ing.seenReqID:
		if got != "async-req-999" {
			t.Fatalf("expected x-request-id async-req-999 in async gRPC, got %q", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for async ingest gRPC metadata")
	}
	select {
	case gotTP := <-ing.seenTP:
		if gotTP != wantTP {
			t.Fatalf("expected traceparent %q in async gRPC, got %q", wantTP, gotTP)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for async traceparent gRPC metadata")
	}
}

type fakeReloader struct {
	called bool
}

func (f *fakeReloader) ReloadBlocks(_ context.Context) (supervisor.ReloadReport, error) {
	f.called = true
	return supervisor.ReloadReport{Added: []string{"extra_v1"}, Updated: []string{}, Removed: []string{}}, nil
}

func TestGatewayAdminReloadScope(t *testing.T) {
	stg, _ := staging.Init(t.TempDir())
	reg := registry.New()
	cfg := config.Default()
	cfg.Mode = config.ModeDaemon
	cfg.AuthTokens = []string{"app-tok"}
	cfg.AdminTokens = []string{"adm-tok"}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	runner := pipeline.NewRunner(cfg, reg, nil, stg.Dir(), logger)
	guard := auth.NewGuardWithSecurity(cfg.AuthTokens, cfg.AdminTokens, cfg.AllowedHosts, cfg.AllowedOrigins, nil)
	rel := &fakeReloader{}
	srv := NewServerWithReloader(cfg, reg, runner, stg, guard, rel, logger)
	defer srv.Close()
	h := srv.Routes()

	// App token cannot trigger reload (403 ADMIN_REQUIRED)
	reqApp := httptest.NewRequest(http.MethodPost, "/v1/admin/reload", nil)
	reqApp.Host = "127.0.0.1"
	reqApp.Header.Set("Authorization", "Bearer app-tok")
	recApp := httptest.NewRecorder()
	h.ServeHTTP(recApp, reqApp)
	if recApp.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for non-admin token, got %d", recApp.Code)
	}

	// Admin token succeeds
	reqAdm := httptest.NewRequest(http.MethodPost, "/v1/admin/reload", nil)
	reqAdm.Host = "127.0.0.1"
	reqAdm.Header.Set("Authorization", "Bearer adm-tok")
	recAdm := httptest.NewRecorder()
	h.ServeHTTP(recAdm, reqAdm)
	if recAdm.Code != http.StatusOK || !rel.called {
		t.Fatalf("expected 200 and reloader called, got %d body=%s", recAdm.Code, recAdm.Body.String())
	}
}

func TestGatewayBatchPerPartOversizeIsolationAndMaxFiles(t *testing.T) {
	stg, _ := staging.Init(t.TempDir())
	reg := registry.New()
	reg.SetIngest(&mockIngest{mime: "image/png"}, nil, 1)
	reg.UpsertBlock(registry.BlockDescriptor{Name: "swiss_qr_v1", SupportedMimes: []string{"image/png"}, MaxConcurrency: 2}, &mockBlock{}, nil, 2)

	cfg := config.Default()
	cfg.AuthTokens = []string{"tok-a"}
	cfg.MaxUploadBytes = 100 // small limit so middle file triggers oversize while valid files pass
	cfg.MaxBatchSize = 5
	cfg.MaxBatchBytes = 1000
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	runner := pipeline.NewRunner(cfg, reg, nil, stg.Dir(), logger)
	guard := auth.NewGuard(cfg.AuthTokens, cfg.AllowedHosts, cfg.AllowedOrigins)
	srv := NewServer(cfg, reg, runner, stg, guard, logger)
	defer srv.Close()

	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	_ = mw.WriteField("block_name", "swiss_qr_v1")
	f1, _ := mw.CreateFormFile("files", "ok1.png")
	_, _ = f1.Write([]byte("small-ok-1"))
	fBig, _ := mw.CreateFormFile("files", "too_big.png")
	_, _ = fBig.Write(bytes.Repeat([]byte("X"), 150)) // > MaxUploadBytes(100) but <= drainCap(200)
	f2, _ := mw.CreateFormFile("files", "ok2.png")
	_, _ = f2.Write([]byte("small-ok-2"))
	_ = mw.Close()

	req := httptest.NewRequest(http.MethodPost, "/v1/extract/batch", &buf)
	req.Host = "127.0.0.1:8080"
	req.Header.Set("Authorization", "Bearer tok-a")
	req.Header.Set("Content-Type", mw.FormDataContentType())
	rec := httptest.NewRecorder()
	srv.Routes().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 SSE batch with per-part isolation, got %d: %s", rec.Code, rec.Body.String())
	}
	bodyStr := rec.Body.String()
	if !strings.Contains(bodyStr, `"PAYLOAD_TOO_LARGE"`) || !strings.Contains(bodyStr, `"succeeded":2,"failed":1`) {
		t.Fatalf("expected 2 succeeded and 1 isolated PAYLOAD_TOO_LARGE failure, got:\n%s", bodyStr)
	}
}

func TestGatewayOwnerInFlightQuotaProtectsOtherToken(t *testing.T) {
	stg, _ := staging.Init(t.TempDir())
	reg := registry.New()
	reg.SetIngest(&mockIngest{mime: "image/png"}, nil, 1)
	reg.UpsertBlock(registry.BlockDescriptor{Name: "swiss_qr_v1", SupportedMimes: []string{"image/png"}, MaxConcurrency: 4}, &mockBlock{delay: 180 * time.Millisecond}, nil, 2)

	cfg := config.Default()
	cfg.Mode = config.ModeDaemon
	cfg.AuthTokens = []string{"tok-a", "tok-b"}
	cfg.MaxInFlightPerOwner = 1
	cfg.MaxQueueDepth = 8
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	runner := pipeline.NewRunner(cfg, reg, nil, stg.Dir(), logger)
	lim := auth.NewOwnerLimiter(0, 0, cfg.MaxInFlightPerOwner)
	guard := auth.NewGuardWithSecurity(cfg.AuthTokens, nil, cfg.AllowedHosts, cfg.AllowedOrigins, lim)
	srv := NewServer(cfg, reg, runner, stg, guard, logger)
	defer srv.Close()
	h := srv.Routes()

	doneA1 := make(chan int, 1)
	go func() {
		b, ct := buildMultipartBody(t, "swiss_qr_v1", []byte("a1"))
		r := httptest.NewRequest(http.MethodPost, "/v1/extract", &b)
		r.Host = "127.0.0.1"
		r.Header.Set("Authorization", "Bearer tok-a")
		r.Header.Set("Content-Type", ct)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, r)
		doneA1 <- rec.Code
	}()

	time.Sleep(35 * time.Millisecond)

	// tok-a 2nd concurrent job -> 429 OWNER_CONCURRENCY_LIMIT
	bA2, ctA2 := buildMultipartBody(t, "swiss_qr_v1", []byte("a2"))
	rA2 := httptest.NewRequest(http.MethodPost, "/v1/extract", &bA2)
	rA2.Host = "127.0.0.1"
	rA2.Header.Set("Authorization", "Bearer tok-a")
	rA2.Header.Set("Content-Type", ctA2)
	recA2 := httptest.NewRecorder()
	h.ServeHTTP(recA2, rA2)
	if recA2.Code != http.StatusTooManyRequests {
		t.Fatalf("expected 429 for tok-a exceeding inflight quota, got %d: %s", recA2.Code, recA2.Body.String())
	}

	// tok-b succeeds cleanly without 503
	bB, ctB := buildMultipartBody(t, "swiss_qr_v1", []byte("b1"))
	rB := httptest.NewRequest(http.MethodPost, "/v1/extract", &bB)
	rB.Host = "127.0.0.1"
	rB.Header.Set("Authorization", "Bearer tok-b")
	rB.Header.Set("Content-Type", ctB)
	recB := httptest.NewRecorder()
	h.ServeHTTP(recB, rB)
	if recB.Code != http.StatusOK {
		t.Fatalf("expected 200 for tok-b protected by per-owner quota, got %d: %s", recB.Code, recB.Body.String())
	}
	if codeA1 := <-doneA1; codeA1 != http.StatusOK {
		t.Fatalf("expected 200 for tok-a1, got %d", codeA1)
	}
}

func TestDevUIDisabledByDefaultAndHostCSPProtected(t *testing.T) {
	stg, _ := staging.Init(t.TempDir())
	reg := registry.New()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	// 1. Disabled by default -> 404 even with Bearer
	cfgOff := config.Default()
	cfgOff.AuthTokens = []string{"tok"}
	srvOff := NewServer(cfgOff, reg, pipeline.NewRunner(cfgOff, reg, nil, stg.Dir(), logger), stg, auth.NewGuard(cfgOff.AuthTokens, cfgOff.AllowedHosts, nil), logger)
	defer srvOff.Close()
	rOff := httptest.NewRequest(http.MethodGet, "/dev", nil)
	rOff.Host = "127.0.0.1"
	rOff.Header.Set("Authorization", "Bearer tok")
	recOff := httptest.NewRecorder()
	srvOff.Routes().ServeHTTP(recOff, rOff)
	if recOff.Code != http.StatusNotFound {
		t.Fatalf("expected 404 when DevUI=false, got %d", recOff.Code)
	}

	// 2. Enabled with --dev-ui -> Host check enforced (403 on evil host), strict CSP + no innerHTML on valid host
	cfgOn := config.Default()
	cfgOn.DevUI = true
	cfgOn.AuthTokens = []string{"tok"}
	srvOn := NewServer(cfgOn, reg, pipeline.NewRunner(cfgOn, reg, nil, stg.Dir(), logger), stg, auth.NewGuard(cfgOn.AuthTokens, cfgOn.AllowedHosts, nil), logger)
	defer srvOn.Close()
	hOn := srvOn.Routes()

	rEvilHost := httptest.NewRequest(http.MethodGet, "/dev", nil)
	rEvilHost.Host = "evil.rebinding.test:8080"
	recEvil := httptest.NewRecorder()
	hOn.ServeHTTP(recEvil, rEvilHost)
	if recEvil.Code != http.StatusForbidden {
		t.Fatalf("expected 403 anti-DNS rebinding on /dev, got %d", recEvil.Code)
	}

	rOK := httptest.NewRequest(http.MethodGet, "/dev", nil)
	rOK.Host = "127.0.0.1:8080"
	recOK := httptest.NewRecorder()
	hOn.ServeHTTP(recOK, rOK)
	if recOK.Code != http.StatusOK {
		t.Fatalf("expected 200 on /dev with DevUI=true and valid Host, got %d", recOK.Code)
	}
	csp := recOK.Header().Get("Content-Security-Policy")
	if !strings.Contains(csp, "default-src 'none'") ||
		!strings.Contains(csp, "script-src 'sha256-") ||
		!strings.Contains(csp, "frame-ancestors 'none'") {
		t.Fatalf("unexpected weak CSP on /dev: %q", csp)
	}
	body := recOK.Body.String()
	if strings.Contains(body, "innerHTML") || strings.Contains(body, "insertAdjacentHTML") {
		t.Fatal("XSS risk: dev_ui.html must never use innerHTML or insertAdjacentHTML")
	}
}
