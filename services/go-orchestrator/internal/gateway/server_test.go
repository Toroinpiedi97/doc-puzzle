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
	"os"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"

	pb "doc-puzzle/gen/puzzle/v1"
	"doc-puzzle/internal/auth"
	"doc-puzzle/internal/config"
	"doc-puzzle/internal/pipeline"
	"doc-puzzle/internal/registry"
	"doc-puzzle/internal/staging"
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
