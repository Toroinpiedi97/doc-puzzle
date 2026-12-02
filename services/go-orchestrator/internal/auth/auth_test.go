package auth

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestGuardHostOriginBearerAndTickets(t *testing.T) {
	g := NewGuard(
		[]string{"tok-app-1", "tok-app-2"},
		[]string{"127.0.0.1", "localhost"},
		[]string{"http://localhost:3000"},
	)

	h := g.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Owner", OwnerIDFromContext(r.Context()))
		w.WriteHeader(http.StatusOK)
	}))

	// 1. DNS rebinding Host rejected
	req := httptest.NewRequest(http.MethodGet, "/v1/blocks", nil)
	req.Host = "evil.attacker.com:8080"
	req.Header.Set("Authorization", "Bearer tok-app-1")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for disallowed Host, got %d", rec.Code)
	}

	// 2. Disallowed Origin rejected
	req = httptest.NewRequest(http.MethodGet, "/v1/blocks", nil)
	req.Host = "127.0.0.1:8080"
	req.Header.Set("Origin", "https://evil.example")
	req.Header.Set("Authorization", "Bearer tok-app-1")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for disallowed Origin, got %d", rec.Code)
	}

	// 3. Missing Bearer -> 401
	req = httptest.NewRequest(http.MethodGet, "/v1/blocks", nil)
	req.Host = "127.0.0.1:8080"
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 without Bearer, got %d", rec.Code)
	}

	// 4. Health live is public (with valid Host)
	req = httptest.NewRequest(http.MethodGet, "/v1/health/live", nil)
	req.Host = "127.0.0.1:8080"
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on /v1/health/live, got %d", rec.Code)
	}

	// 5. One-time ticket works once on matching job stream
	owner1 := ComputeOwnerID("tok-app-1")
	ticket, err := g.Tickets().Issue("job-42", owner1)
	if err != nil {
		t.Fatalf("issue ticket: %v", err)
	}
	req = httptest.NewRequest(http.MethodGet, "/v1/jobs/job-42/stream?ticket="+ticket, nil)
	req.Host = "localhost:8080"
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || rec.Header().Get("X-Owner") != owner1 {
		t.Fatalf("expected 200 + owner1 with valid ticket, got %d owner=%s", rec.Code, rec.Header().Get("X-Owner"))
	}

	// Replay same ticket must fail
	req = httptest.NewRequest(http.MethodGet, "/v1/jobs/job-42/stream?ticket="+ticket, nil)
	req.Host = "localhost:8080"
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 on replayed ticket, got %d", rec.Code)
	}

	// Expired ticket fails
	ts := NewTicketStore(1 * time.Millisecond)
	expTok, _ := ts.Issue("job-99", owner1)
	time.Sleep(5 * time.Millisecond)
	if _, ok := ts.Consume(expTok, "job-99"); ok {
		t.Fatal("expected expired ticket to fail")
	}
}
