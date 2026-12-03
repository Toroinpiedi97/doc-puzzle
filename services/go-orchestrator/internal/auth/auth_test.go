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

func TestGuardTraceparentAndRequestID(t *testing.T) {
	g := NewGuard([]string{"tok"}, []string{"127.0.0.1"}, nil)

	var seenTP, seenID string
	h := g.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tc := TraceFromContext(r.Context())
		seenTP = tc.Traceparent
		seenID = tc.RequestID
		w.WriteHeader(http.StatusOK)
	}))

	// 1. Valid traceparent & valid X-Request-Id preserved
	req := httptest.NewRequest(http.MethodGet, "/v1/health/live", nil)
	req.Host = "127.0.0.1"
	validTP := "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	req.Header.Set("traceparent", validTP)
	req.Header.Set("X-Request-Id", "app-req_42.a")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if seenTP != validTP || rec.Header().Get("traceparent") != validTP {
		t.Fatalf("expected valid traceparent preserved, got %q", seenTP)
	}
	if seenID != "app-req_42.a" || rec.Header().Get("X-Request-Id") != "app-req_42.a" {
		t.Fatalf("expected valid X-Request-Id preserved, got %q", seenID)
	}

	// 2. Hostile X-Request-Id (newline / log injection) and invalid traceparent replaced cleanly
	reqBad := httptest.NewRequest(http.MethodGet, "/v1/health/live", nil)
	reqBad.Host = "127.0.0.1"
	reqBad.Header.Set("traceparent", "00-00000000000000000000000000000000-0000000000000000-01")
	reqBad.Header.Set("X-Request-Id", "bad\nid\rwith spaces")
	recBad := httptest.NewRecorder()
	h.ServeHTTP(recBad, reqBad)

	if !traceparentPattern.MatchString(seenTP) {
		t.Fatalf("expected generated valid W3C traceparent, got %q", seenTP)
	}
	if !requestIDPattern.MatchString(seenID) || seenID == "bad\nid\rwith spaces" {
		t.Fatalf("expected sanitized safe request_id, got %q", seenID)
	}
}
