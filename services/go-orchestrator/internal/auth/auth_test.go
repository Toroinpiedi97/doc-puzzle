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

func TestOwnerRateLimitRetryAfterAndInFlightQuota(t *testing.T) {
	// 0.5 rps => deficit of 1 token takes 2 seconds -> Retry-After >= 2
	lim := NewOwnerLimiter(0.5, 1, 1)
	g := NewGuardWithSecurity([]string{"tok-1", "tok-2"}, nil, []string{"127.0.0.1"}, nil, lim)
	h := g.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	req1 := httptest.NewRequest(http.MethodGet, "/v1/blocks", nil)
	req1.Host = "127.0.0.1"
	req1.Header.Set("Authorization", "Bearer tok-1")
	rec1 := httptest.NewRecorder()
	h.ServeHTTP(rec1, req1)
	if rec1.Code != http.StatusOK {
		t.Fatalf("expected 1st request 200, got %d", rec1.Code)
	}

	req2 := httptest.NewRequest(http.MethodGet, "/v1/blocks", nil)
	req2.Host = "127.0.0.1"
	req2.Header.Set("Authorization", "Bearer tok-1")
	rec2 := httptest.NewRecorder()
	h.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusTooManyRequests {
		t.Fatalf("expected 429 on burst exceeded, got %d", rec2.Code)
	}
	if ra := rec2.Header().Get("Retry-After"); ra != "2" {
		t.Fatalf("expected calculated Retry-After=2 for 0.5rps deficit, got %q", ra)
	}

	// Second owner is isolated and succeeds
	reqOther := httptest.NewRequest(http.MethodGet, "/v1/blocks", nil)
	reqOther.Host = "127.0.0.1"
	reqOther.Header.Set("Authorization", "Bearer tok-2")
	recOther := httptest.NewRecorder()
	h.ServeHTTP(recOther, reqOther)
	if recOther.Code != http.StatusOK {
		t.Fatalf("expected 200 for separate owner token, got %d", recOther.Code)
	}

	// In-flight quota isolation
	owner1 := ComputeOwnerID("tok-1")
	owner2 := ComputeOwnerID("tok-2")
	rel, ok := lim.AcquireInFlight(owner1)
	if !ok {
		t.Fatal("expected first owner1 inflight slot")
	}
	if _, ok2 := lim.AcquireInFlight(owner1); ok2 {
		t.Fatal("expected owner1 second concurrent slot rejected")
	}
	rel2, okOther := lim.AcquireInFlight(owner2)
	if !okOther {
		t.Fatal("expected owner2 quota independent from owner1")
	}
	rel()
	rel2()
}

func TestAdminScopeIsolation(t *testing.T) {
	g := NewGuardWithSecurity([]string{"app-tok"}, []string{"admin-tok"}, []string{"127.0.0.1"}, nil, nil)
	h := g.Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if IsAdminFromContext(r.Context()) {
			w.WriteHeader(http.StatusOK)
		} else {
			w.WriteHeader(http.StatusForbidden)
		}
	}))

	reqApp := httptest.NewRequest(http.MethodPost, "/v1/admin/reload", nil)
	reqApp.Host = "127.0.0.1"
	reqApp.Header.Set("Authorization", "Bearer app-tok")
	recApp := httptest.NewRecorder()
	h.ServeHTTP(recApp, reqApp)
	if recApp.Code != http.StatusForbidden {
		t.Fatalf("expected app-tok not to have admin scope, got %d", recApp.Code)
	}

	reqAdm := httptest.NewRequest(http.MethodPost, "/v1/admin/reload", nil)
	reqAdm.Host = "127.0.0.1"
	reqAdm.Header.Set("Authorization", "Bearer admin-tok")
	recAdm := httptest.NewRecorder()
	h.ServeHTTP(recAdm, reqAdm)
	if recAdm.Code != http.StatusOK {
		t.Fatalf("expected admin-tok to pass admin scope check, got %d", recAdm.Code)
	}
}
