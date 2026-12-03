package auth

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"net"
	"net/http"
	"regexp"
	"strings"
	"sync"
	"time"
)

type ctxKey string

const (
	ownerIDKey ctxKey = "doc_puzzle_owner_id"
	traceKey   ctxKey = "doc_puzzle_trace_ctx"
)

type TraceContext struct {
	Traceparent string
	TraceID     string
	RequestID   string
}

var (
	traceparentPattern = regexp.MustCompile(`^00-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})$`)
	requestIDPattern   = regexp.MustCompile(`^[A-Za-z0-9._-]{1,64}$`)
)

func OwnerIDFromContext(ctx context.Context) string {
	if v, ok := ctx.Value(ownerIDKey).(string); ok {
		return v
	}
	return ""
}

func WithOwnerID(ctx context.Context, ownerID string) context.Context {
	return context.WithValue(ctx, ownerIDKey, ownerID)
}

func TraceFromContext(ctx context.Context) TraceContext {
	if v, ok := ctx.Value(traceKey).(TraceContext); ok {
		return v
	}
	return TraceContext{}
}

func WithTraceContext(ctx context.Context, tc TraceContext) context.Context {
	return context.WithValue(ctx, traceKey, tc)
}

func resolveTraceContext(r *http.Request) TraceContext {
	rawTP := strings.TrimSpace(r.Header.Get("traceparent"))
	var traceparent, traceID string
	if m := traceparentPattern.FindStringSubmatch(rawTP); len(m) == 4 &&
		strings.Trim(m[1], "0") != "" && strings.Trim(m[2], "0") != "" {
		traceparent = rawTP
		traceID = m[1]
	} else {
		var buf [24]byte
		_, _ = rand.Read(buf[:])
		if strings.Trim(hex.EncodeToString(buf[:16]), "0") == "" {
			buf[0] = 1
		}
		if strings.Trim(hex.EncodeToString(buf[16:24]), "0") == "" {
			buf[16] = 1
		}
		traceID = hex.EncodeToString(buf[:16])
		spanID := hex.EncodeToString(buf[16:24])
		traceparent = "00-" + traceID + "-" + spanID + "-01"
	}

	reqID := strings.TrimSpace(r.Header.Get("X-Request-Id"))
	if !requestIDPattern.MatchString(reqID) {
		reqID = traceID
	}

	return TraceContext{
		Traceparent: traceparent,
		TraceID:     traceID,
		RequestID:   reqID,
	}
}

func ComputeOwnerID(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:16])
}

type ticketEntry struct {
	jobID     string
	ownerID   string
	expiresAt time.Time
}

type TicketStore struct {
	mu      sync.Mutex
	ttl     time.Duration
	tickets map[string]ticketEntry
}

func NewTicketStore(ttl time.Duration) *TicketStore {
	if ttl <= 0 {
		ttl = 30 * time.Second
	}
	return &TicketStore{
		ttl:     ttl,
		tickets: make(map[string]ticketEntry),
	}
}

func (ts *TicketStore) Issue(jobID, ownerID string) (string, error) {
	b := make([]byte, 24)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	tok := hex.EncodeToString(b)
	now := time.Now()

	ts.mu.Lock()
	for k, v := range ts.tickets {
		if now.After(v.expiresAt) {
			delete(ts.tickets, k)
		}
	}
	ts.tickets[tok] = ticketEntry{
		jobID:     jobID,
		ownerID:   ownerID,
		expiresAt: now.Add(ts.ttl),
	}
	ts.mu.Unlock()
	return tok, nil
}

// Consume validates and atomically deletes a one-time SSE ticket.
func (ts *TicketStore) Consume(ticket, jobID string) (string, bool) {
	if ticket == "" {
		return "", false
	}
	now := time.Now()
	ts.mu.Lock()
	defer ts.mu.Unlock()
	entry, ok := ts.tickets[ticket]
	if !ok {
		return "", false
	}
	delete(ts.tickets, ticket)
	if now.After(entry.expiresAt) || entry.jobID != jobID {
		return "", false
	}
	return entry.ownerID, true
}

type Guard struct {
	tokens         []string
	allowedHosts   map[string]struct{}
	allowedOrigins map[string]struct{}
	tickets        *TicketStore
}

func NewGuard(tokens, allowedHosts, allowedOrigins []string) *Guard {
	hosts := make(map[string]struct{}, len(allowedHosts))
	for _, h := range allowedHosts {
		if clean := strings.ToLower(strings.TrimSpace(h)); clean != "" {
			hosts[clean] = struct{}{}
		}
	}
	origins := make(map[string]struct{}, len(allowedOrigins))
	for _, o := range allowedOrigins {
		if clean := strings.TrimSpace(o); clean != "" {
			origins[clean] = struct{}{}
		}
	}
	return &Guard{
		tokens:         tokens,
		allowedHosts:   hosts,
		allowedOrigins: origins,
		tickets:        NewTicketStore(30 * time.Second),
	}
}

func (g *Guard) Tickets() *TicketStore {
	return g.tickets
}

func (g *Guard) ValidateHost(r *http.Request) bool {
	if len(g.allowedHosts) == 0 {
		return true
	}
	host := r.Host
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	} else {
		host = strings.Trim(host, "[]")
	}
	_, ok := g.allowedHosts[strings.ToLower(strings.TrimSpace(host))]
	return ok
}

func (g *Guard) ValidateOrigin(origin string) bool {
	if origin == "" {
		return true
	}
	_, ok := g.allowedOrigins[origin]
	return ok
}

func (g *Guard) AuthenticateBearer(r *http.Request) (string, bool) {
	hdr := r.Header.Get("Authorization")
	if !strings.HasPrefix(hdr, "Bearer ") {
		return "", false
	}
	provided := strings.TrimSpace(strings.TrimPrefix(hdr, "Bearer "))
	if provided == "" {
		return "", false
	}
	for _, tok := range g.tokens {
		if subtle.ConstantTimeCompare([]byte(provided), []byte(tok)) == 1 {
			return ComputeOwnerID(tok), true
		}
	}
	return "", false
}

// Middleware enforces Host check (anti-DNS rebinding), Origin allowlist + CORS, trace propagation, and Bearer auth
// (except on /v1/health/live and /v1/jobs/{id}/stream with a valid one-time ?ticket=).
func (g *Guard) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tc := resolveTraceContext(r)
		w.Header().Set("traceparent", tc.Traceparent)
		w.Header().Set("X-Request-Id", tc.RequestID)
		r = r.WithContext(WithTraceContext(r.Context(), tc))

		if !g.ValidateHost(r) {
			http.Error(w, "Host non autorizzato", http.StatusForbidden)
			return
		}

		origin := r.Header.Get("Origin")
		if origin != "" {
			if !g.ValidateOrigin(origin) {
				http.Error(w, "Origin non autorizzato", http.StatusForbidden)
				return
			}
			w.Header().Set("Access-Control-Allow-Origin", origin)
			w.Header().Set("Vary", "Origin")
			w.Header().Set("Access-Control-Allow-Methods", "GET, POST, DELETE, OPTIONS")
			w.Header().Set("Access-Control-Allow-Headers", "Authorization, Content-Type, Idempotency-Key, Last-Event-ID, X-Request-Id, traceparent")
			w.Header().Set("Access-Control-Expose-Headers", "X-Request-Id, traceparent, Server-Timing, Retry-After")
		}

		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}

		if r.URL.Path == "/v1/health/live" {
			next.ServeHTTP(w, r)
			return
		}

		if ownerID, ok := g.AuthenticateBearer(r); ok {
			next.ServeHTTP(w, r.WithContext(WithOwnerID(r.Context(), ownerID)))
			return
		}

		// Allow one-time ?ticket= on SSE stream endpoint (for browser EventSource)
		if r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/v1/jobs/") && strings.HasSuffix(r.URL.Path, "/stream") {
			if ticket := r.URL.Query().Get("ticket"); ticket != "" {
				trimmed := strings.TrimPrefix(r.URL.Path, "/v1/jobs/")
				jobID := strings.TrimSuffix(trimmed, "/stream")
				if ownerID, ok := g.tickets.Consume(ticket, jobID); ok {
					next.ServeHTTP(w, r.WithContext(WithOwnerID(r.Context(), ownerID)))
					return
				}
			}
		}

		w.Header().Set("WWW-Authenticate", `Bearer realm="doc-puzzle"`)
		http.Error(w, "Autenticazione Bearer richiesta", http.StatusUnauthorized)
	})
}
