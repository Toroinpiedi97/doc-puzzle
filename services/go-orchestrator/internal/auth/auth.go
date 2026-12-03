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
	adminKey   ctxKey = "doc_puzzle_is_admin"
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

func IsAdminFromContext(ctx context.Context) bool {
	v, _ := ctx.Value(adminKey).(bool)
	return v
}

func WithAdmin(ctx context.Context, isAdmin bool) context.Context {
	return context.WithValue(ctx, adminKey, isAdmin)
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
	adminTokens    []string
	allowedHosts   map[string]struct{}
	allowedOrigins map[string]struct{}
	tickets        *TicketStore
	limiter        *OwnerLimiter
	allowDevUI     bool
}

func NewGuard(tokens, allowedHosts, allowedOrigins []string) *Guard {
	return NewGuardWithSecurity(tokens, nil, allowedHosts, allowedOrigins, nil)
}

func NewGuardWithSecurity(
	tokens, adminTokens, allowedHosts, allowedOrigins []string,
	limiter *OwnerLimiter,
) *Guard {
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
		adminTokens:    adminTokens,
		allowedHosts:   hosts,
		allowedOrigins: origins,
		tickets:        NewTicketStore(30 * time.Second),
		limiter:        limiter,
	}
}

func (g *Guard) SetAllowDevUI(enabled bool) {
	g.allowDevUI = enabled
}

func (g *Guard) Tickets() *TicketStore {
	return g.tickets
}

func (g *Guard) Limiter() *OwnerLimiter {
	return g.limiter
}

func (g *Guard) HasAdminTokens() bool {
	return len(g.adminTokens) > 0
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
	ownerID, _, ok := g.authenticateBearerWithRole(r)
	return ownerID, ok
}

func (g *Guard) authenticateBearerWithRole(r *http.Request) (ownerID string, isAdmin bool, ok bool) {
	hdr := r.Header.Get("Authorization")
	if !strings.HasPrefix(hdr, "Bearer ") {
		return "", false, false
	}
	provided := strings.TrimSpace(strings.TrimPrefix(hdr, "Bearer "))
	if provided == "" {
		return "", false, false
	}

	matchedTok := ""
	for _, tok := range g.adminTokens {
		if subtle.ConstantTimeCompare([]byte(provided), []byte(tok)) == 1 {
			isAdmin = true
			matchedTok = tok
			break
		}
	}
	for _, tok := range g.tokens {
		if subtle.ConstantTimeCompare([]byte(provided), []byte(tok)) == 1 {
			matchedTok = tok
			ok = true
			break
		}
	}
	if !ok && isAdmin {
		ok = true
	}
	if !ok {
		return "", false, false
	}
	return ComputeOwnerID(matchedTok), isAdmin, true
}

// Middleware enforces Host check (anti-DNS rebinding), Origin allowlist + CORS, trace propagation,
// Bearer/admin auth, and per-owner rate limiting.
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
		if g.allowDevUI && r.Method == http.MethodGet && (r.URL.Path == "/dev" || r.URL.Path == "/dev/") {
			next.ServeHTTP(w, r)
			return
		}

		if ownerID, isAdmin, ok := g.authenticateBearerWithRole(r); ok {
			// Skip HTTP-level rate charge on /v1/extract/batch so batch handler can charge accurately per file.
			if g.limiter != nil && r.URL.Path != "/v1/extract/batch" && r.URL.Path != "/v1/health" && r.URL.Path != "/v1/metrics" {
				if allowed, retrySec := g.limiter.AllowN(ownerID, 1); !allowed {
					writeRateLimited(w, retrySec)
					return
				}
			}
			ctx := WithOwnerID(WithAdmin(r.Context(), isAdmin), ownerID)
			next.ServeHTTP(w, r.WithContext(ctx))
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

func writeRateLimited(w http.ResponseWriter, retryAfterSec int) {
	if retryAfterSec < 1 {
		retryAfterSec = 1
	}
	w.Header().Set("Retry-After", itoa(retryAfterSec))
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusTooManyRequests)
	_, _ = w.Write([]byte(`{"error_code":"RATE_LIMITED","error_message":"Limite di richieste per token superato","retryable":true}` + "\n"))
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + (n % 10))
		n /= 10
	}
	return string(buf[i:])
}
