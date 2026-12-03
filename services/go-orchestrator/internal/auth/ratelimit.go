package auth

import (
	"math"
	"sync"
	"time"
)

type bucketState struct {
	tokens   float64
	lastRef  time.Time
	lastSeen time.Time
}

// OwnerLimiter enforces per-owner token-bucket rate limiting and concurrent in-flight quotas.
type OwnerLimiter struct {
	mu          sync.Mutex
	rps         float64
	burst       float64
	maxInFlight int
	buckets     map[string]*bucketState
	inFlight    map[string]int
	lastCleanup time.Time
}

func NewOwnerLimiter(rps float64, burst int, maxInFlight int) *OwnerLimiter {
	if rps > 0 && burst <= 0 {
		burst = max(1, int(math.Ceil(rps*2)))
	}
	return &OwnerLimiter{
		rps:         rps,
		burst:       float64(burst),
		maxInFlight: maxInFlight,
		buckets:     make(map[string]*bucketState),
		inFlight:    make(map[string]int),
		lastCleanup: time.Now(),
	}
}

func (l *OwnerLimiter) RateLimitEnabled() bool {
	return l != nil && l.rps > 0
}

// AllowN consumes `cost` tokens for ownerID. When rejected, returns the ceiling Retry-After in seconds (>=1).
func (l *OwnerLimiter) AllowN(ownerID string, cost int) (bool, int) {
	if l == nil || l.rps <= 0 || ownerID == "" || cost <= 0 {
		return true, 0
	}

	now := time.Now()
	l.mu.Lock()
	defer l.mu.Unlock()

	if now.Sub(l.lastCleanup) > 2*time.Minute {
		for k, b := range l.buckets {
			if now.Sub(b.lastSeen) > 10*time.Minute {
				delete(l.buckets, k)
			}
		}
		l.lastCleanup = now
	}

	b, ok := l.buckets[ownerID]
	if !ok {
		b = &bucketState{
			tokens:   l.burst,
			lastRef:  now,
			lastSeen: now,
		}
		l.buckets[ownerID] = b
	} else {
		elapsed := now.Sub(b.lastRef).Seconds()
		if elapsed > 0 {
			b.tokens = min(l.burst, b.tokens+elapsed*l.rps)
			b.lastRef = now
		}
		b.lastSeen = now
	}

	need := float64(cost)
	if b.tokens >= need {
		b.tokens -= need
		return true, 0
	}

	deficit := need - b.tokens
	retrySec := int(math.Ceil(deficit / l.rps))
	if retrySec < 1 {
		retrySec = 1
	}
	return false, retrySec
}

// AcquireInFlight reserves one concurrent job slot for ownerID when MaxInFlightPerOwner > 0.
func (l *OwnerLimiter) AcquireInFlight(ownerID string) (func(), bool) {
	if l == nil || l.maxInFlight <= 0 || ownerID == "" {
		return func() {}, true
	}

	l.mu.Lock()
	cur := l.inFlight[ownerID]
	if cur >= l.maxInFlight {
		l.mu.Unlock()
		return nil, false
	}
	l.inFlight[ownerID] = cur + 1
	l.mu.Unlock()

	var once sync.Once
	return func() {
		once.Do(func() {
			l.mu.Lock()
			if v := l.inFlight[ownerID]; v <= 1 {
				delete(l.inFlight, ownerID)
			} else {
				l.inFlight[ownerID] = v - 1
			}
			l.mu.Unlock()
		})
	}, true
}
