package pipeline

import (
	"sync"
	"time"
)

type Quarantine struct {
	mu      sync.Mutex
	ttl     time.Duration
	entries map[string]time.Time
}

func NewQuarantine(ttl time.Duration) *Quarantine {
	if ttl <= 0 {
		ttl = 15 * time.Minute
	}
	return &Quarantine{
		ttl:     ttl,
		entries: make(map[string]time.Time),
	}
}

func key(blockName, sha256 string) string {
	return blockName + ":" + sha256
}

func (q *Quarantine) IsQuarantined(blockName, sha256 string) bool {
	if sha256 == "" {
		return false
	}
	k := key(blockName, sha256)
	now := time.Now()
	q.mu.Lock()
	defer q.mu.Unlock()
	exp, ok := q.entries[k]
	if !ok {
		return false
	}
	if now.After(exp) {
		delete(q.entries, k)
		return false
	}
	return true
}

func (q *Quarantine) Mark(blockName, sha256 string) {
	if sha256 == "" {
		return
	}
	k := key(blockName, sha256)
	q.mu.Lock()
	q.entries[k] = time.Now().Add(q.ttl)
	q.mu.Unlock()
}
