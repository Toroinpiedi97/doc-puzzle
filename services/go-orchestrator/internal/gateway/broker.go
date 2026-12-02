package gateway

import (
	"context"
	"encoding/json"
	"sync"
	"time"

	"doc-puzzle/internal/pipeline"
)

type JobStatus string

const (
	StatusQueued     JobStatus = "QUEUED"
	StatusProcessing JobStatus = "PROCESSING"
	StatusCompleted  JobStatus = "COMPLETED"
	StatusFailed     JobStatus = "FAILED"
	StatusCanceled   JobStatus = "CANCELED"
)

func (s JobStatus) IsTerminal() bool {
	return s == StatusCompleted || s == StatusFailed || s == StatusCanceled
}

type JobEvent struct {
	JobID      string                 `json:"job_id"`
	Seq        uint64                 `json:"seq"`
	Status     JobStatus              `json:"status"`
	BlockName  string                 `json:"block_name,omitempty"`
	SHA256     string                 `json:"sha256,omitempty"`
	Payload    json.RawMessage        `json:"payload,omitempty"`
	Confidence float32                `json:"confidence,omitempty"`
	Timings    *pipeline.StageTimings `json:"timings,omitempty"`
	ErrorCode  string                 `json:"error_code,omitempty"`
	ErrorMsg   string                 `json:"error_message,omitempty"`
	Retryable  bool                   `json:"retryable,omitempty"`
	Timestamp  time.Time              `json:"timestamp"`
}

type subscriber struct {
	ch     chan JobEvent
	closed bool
}

type jobRecord struct {
	ownerID    string
	events     []JobEvent
	nextSeq    uint64
	subs       []*subscriber
	cancel     context.CancelFunc
	terminal   bool
	finishedAt time.Time
}

type EventBroker struct {
	mu      sync.RWMutex
	jobs    map[string]*jobRecord
	ttl     time.Duration
	stopGC  chan struct{}
	gcOnce  sync.Once
}

func NewEventBroker(ttl time.Duration) *EventBroker {
	if ttl <= 0 {
		ttl = 30 * time.Minute
	}
	b := &EventBroker{
		jobs:   make(map[string]*jobRecord),
		ttl:    ttl,
		stopGC: make(chan struct{}),
	}
	go b.evictLoop()
	return b
}

func (b *EventBroker) Close() {
	b.gcOnce.Do(func() {
		close(b.stopGC)
	})
}

func (b *EventBroker) CreateJob(jobID, ownerID string, cancel context.CancelFunc) {
	b.mu.Lock()
	b.jobs[jobID] = &jobRecord{
		ownerID: ownerID,
		cancel:  cancel,
	}
	b.mu.Unlock()
}

func (b *EventBroker) CancelJob(jobID, ownerID string) (bool, bool) {
	b.mu.RLock()
	rec, ok := b.jobs[jobID]
	if !ok || rec.ownerID != ownerID {
		b.mu.RUnlock()
		return false, false
	}
	cancel := rec.cancel
	terminal := rec.terminal
	b.mu.RUnlock()

	if cancel != nil && !terminal {
		cancel()
	}
	return true, terminal
}

func (b *EventBroker) GetSnapshot(jobID, ownerID string) (JobEvent, bool) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	rec, ok := b.jobs[jobID]
	if !ok || rec.ownerID != ownerID || len(rec.events) == 0 {
		return JobEvent{}, false
	}
	return rec.events[len(rec.events)-1], true
}

func (b *EventBroker) ExistsForOwner(jobID, ownerID string) bool {
	b.mu.RLock()
	defer b.mu.RUnlock()
	rec, ok := b.jobs[jobID]
	return ok && rec.ownerID == ownerID
}

// Publish appends an event with a monotonic seq and fans out under lock.
// Subscribers are never closed by unsub; slow subscribers on terminal events
// are closed by the publisher to force reconnect & replay from history.
func (b *EventBroker) Publish(ev JobEvent) {
	ev.Timestamp = time.Now().UTC()

	b.mu.Lock()
	defer b.mu.Unlock()

	rec, ok := b.jobs[ev.JobID]
	if !ok {
		return
	}
	if rec.terminal {
		return
	}

	rec.nextSeq++
	ev.Seq = rec.nextSeq
	rec.events = append(rec.events, ev)

	isTerm := ev.Status.IsTerminal()
	if isTerm {
		rec.terminal = true
		rec.finishedAt = ev.Timestamp
	}

	kept := rec.subs[:0]
	for _, sub := range rec.subs {
		if sub.closed {
			continue
		}
		select {
		case sub.ch <- ev:
			kept = append(kept, sub)
		default:
			if isTerm {
				// Never silently drop terminal events: close channel to force reconnect.
				close(sub.ch)
				sub.closed = true
			} else {
				kept = append(kept, sub)
			}
		}
	}
	rec.subs = kept
}

func (b *EventBroker) Subscribe(jobID, ownerID string, afterSeq uint64) (past []JobEvent, ch <-chan JobEvent, unsub func(), ok bool) {
	sub := &subscriber{ch: make(chan JobEvent, 32)}

	b.mu.Lock()
	rec, exists := b.jobs[jobID]
	if !exists || rec.ownerID != ownerID {
		b.mu.Unlock()
		return nil, nil, nil, false
	}

	for _, ev := range rec.events {
		if ev.Seq > afterSeq {
			past = append(past, ev)
		}
	}
	if !rec.terminal {
		rec.subs = append(rec.subs, sub)
	} else {
		close(sub.ch)
		sub.closed = true
	}
	b.mu.Unlock()

	unsub = func() {
		b.mu.Lock()
		defer b.mu.Unlock()
		r, exists := b.jobs[jobID]
		if !exists {
			return
		}
		for i, s := range r.subs {
			if s == sub {
				r.subs = append(r.subs[:i], r.subs[i+1:]...)
				break
			}
		}
		// Never close sub.ch from unsub to avoid send-on-closed-channel races.
		sub.closed = true
	}
	return past, sub.ch, unsub, true
}

func (b *EventBroker) evictLoop() {
	ticker := time.NewTicker(1 * time.Minute)
	defer ticker.Stop()
	for {
		select {
		case <-b.stopGC:
			return
		case now := <-ticker.C:
			b.mu.Lock()
			for id, rec := range b.jobs {
				if rec.terminal && now.Sub(rec.finishedAt) > b.ttl {
					delete(b.jobs, id)
				}
			}
			b.mu.Unlock()
		}
	}
}
