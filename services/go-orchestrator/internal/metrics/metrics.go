package metrics

import (
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const ringSize = 512

type latencyRing struct {
	mu      sync.Mutex
	samples [ringSize]float64
	count   int
	idx     int
}

func (r *latencyRing) Add(d time.Duration) {
	ms := float64(d.Microseconds()) / 1000.0
	r.mu.Lock()
	r.samples[r.idx] = ms
	r.idx = (r.idx + 1) % ringSize
	if r.count < ringSize {
		r.count++
	}
	r.mu.Unlock()
}

type Percentiles struct {
	Count int     `json:"count"`
	P50Ms float64 `json:"p50_ms"`
	P95Ms float64 `json:"p95_ms"`
	P99Ms float64 `json:"p99_ms"`
}

func (r *latencyRing) Snapshot() Percentiles {
	r.mu.Lock()
	n := r.count
	if n == 0 {
		r.mu.Unlock()
		return Percentiles{}
	}
	buf := make([]float64, n)
	copy(buf, r.samples[:n])
	r.mu.Unlock()

	slices.Sort(buf)
	pct := func(p float64) float64 {
		i := int(float64(n-1) * p)
		return buf[i]
	}
	return Percentiles{
		Count: n,
		P50Ms: pct(0.50),
		P95Ms: pct(0.95),
		P99Ms: pct(0.99),
	}
}

type Collector struct {
	JobsTotal          atomic.Uint64
	JobsFailed         atomic.Uint64
	CacheHits          atomic.Uint64
	CacheMisses        atomic.Uint64
	CoalescedTotal     atomic.Uint64
	WorkerRestarts     atomic.Uint64
	QueueRejectedTotal atomic.Uint64
	InFlight           atomic.Int64

	upload    latencyRing
	queueWait latencyRing
	ingest    latencyRing
	blockWait latencyRing
	extract   latencyRing
	total     latencyRing
}

func NewCollector() *Collector {
	return &Collector{}
}

func (c *Collector) ObserveUpload(d time.Duration)    { c.upload.Add(d) }
func (c *Collector) ObserveQueueWait(d time.Duration) { c.queueWait.Add(d) }
func (c *Collector) ObserveIngest(d time.Duration)    { c.ingest.Add(d) }
func (c *Collector) ObserveBlockWait(d time.Duration) { c.blockWait.Add(d) }
func (c *Collector) ObserveExtract(d time.Duration)   { c.extract.Add(d) }
func (c *Collector) ObserveTotal(d time.Duration)     { c.total.Add(d) }

type Snapshot struct {
	JobsTotal          uint64                 `json:"jobs_total"`
	JobsFailed         uint64                 `json:"jobs_failed"`
	CacheHits          uint64                 `json:"cache_hits"`
	CacheMisses        uint64                 `json:"cache_misses"`
	CacheHitRatio      float64                `json:"cache_hit_ratio"`
	CoalescedTotal     uint64                 `json:"singleflight_coalesced_total"`
	WorkerRestarts     uint64                 `json:"worker_restarts_total"`
	QueueRejectedTotal uint64                 `json:"queue_rejected_total"`
	InFlight           int64                  `json:"in_flight"`
	Latencies          map[string]Percentiles `json:"latencies"`
}

func (c *Collector) Snapshot() Snapshot {
	hits := c.CacheHits.Load()
	misses := c.CacheMisses.Load()
	var ratio float64
	if hits+misses > 0 {
		ratio = float64(hits) / float64(hits+misses)
	}
	return Snapshot{
		JobsTotal:          c.JobsTotal.Load(),
		JobsFailed:         c.JobsFailed.Load(),
		CacheHits:          hits,
		CacheMisses:        misses,
		CacheHitRatio:      ratio,
		CoalescedTotal:     c.CoalescedTotal.Load(),
		WorkerRestarts:     c.WorkerRestarts.Load(),
		QueueRejectedTotal: c.QueueRejectedTotal.Load(),
		InFlight:           c.InFlight.Load(),
		Latencies: map[string]Percentiles{
			"upload":     c.upload.Snapshot(),
			"queue_wait": c.queueWait.Snapshot(),
			"ingest":     c.ingest.Snapshot(),
			"block_wait": c.blockWait.Snapshot(),
			"extract":    c.extract.Snapshot(),
			"total":      c.total.Snapshot(),
		},
	}
}

func (c *Collector) PrometheusText() string {
	s := c.Snapshot()
	var b strings.Builder
	fmt.Fprintf(&b, "doc_puzzle_jobs_total %d\n", s.JobsTotal)
	fmt.Fprintf(&b, "doc_puzzle_jobs_failed_total %d\n", s.JobsFailed)
	fmt.Fprintf(&b, "doc_puzzle_cache_hits_total %d\n", s.CacheHits)
	fmt.Fprintf(&b, "doc_puzzle_cache_misses_total %d\n", s.CacheMisses)
	fmt.Fprintf(&b, "doc_puzzle_singleflight_coalesced_total %d\n", s.CoalescedTotal)
	fmt.Fprintf(&b, "doc_puzzle_worker_restarts_total %d\n", s.WorkerRestarts)
	fmt.Fprintf(&b, "doc_puzzle_queue_rejected_total %d\n", s.QueueRejectedTotal)
	fmt.Fprintf(&b, "doc_puzzle_in_flight %d\n", s.InFlight)
	for stage, pct := range s.Latencies {
		fmt.Fprintf(&b, "doc_puzzle_stage_latency_ms{stage=%q,quantile=\"0.5\"} %.3f\n", stage, pct.P50Ms)
		fmt.Fprintf(&b, "doc_puzzle_stage_latency_ms{stage=%q,quantile=\"0.95\"} %.3f\n", stage, pct.P95Ms)
		fmt.Fprintf(&b, "doc_puzzle_stage_latency_ms{stage=%q,quantile=\"0.99\"} %.3f\n", stage, pct.P99Ms)
	}
	return b.String()
}
