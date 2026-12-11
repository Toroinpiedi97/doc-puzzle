package registry

import (
	"context"
	"encoding/json"
	"slices"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"

	pb "doc-puzzle/gen/puzzle/v1"
)

type ActiveWorker struct {
	Client        pb.ExtractionBlockServiceClient
	Conn          *grpc.ClientConn
	Epoch         uint64
	Port          int
	Endpoint      string
	WorkerPID     int
	inFlight      atomic.Int64
	jobsCompleted atomic.Int64
}

func (w *ActiveWorker) BeginInFlight() {
	w.inFlight.Add(1)
}

func (w *ActiveWorker) EndInFlight(recordCompleted bool) {
	w.inFlight.Add(-1)
	if recordCompleted {
		w.jobsCompleted.Add(1)
	}
}

func (w *ActiveWorker) InFlight() int64 {
	return w.inFlight.Load()
}

func (w *ActiveWorker) JobsCompleted() int64 {
	return w.jobsCompleted.Load()
}

type WorkerSlot struct {
	ReplicaID int
	sem       chan struct{}
	active    atomic.Pointer[ActiveWorker]
	healthy   atomic.Bool
	epoch     atomic.Uint64
}

func (s *WorkerSlot) Active() *ActiveWorker {
	return s.active.Load()
}

func (s *WorkerSlot) Healthy() bool {
	return s.healthy.Load()
}

type BlockDescriptor struct {
	Name             string          `json:"name"`
	Version          string          `json:"version"`
	Description      string          `json:"description"`
	SupportedMimes   []string        `json:"supported_mimes"`
	MaxConcurrency   int             `json:"max_concurrency"`
	Replicas         int             `json:"replicas"`
	HealthyReplicas  int             `json:"healthy_replicas"`
	NeedsText        bool            `json:"needs_text"`
	Startup          string          `json:"startup"` // "eager" | "lazy"
	State            string          `json:"state"`   // "RUNNING" | "SLEEPING" | "DEGRADED"
	Healthy          bool            `json:"healthy"`
	OutputJSONSchema json.RawMessage `json:"output_json_schema"`
}

type BlockEntry struct {
	mu         sync.RWMutex
	descriptor BlockDescriptor
	slots      []*WorkerSlot
	sleeping   atomic.Bool
	inFlight   atomic.Int64
	lastUsed   atomic.Int64
	nextIdx    atomic.Uint64
	notifyCh   chan struct{}
}

func (e *BlockEntry) Active() *ActiveWorker {
	e.mu.RLock()
	defer e.mu.RUnlock()
	for _, s := range e.slots {
		if s.healthy.Load() {
			if w := s.active.Load(); w != nil {
				return w
			}
		}
	}
	if len(e.slots) > 0 {
		return e.slots[0].active.Load()
	}
	return nil
}

func (e *BlockEntry) NeedsText() bool {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.descriptor.NeedsText
}

func (e *BlockEntry) Version() string {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.descriptor.Version
}

func (e *BlockEntry) SupportsMime(mime string) bool {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return slices.Contains(e.descriptor.SupportedMimes, mime)
}

func (e *BlockEntry) IsSleeping() bool {
	return e.sleeping.Load()
}

func (e *BlockEntry) MarkUsed() {
	e.lastUsed.Store(time.Now().UnixNano())
}

func (e *BlockEntry) LastUsed() time.Time {
	ns := e.lastUsed.Load()
	if ns == 0 {
		return time.Time{}
	}
	return time.Unix(0, ns)
}

func (e *BlockEntry) BeginInFlight() {
	e.inFlight.Add(1)
	e.MarkUsed()
}

func (e *BlockEntry) EndInFlight() {
	e.inFlight.Add(-1)
	e.MarkUsed()
}

func (e *BlockEntry) InFlight() int64 {
	return e.inFlight.Load()
}

func (e *BlockEntry) Descriptor() BlockDescriptor {
	e.mu.RLock()
	defer e.mu.RUnlock()
	d := e.descriptor
	if d.Startup == "" {
		d.Startup = "eager"
	}
	if e.sleeping.Load() {
		d.Replicas = 0
		d.HealthyReplicas = 0
		d.State = "SLEEPING"
		d.Healthy = true // Sleeping lazy blocks are ready to wake on demand
		return d
	}

	healthyCount := 0
	for _, s := range e.slots {
		if s.healthy.Load() {
			healthyCount++
		}
	}
	d.Replicas = len(e.slots)
	d.HealthyReplicas = healthyCount
	d.Healthy = healthyCount > 0
	if healthyCount > 0 {
		d.State = "RUNNING"
	} else {
		d.State = "DEGRADED"
	}
	return d
}

// AcquireSlot reserves a concurrency permit on a healthy worker replica using round-robin + least-busy selection.
func (e *BlockEntry) AcquireSlot(ctx context.Context) (*WorkerSlot, func(), error) {
	for {
		e.mu.RLock()
		slots := e.slots
		n := len(slots)
		e.mu.RUnlock()

		if n > 0 {
			start := int(e.nextIdx.Add(1)-1) % n
			anyHealthy := false
			for i := 0; i < n; i++ {
				slot := slots[(start+i)%n]
				if !slot.healthy.Load() || slot.active.Load() == nil {
					continue
				}
				anyHealthy = true
				select {
				case slot.sem <- struct{}{}:
					return slot, e.makeRelease(slot), nil
				default:
				}
			}
			// Only fall back to non-healthy slots if NO healthy replica exists and active is still non-nil.
			if !anyHealthy {
				for i := 0; i < n; i++ {
					slot := slots[(start+i)%n]
					if slot.active.Load() == nil {
						continue
					}
					select {
					case slot.sem <- struct{}{}:
						return slot, e.makeRelease(slot), nil
					default:
					}
				}
			}
		}

		select {
		case <-e.notifyCh:
		case <-time.After(10 * time.Millisecond):
		case <-ctx.Done():
			return nil, nil, ctx.Err()
		}
	}
}

func (e *BlockEntry) makeRelease(slot *WorkerSlot) func() {
	var once sync.Once
	return func() {
		once.Do(func() {
			<-slot.sem
			e.signalAvailable()
		})
	}
}

func (e *BlockEntry) signalAvailable() {
	select {
	case e.notifyCh <- struct{}{}:
	default:
	}
}

type Registry struct {
	mu     sync.RWMutex
	blocks map[string]*BlockEntry
	ingest atomic.Pointer[ActiveIngest]
}

type ActiveIngest struct {
	Client    pb.IngestServiceClient
	Conn      *grpc.ClientConn
	Epoch     uint64
	Port      int
	Endpoint  string
	WorkerPID int
}

func New() *Registry {
	return &Registry{
		blocks: make(map[string]*BlockEntry),
	}
}

func (r *Registry) SetIngest(client pb.IngestServiceClient, conn *grpc.ClientConn, port int) uint64 {
	return r.SetIngestDetails(client, conn, port, "", 0)
}

func (r *Registry) SetIngestEndpoint(client pb.IngestServiceClient, conn *grpc.ClientConn, port int, endpoint string) uint64 {
	return r.SetIngestDetails(client, conn, port, endpoint, 0)
}

func (r *Registry) SetIngestDetails(client pb.IngestServiceClient, conn *grpc.ClientConn, port int, endpoint string, workerPID int) uint64 {
	prev := r.ingest.Load()
	var nextEpoch uint64 = 1
	if prev != nil {
		nextEpoch = prev.Epoch + 1
	}
	r.ingest.Store(&ActiveIngest{
		Client:    client,
		Conn:      conn,
		Epoch:     nextEpoch,
		Port:      port,
		Endpoint:  endpoint,
		WorkerPID: workerPID,
	})
	return nextEpoch
}

func (r *Registry) Ingest() *ActiveIngest {
	return r.ingest.Load()
}

// RegisterLazyBlock registers a lazy block's static metadata and JSON Schema without spawning any worker process.
func (r *Registry) RegisterLazyBlock(desc BlockDescriptor) *BlockEntry {
	if desc.MaxConcurrency <= 0 {
		desc.MaxConcurrency = 1
	}
	desc.Startup = "lazy"
	desc.State = "SLEEPING"
	desc.Healthy = true

	r.mu.Lock()
	entry, exists := r.blocks[desc.Name]
	if !exists {
		entry = &BlockEntry{
			descriptor: desc,
			notifyCh:   make(chan struct{}, 1),
		}
		r.blocks[desc.Name] = entry
	} else {
		entry.mu.Lock()
		entry.descriptor = desc
		entry.slots = nil
		entry.mu.Unlock()
	}
	r.mu.Unlock()

	entry.sleeping.Store(true)
	return entry
}

// MarkSleeping transitions a lazy block back to SLEEPING after its idle replicas are stopped.
func (r *Registry) MarkSleeping(name string) {
	r.mu.RLock()
	entry := r.blocks[name]
	r.mu.RUnlock()
	if entry == nil {
		return
	}
	entry.mu.Lock()
	entry.slots = nil
	entry.mu.Unlock()
	entry.sleeping.Store(true)
}

// RemoveBlock unregisters a block (used during hot-reload when a block directory is deleted).
func (r *Registry) RemoveBlock(name string) *BlockEntry {
	r.mu.Lock()
	entry := r.blocks[name]
	delete(r.blocks, name)
	r.mu.Unlock()
	if entry != nil {
		entry.mu.Lock()
		for _, s := range entry.slots {
			s.healthy.Store(false)
		}
		entry.mu.Unlock()
	}
	return entry
}

func (e *BlockEntry) Slots() []*WorkerSlot {
	e.mu.RLock()
	defer e.mu.RUnlock()
	out := make([]*WorkerSlot, len(e.slots))
	copy(out, e.slots)
	return out
}

func (r *Registry) UpsertBlock(desc BlockDescriptor, client pb.ExtractionBlockServiceClient, conn *grpc.ClientConn, port int) *BlockEntry {
	entry, _ := r.UpsertReplica(desc, 0, client, conn, port)
	return entry
}

func (r *Registry) UpsertReplica(desc BlockDescriptor, replicaID int, client pb.ExtractionBlockServiceClient, conn *grpc.ClientConn, port int) (*BlockEntry, uint64) {
	return r.UpsertReplicaDetails(desc, replicaID, client, conn, port, "", 0)
}

func (r *Registry) UpsertReplicaEndpoint(desc BlockDescriptor, replicaID int, client pb.ExtractionBlockServiceClient, conn *grpc.ClientConn, port int, endpoint string) (*BlockEntry, uint64) {
	return r.UpsertReplicaDetails(desc, replicaID, client, conn, port, endpoint, 0)
}

func (r *Registry) UpsertReplicaDetails(desc BlockDescriptor, replicaID int, client pb.ExtractionBlockServiceClient, conn *grpc.ClientConn, port int, endpoint string, workerPID int) (*BlockEntry, uint64) {
	if desc.MaxConcurrency <= 0 {
		desc.MaxConcurrency = 1
	}
	if desc.Startup == "" {
		desc.Startup = "eager"
	}
	if replicaID < 0 {
		replicaID = 0
	}

	r.mu.Lock()
	entry, exists := r.blocks[desc.Name]
	if !exists {
		entry = &BlockEntry{
			descriptor: desc,
			notifyCh:   make(chan struct{}, 1),
		}
		r.blocks[desc.Name] = entry
	}
	r.mu.Unlock()

	entry.mu.Lock()
	if entry.descriptor.Startup == "lazy" {
		desc.Startup = "lazy"
	}
	entry.descriptor = desc
	var slot *WorkerSlot
	for _, s := range entry.slots {
		if s.ReplicaID == replicaID {
			slot = s
			break
		}
	}
	if slot == nil {
		slot = &WorkerSlot{
			ReplicaID: replicaID,
			sem:       make(chan struct{}, desc.MaxConcurrency),
		}
		entry.slots = append(entry.slots, slot)
	}
	entry.mu.Unlock()

	nextEpoch := slot.epoch.Add(1)
	slot.active.Store(&ActiveWorker{
		Client:    client,
		Conn:      conn,
		Epoch:     nextEpoch,
		Port:      port,
		Endpoint:  endpoint,
		WorkerPID: workerPID,
	})
	slot.healthy.Store(true)
	entry.sleeping.Store(false)
	entry.MarkUsed()
	entry.signalAvailable()
	return entry, nextEpoch
}

func (r *Registry) SetBlockHealthy(name string, healthy bool) {
	r.SetReplicaHealthy(name, 0, healthy)
}

func (r *Registry) SetReplicaHealthy(name string, replicaID int, healthy bool) {
	r.mu.RLock()
	entry := r.blocks[name]
	r.mu.RUnlock()
	if entry == nil {
		return
	}
	entry.mu.RLock()
	for _, s := range entry.slots {
		if s.ReplicaID == replicaID {
			s.healthy.Store(healthy)
			break
		}
	}
	entry.mu.RUnlock()
	if healthy {
		entry.signalAvailable()
	}
}

func (r *Registry) ClearReplica(name string, replicaID int) {
	r.mu.RLock()
	entry := r.blocks[name]
	r.mu.RUnlock()
	if entry == nil {
		return
	}
	entry.mu.RLock()
	for _, s := range entry.slots {
		if s.ReplicaID == replicaID {
			s.healthy.Store(false)
			s.active.Store(nil)
			break
		}
	}
	entry.mu.RUnlock()
	entry.signalAvailable()
}

// ClearReplicaIfEpoch atomically detaches the active worker only if its epoch matches,
// preventing callers from acquiring a slot whose gRPC connection is already closing/closed
// while never clobbering a freshly swapped replacement worker.
func (r *Registry) ClearReplicaIfEpoch(name string, replicaID int, epoch uint64) bool {
	r.mu.RLock()
	entry := r.blocks[name]
	r.mu.RUnlock()
	if entry == nil {
		return false
	}
	cleared := false
	entry.mu.RLock()
	for _, s := range entry.slots {
		if s.ReplicaID == replicaID {
			if cur := s.active.Load(); cur != nil && cur.Epoch == epoch {
				if s.active.CompareAndSwap(cur, nil) {
					s.healthy.Store(false)
					cleared = true
				}
			}
			break
		}
	}
	entry.mu.RUnlock()
	if cleared {
		entry.signalAvailable()
	}
	return cleared
}

func (r *Registry) Get(name string) (*BlockEntry, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	e, ok := r.blocks[name]
	return e, ok
}

func (r *Registry) List() []BlockDescriptor {
	r.mu.RLock()
	names := make([]string, 0, len(r.blocks))
	for name := range r.blocks {
		names = append(names, name)
	}
	sort.Strings(names)
	entries := make([]*BlockEntry, 0, len(names))
	for _, n := range names {
		entries = append(entries, r.blocks[n])
	}
	r.mu.RUnlock()

	out := make([]BlockDescriptor, 0, len(entries))
	for _, e := range entries {
		out = append(out, e.Descriptor())
	}
	return out
}
