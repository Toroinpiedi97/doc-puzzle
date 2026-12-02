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
	Client pb.ExtractionBlockServiceClient
	Conn   *grpc.ClientConn
	Epoch  uint64
	Port   int
}

type WorkerSlot struct {
	ReplicaID int
	sem       chan struct{}
	active    atomic.Pointer[ActiveWorker]
	healthy   atomic.Bool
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
	Healthy          bool            `json:"healthy"`
	OutputJSONSchema json.RawMessage `json:"output_json_schema"`
}

type BlockEntry struct {
	mu         sync.RWMutex
	descriptor BlockDescriptor
	slots      []*WorkerSlot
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

func (e *BlockEntry) Descriptor() BlockDescriptor {
	e.mu.RLock()
	defer e.mu.RUnlock()
	d := e.descriptor
	healthyCount := 0
	for _, s := range e.slots {
		if s.healthy.Load() {
			healthyCount++
		}
	}
	d.Replicas = len(e.slots)
	d.HealthyReplicas = healthyCount
	d.Healthy = healthyCount > 0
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
			// First pass: prefer healthy replicas with an immediately available concurrency slot
			for i := 0; i < n; i++ {
				slot := slots[(start+i)%n]
				if !slot.healthy.Load() || slot.active.Load() == nil {
					continue
				}
				select {
				case slot.sem <- struct{}{}:
					return slot, e.makeRelease(slot), nil
				default:
				}
			}
			// Second pass: if no healthy replica was free, allow any active replica (e.g. during transient probe)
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

		select {
		case <-e.notifyCh:
		case <-time.After(15 * time.Millisecond):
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
	Client pb.IngestServiceClient
	Conn   *grpc.ClientConn
	Epoch  uint64
	Port   int
}

func New() *Registry {
	return &Registry{
		blocks: make(map[string]*BlockEntry),
	}
}

func (r *Registry) SetIngest(client pb.IngestServiceClient, conn *grpc.ClientConn, port int) uint64 {
	prev := r.ingest.Load()
	var nextEpoch uint64 = 1
	if prev != nil {
		nextEpoch = prev.Epoch + 1
	}
	r.ingest.Store(&ActiveIngest{
		Client: client,
		Conn:   conn,
		Epoch:  nextEpoch,
		Port:   port,
	})
	return nextEpoch
}

func (r *Registry) Ingest() *ActiveIngest {
	return r.ingest.Load()
}

// UpsertBlock registers or updates replica 0 of a block (convenience wrapper).
func (r *Registry) UpsertBlock(desc BlockDescriptor, client pb.ExtractionBlockServiceClient, conn *grpc.ClientConn, port int) *BlockEntry {
	entry, _ := r.UpsertReplica(desc, 0, client, conn, port)
	return entry
}

// UpsertReplica registers or atomically swaps a specific replica in the block's worker pool.
func (r *Registry) UpsertReplica(desc BlockDescriptor, replicaID int, client pb.ExtractionBlockServiceClient, conn *grpc.ClientConn, port int) (*BlockEntry, uint64) {
	if desc.MaxConcurrency <= 0 {
		desc.MaxConcurrency = 1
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

	prev := slot.active.Load()
	var nextEpoch uint64 = 1
	if prev != nil {
		nextEpoch = prev.Epoch + 1
	}
	slot.active.Store(&ActiveWorker{
		Client: client,
		Conn:   conn,
		Epoch:  nextEpoch,
		Port:   port,
	})
	slot.healthy.Store(true)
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
