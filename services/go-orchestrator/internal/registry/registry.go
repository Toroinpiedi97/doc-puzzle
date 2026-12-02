package registry

import (
	"encoding/json"
	"slices"
	"sort"
	"sync"
	"sync/atomic"

	"google.golang.org/grpc"

	pb "doc-puzzle/gen/puzzle/v1"
)

type ActiveWorker struct {
	Client pb.ExtractionBlockServiceClient
	Conn   *grpc.ClientConn
	Epoch  uint64
	Port   int
}

type BlockDescriptor struct {
	Name             string          `json:"name"`
	Version          string          `json:"version"`
	Description      string          `json:"description"`
	SupportedMimes   []string        `json:"supported_mimes"`
	MaxConcurrency   int             `json:"max_concurrency"`
	Healthy          bool            `json:"healthy"`
	OutputJSONSchema json.RawMessage `json:"output_json_schema"`
}

type BlockEntry struct {
	descriptor BlockDescriptor
	sem        chan struct{}
	active     atomic.Pointer[ActiveWorker]
	healthy    atomic.Bool
	mu         sync.RWMutex
}

func (e *BlockEntry) Semaphore() chan struct{} {
	return e.sem
}

func (e *BlockEntry) Active() *ActiveWorker {
	return e.active.Load()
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
	d.Healthy = e.healthy.Load()
	return d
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

func (r *Registry) UpsertBlock(desc BlockDescriptor, client pb.ExtractionBlockServiceClient, conn *grpc.ClientConn, port int) *BlockEntry {
	if desc.MaxConcurrency <= 0 {
		desc.MaxConcurrency = 1
	}

	r.mu.Lock()
	entry, exists := r.blocks[desc.Name]
	if !exists {
		entry = &BlockEntry{
			descriptor: desc,
			sem:        make(chan struct{}, desc.MaxConcurrency),
		}
		r.blocks[desc.Name] = entry
	} else {
		entry.mu.Lock()
		entry.descriptor = desc
		entry.mu.Unlock()
	}
	r.mu.Unlock()

	prev := entry.active.Load()
	var nextEpoch uint64 = 1
	if prev != nil {
		nextEpoch = prev.Epoch + 1
	}
	entry.active.Store(&ActiveWorker{
		Client: client,
		Conn:   conn,
		Epoch:  nextEpoch,
		Port:   port,
	})
	entry.healthy.Store(true)
	return entry
}

func (r *Registry) SetBlockHealthy(name string, healthy bool) {
	r.mu.RLock()
	entry := r.blocks[name]
	r.mu.RUnlock()
	if entry != nil {
		entry.healthy.Store(healthy)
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
	entries := make([]*BlockEntry, 0, len(names))
	sort.Strings(names)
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
