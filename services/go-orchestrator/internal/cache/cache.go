package cache

import (
	"container/list"
	"crypto/sha256"
	"encoding/hex"
	"sort"
	"strings"
	"sync"
	"time"
)

type Entry struct {
	SHA256     string
	MIME       string
	JSONOutput string
	Confidence float32
}

type cacheItem struct {
	key       string
	entry     Entry
	sizeBytes int
	expiresAt time.Time
}

type ResultCache struct {
	mu         sync.Mutex
	maxEntries int
	maxBytes   int
	ttl        time.Duration
	curBytes   int
	ll         *list.List
	items      map[string]*list.Element
}

func NewResultCache(maxEntries, maxBytes int, ttl time.Duration) *ResultCache {
	if maxEntries <= 0 || ttl <= 0 {
		return &ResultCache{maxEntries: 0}
	}
	if maxBytes <= 0 {
		maxBytes = 32 * 1024 * 1024
	}
	return &ResultCache{
		maxEntries: maxEntries,
		maxBytes:   maxBytes,
		ttl:        ttl,
		ll:         list.New(),
		items:      make(map[string]*list.Element, maxEntries),
	}
}

func (c *ResultCache) Enabled() bool {
	return c != nil && c.maxEntries > 0
}

// Key builds a deterministic cache key from block name, version, file SHA-256, and sorted hints.
func Key(blockName, blockVersion, fileSHA256 string, hints map[string]string) string {
	var b strings.Builder
	b.WriteString(blockName)
	b.WriteByte('|')
	b.WriteString(blockVersion)
	b.WriteByte('|')
	b.WriteString(fileSHA256)
	if len(hints) > 0 {
		keys := make([]string, 0, len(hints))
		for k := range hints {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			b.WriteByte('|')
			b.WriteString(k)
			b.WriteByte('=')
			b.WriteString(hints[k])
		}
	}
	sum := sha256.Sum256([]byte(b.String()))
	return hex.EncodeToString(sum[:])
}

func (c *ResultCache) Get(key string) (Entry, bool) {
	if !c.Enabled() || key == "" {
		return Entry{}, false
	}
	now := time.Now()
	c.mu.Lock()
	defer c.mu.Unlock()

	elem, ok := c.items[key]
	if !ok {
		return Entry{}, false
	}
	item := elem.Value.(*cacheItem)
	if now.After(item.expiresAt) {
		c.removeElement(elem)
		return Entry{}, false
	}
	c.ll.MoveToFront(elem)
	return item.entry, true
}

func (c *ResultCache) Set(key string, entry Entry) {
	if !c.Enabled() || key == "" {
		return
	}
	sz := len(entry.JSONOutput) + len(entry.SHA256) + len(entry.MIME) + 64
	if sz > c.maxBytes {
		return
	}
	now := time.Now()
	c.mu.Lock()
	defer c.mu.Unlock()

	if elem, ok := c.items[key]; ok {
		old := elem.Value.(*cacheItem)
		c.curBytes -= old.sizeBytes
		old.entry = entry
		old.sizeBytes = sz
		old.expiresAt = now.Add(c.ttl)
		c.curBytes += sz
		c.ll.MoveToFront(elem)
	} else {
		elem := c.ll.PushFront(&cacheItem{
			key:       key,
			entry:     entry,
			sizeBytes: sz,
			expiresAt: now.Add(c.ttl),
		})
		c.items[key] = elem
		c.curBytes += sz
	}

	for c.ll.Len() > c.maxEntries || c.curBytes > c.maxBytes {
		oldest := c.ll.Back()
		if oldest == nil {
			break
		}
		c.removeElement(oldest)
	}
}

func (c *ResultCache) Len() int {
	if !c.Enabled() {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.ll.Len()
}

func (c *ResultCache) removeElement(elem *list.Element) {
	c.ll.Remove(elem)
	item := elem.Value.(*cacheItem)
	delete(c.items, item.key)
	c.curBytes -= item.sizeBytes
}
