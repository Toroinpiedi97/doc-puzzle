package cache

import (
	"testing"
	"time"
)

func TestResultCacheLRUAndTTL(t *testing.T) {
	c := NewResultCache(2, 4096, 50*time.Millisecond)

	k1 := Key("swiss_qr_v1", "1.0.0", "sha1", map[string]string{"b": "2", "a": "1"})
	k1Same := Key("swiss_qr_v1", "1.0.0", "sha1", map[string]string{"a": "1", "b": "2"})
	if k1 != k1Same {
		t.Fatal("expected canonical hints ordering to produce identical keys")
	}

	k2 := Key("swiss_qr_v1", "1.0.0", "sha2", nil)
	k3 := Key("swiss_qr_v1", "1.0.0", "sha3", nil)

	c.Set(k1, Entry{SHA256: "sha1", JSONOutput: `{"n":1}`, Confidence: 1})
	c.Set(k2, Entry{SHA256: "sha2", JSONOutput: `{"n":2}`, Confidence: 1})

	// Touch k1 so k2 becomes LRU
	if got, ok := c.Get(k1); !ok || got.SHA256 != "sha1" {
		t.Fatalf("expected cache hit for k1, got ok=%v", ok)
	}

	// Inserting k3 must evict k2 (LRU)
	c.Set(k3, Entry{SHA256: "sha3", JSONOutput: `{"n":3}`, Confidence: 1})
	if _, ok := c.Get(k2); ok {
		t.Fatal("expected k2 to be evicted by LRU")
	}
	if _, ok := c.Get(k1); !ok {
		t.Fatal("expected k1 to remain cached")
	}

	// TTL expiration
	time.Sleep(60 * time.Millisecond)
	if _, ok := c.Get(k1); ok {
		t.Fatal("expected k1 to expire after TTL")
	}
}
