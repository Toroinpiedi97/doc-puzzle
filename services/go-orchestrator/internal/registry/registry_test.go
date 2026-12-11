package registry

import (
	"context"
	"testing"
	"time"
)

func TestMonotonicEpochAndClearReplicaIfEpochWait(t *testing.T) {
	reg := New()
	desc := BlockDescriptor{
		Name:           "swiss_qr_v1",
		SupportedMimes: []string{"image/png"},
		MaxConcurrency: 1,
	}

	entry, ep1 := reg.UpsertReplica(desc, 0, nil, nil, 1001)
	if ep1 != 1 {
		t.Fatalf("expected initial epoch 1, got %d", ep1)
	}

	// Wrong epoch must not detach active worker
	if reg.ClearReplicaIfEpoch("swiss_qr_v1", 0, 999) {
		t.Fatal("ClearReplicaIfEpoch cleared mismatched epoch")
	}
	if entry.Slots()[0].Active() == nil {
		t.Fatal("active worker should still be present after mismatched ClearReplicaIfEpoch")
	}

	// Matching epoch detaches active worker so AcquireSlot waits instead of returning a closed conn
	if !reg.ClearReplicaIfEpoch("swiss_qr_v1", 0, ep1) {
		t.Fatal("expected ClearReplicaIfEpoch to detach epoch 1")
	}
	if entry.Slots()[0].Active() != nil {
		t.Fatal("expected active worker to be nil after ClearReplicaIfEpoch")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	acquired := make(chan uint64, 1)
	go func() {
		slot, release, err := entry.AcquireSlot(ctx)
		if err != nil {
			return
		}
		defer release()
		if w := slot.Active(); w != nil {
			acquired <- w.Epoch
		}
	}()

	time.Sleep(40 * time.Millisecond)
	select {
	case ep := <-acquired:
		t.Fatalf("AcquireSlot returned while all slots were detached (epoch=%d)", ep)
	default:
	}

	// Re-inserting after ClearReplica must advance epoch monotonically (2, never reset to 1)
	_, ep2 := reg.UpsertReplica(desc, 0, nil, nil, 1002)
	if ep2 != 2 {
		t.Fatalf("expected monotonic epoch 2 after ClearReplica, got %d", ep2)
	}

	select {
	case gotEp := <-acquired:
		if gotEp != ep2 {
			t.Fatalf("expected AcquireSlot to wake with epoch %d, got %d", ep2, gotEp)
		}
	case <-ctx.Done():
		t.Fatal("AcquireSlot did not wake after replacement replica registered")
	}
}
