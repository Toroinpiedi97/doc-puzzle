package gateway

import (
	"context"
	"sync"
	"testing"
	"time"
)

func TestBrokerRaceFreePublishUnsubscribeAndOwnerIsolation(t *testing.T) {
	b := NewEventBroker(10 * time.Minute)
	defer b.Close()

	_, cancel := context.WithCancel(context.Background())
	b.CreateJob("job-1", "owner-A", cancel)
	b.Publish(JobEvent{JobID: "job-1", Status: StatusQueued})

	// Different owner cannot subscribe or see snapshot
	if _, _, _, ok := b.Subscribe("job-1", "owner-B", 0); ok {
		t.Fatal("expected owner-B subscribe to fail")
	}
	if _, ok := b.GetSnapshot("job-1", "owner-B"); ok {
		t.Fatal("expected owner-B snapshot to fail")
	}

	// Concurrent publish and unsubscribe must never panic under -race
	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _, unsub, ok := b.Subscribe("job-1", "owner-A", 0)
			if ok {
				time.Sleep(2 * time.Millisecond)
				unsub()
			}
		}()
	}
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			b.Publish(JobEvent{JobID: "job-1", Status: StatusProcessing})
		}()
	}
	wg.Wait()

	b.Publish(JobEvent{JobID: "job-1", Status: StatusCompleted, Payload: []byte(`{"ok":true}`)})

	past, _, unsub, ok := b.Subscribe("job-1", "owner-A", 1)
	if !ok {
		t.Fatal("expected subscribe after completion to succeed")
	}
	defer unsub()
	if len(past) == 0 || past[len(past)-1].Status != StatusCompleted {
		t.Fatalf("expected replay after seq=1 to end with COMPLETED, got %+v", past)
	}
}
