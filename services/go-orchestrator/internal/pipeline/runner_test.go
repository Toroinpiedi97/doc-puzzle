package pipeline

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"log/slog"
	"os"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "doc-puzzle/gen/puzzle/v1"
	"doc-puzzle/internal/config"
	"doc-puzzle/internal/registry"
)

type fakeIngest struct {
	sha256 string
	mime   string
}

func (f *fakeIngest) InspectAndPrepare(_ context.Context, _ *pb.InspectAndPrepareRequest, _ ...grpc.CallOption) (*pb.InspectAndPrepareResponse, error) {
	return &pb.InspectAndPrepareResponse{
		Sha256:       f.sha256,
		DetectedMime: f.mime,
		PageCount:    1,
	}, nil
}

type fakeBlock struct {
	fn func(ctx context.Context, req *pb.ExtractRequest) (*pb.ExtractResponse, error)
}

func (f *fakeBlock) Describe(_ context.Context, _ *pb.DescribeRequest, _ ...grpc.CallOption) (*pb.DescribeResponse, error) {
	return &pb.DescribeResponse{Name: "test_block", SupportedMimes: []string{"image/png"}}, nil
}

func (f *fakeBlock) Extract(ctx context.Context, req *pb.ExtractRequest, _ ...grpc.CallOption) (*pb.ExtractResponse, error) {
	return f.fn(ctx, req)
}

type fakeRestarter struct {
	reg         *registry.Registry
	nextClient  pb.ExtractionBlockServiceClient
	restarts    atomic.Int32
	ingestCalls atomic.Int32
}

func (r *fakeRestarter) RestartBlock(_ context.Context, name string, expectedEpoch uint64) error {
	entry, ok := r.reg.Get(name)
	if !ok {
		return nil
	}
	if entry.Active().Epoch != expectedEpoch {
		return nil
	}
	r.restarts.Add(1)
	if r.nextClient != nil {
		r.reg.UpsertBlock(entry.Descriptor(), r.nextClient, nil, 9999)
	}
	return nil
}

func (r *fakeRestarter) RestartIngest(_ context.Context, _ uint64, _ string) error {
	r.ingestCalls.Add(1)
	return nil
}

func TestPerBlockSemaphorePreventsResourceExhaustedAndTimeoutInQueue(t *testing.T) {
	reg := registry.New()
	reg.SetIngest(&fakeIngest{sha256: "abc123", mime: "image/png"}, nil, 1001)

	var concurrent atomic.Int32
	var maxConcurrent atomic.Int32
	block := &fakeBlock{
		fn: func(_ context.Context, _ *pb.ExtractRequest) (*pb.ExtractResponse, error) {
			cur := concurrent.Add(1)
			for {
				prev := maxConcurrent.Load()
				if cur <= prev || maxConcurrent.CompareAndSwap(prev, cur) {
					break
				}
			}
			time.Sleep(120 * time.Millisecond)
			concurrent.Add(-1)
			return &pb.ExtractResponse{BlockName: "swiss_qr_v1", PayloadJson: `{"ok":true}`, Confidence: 1}, nil
		},
	}

	reg.UpsertBlock(registry.BlockDescriptor{
		Name:           "swiss_qr_v1",
		SupportedMimes: []string{"image/png"},
		MaxConcurrency: 1,
	}, block, nil, 1002)

	cfg := config.Default()
	cfg.MaxConcurrency = 4
	cfg.BlockTimeout = 180 * time.Millisecond // Would fail if 2nd request's timer started before semaphore!
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))

	runner := NewRunner(cfg, reg, nil, t.TempDir(), logger)

	var wg sync.WaitGroup
	errs := make(chan error, 2)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			_, err := runner.Execute(context.Background(), JobInput{
				JobID:     "job",
				FileURI:   "file:///tmp/a.png",
				BlockName: "swiss_qr_v1",
			})
			errs <- err
		}(i)
	}
	wg.Wait()
	close(errs)

	for err := range errs {
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	}
	if maxConcurrent.Load() != 1 {
		t.Fatalf("expected maxConcurrent=1, got %d", maxConcurrent.Load())
	}
}

func TestCrashRecoveryAndPoisonPillQuarantine(t *testing.T) {
	reg := registry.New()
	reg.SetIngest(&fakeIngest{sha256: "poison-sha", mime: "image/png"}, nil, 1001)

	crashingBlock := &fakeBlock{
		fn: func(_ context.Context, _ *pb.ExtractRequest) (*pb.ExtractResponse, error) {
			return nil, status.Error(codes.Unavailable, "worker crashed")
		},
	}

	reg.UpsertBlock(registry.BlockDescriptor{
		Name:           "swiss_qr_v1",
		SupportedMimes: []string{"image/png"},
		MaxConcurrency: 1,
	}, crashingBlock, nil, 1002)

	restarter := &fakeRestarter{reg: reg, nextClient: crashingBlock}
	cfg := config.Default()
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	runner := NewRunner(cfg, reg, restarter, t.TempDir(), logger)

	_, err := runner.Execute(context.Background(), JobInput{
		JobID:     "job-poison",
		FileURI:   "file:///tmp/poison.png",
		BlockName: "swiss_qr_v1",
	})

	var pe *PipelineError
	if !errors.As(err, &pe) || pe.Code != "DOCUMENT_QUARANTINED" {
		t.Fatalf("expected DOCUMENT_QUARANTINED, got %v", err)
	}
	if restarter.restarts.Load() != 1 {
		t.Fatalf("expected exactly 1 restart before quarantine, got %d", restarter.restarts.Load())
	}

	// Second attempt on same SHA-256 must fail immediately from quarantine without touching worker
	_, err2 := runner.Execute(context.Background(), JobInput{
		JobID:     "job-poison-2",
		FileURI:   "file:///tmp/poison.png",
		BlockName: "swiss_qr_v1",
	})
	if !errors.As(err2, &pe) || pe.Code != "DOCUMENT_QUARANTINED" {
		t.Fatalf("expected immediate DOCUMENT_QUARANTINED, got %v", err2)
	}
	if restarter.restarts.Load() != 1 {
		t.Fatalf("expected no additional restarts for quarantined doc, got %d", restarter.restarts.Load())
	}
}
