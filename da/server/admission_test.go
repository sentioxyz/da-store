package server

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	pb "github.com/sentioxyz/arbiter-proto/gen/pb"
	"github.com/sentioxyz/da-store/da/core"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestLimitedPutReceiverTimeoutAlwaysWinsClosedResults(t *testing.T) {
	deadlineCtx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()
	<-deadlineCtx.Done()
	for name, timeout := range map[string]struct {
		ctx  context.Context
		idle time.Duration
	}{
		"total deadline": {ctx: deadlineCtx, idle: time.Second},
		"no progress":    {ctx: context.Background(), idle: -time.Second},
	} {
		t.Run(name, func(t *testing.T) {
			for iteration := range 100 {
				results := make(chan putReceiveResult)
				close(results)
				receiver := &limitedPutReceiver{ctx: timeout.ctx, idle: timeout.idle, results: results}
				_, err := receiver.Recv()
				if !errors.Is(err, context.DeadlineExceeded) || status.Code(rpcError(err)) != codes.DeadlineExceeded {
					t.Fatalf("iteration %d Recv error = %v, want gRPC DEADLINE_EXCEEDED (never clean EOF)", iteration, err)
				}
			}
		})
	}
}

type fakePutStream struct {
	grpc.ServerStream
	recv func() (*pb.PutPayloadFrame, error)
}

func (s *fakePutStream) Recv() (*pb.PutPayloadFrame, error)      { return s.recv() }
func (s *fakePutStream) SendAndClose(*pb.PutPayloadResult) error { return nil }

// TestLimitedPutReceiverFrameRacingIdleTimerIsProgress drives the real pump
// goroutine: a frame already parked on the results channel when the idle
// timer fires IS progress and must be delivered, never discarded as
// DEADLINE_EXCEEDED. A subsequent Recv with no frame pending must still trip
// the no-progress timeout.
func TestLimitedPutReceiverFrameRacingIdleTimerIsProgress(t *testing.T) {
	for iteration := range 25 {
		frame := &pb.PutPayloadFrame{}
		blockForever := make(chan struct{})
		delivered := false
		stream := &fakePutStream{recv: func() (*pb.PutPayloadFrame, error) {
			if !delivered {
				delivered = true
				return frame, nil
			}
			<-blockForever
			return nil, io.EOF
		}}
		ctx, cancel := context.WithCancel(context.Background())
		receiver := newLimitedPutReceiver(ctx, time.Nanosecond, stream)
		time.Sleep(5 * time.Millisecond) // pump parks the frame on the unbuffered channel
		got, err := receiver.Recv()
		if err != nil || got != frame {
			t.Fatalf("iteration %d: Recv = %v, %v; a frame racing the idle timer must be delivered", iteration, got, err)
		}
		if _, err := receiver.Recv(); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("iteration %d: no-progress Recv error = %v, want DeadlineExceeded", iteration, err)
		}
		cancel()
		close(blockForever)
	}
}

func TestResourceDefaultsAreConsensusSnapshot(t *testing.T) {
	got := withResourceDefaults(core.Limits{})
	if got.MaxConcurrentPutsGlobal != 32 || got.MaxConcurrentPutsPeer != 8 ||
		got.MaxConcurrentFetchGlobal != 64 || got.MaxConcurrentFetchPeer != 16 ||
		got.FetchSpecBudget != 30*time.Second ||
		got.PutNoProgressTimeout != 45*time.Second || got.PutMaxDuration != 15*time.Minute {
		t.Fatalf("resource defaults = %+v", got)
	}
}

func TestAdmissionLimiterGroupsByPeerKey(t *testing.T) {
	limiter := newAdmissionLimiter(2, 1)
	releaseA, ok := limiter.acquire("peer-a")
	if !ok {
		t.Fatal("first peer-a acquire rejected")
	}
	if _, ok := limiter.acquire("peer-a"); ok {
		t.Fatal("second peer-a acquire passed per-peer limit")
	}
	releaseB, ok := limiter.acquire("peer-b")
	if !ok {
		t.Fatal("peer-b acquire rejected before global limit")
	}
	if _, ok := limiter.acquire("peer-c"); ok {
		t.Fatal("peer-c acquire passed global limit")
	}
	releaseA()
	releaseB()
	if release, ok := limiter.acquire("peer-a"); !ok {
		t.Fatal("slot was not released")
	} else {
		release()
	}
}
