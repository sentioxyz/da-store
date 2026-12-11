package server

import (
	"context"
	"io"
	"sync"
	"time"

	pb "github.com/sentioxyz/arbiter-proto/gen/pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/peer"
)

type admissionLimiter struct {
	mu        sync.Mutex
	global    uint32
	globalMax uint32
	peerMax   uint32
	peers     map[string]uint32
}

func newAdmissionLimiter(globalMax, peerMax uint32) *admissionLimiter {
	return &admissionLimiter{globalMax: globalMax, peerMax: peerMax, peers: make(map[string]uint32)}
}

func (l *admissionLimiter) acquire(peerKey string) (release func(), ok bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.global >= l.globalMax || l.peers[peerKey] >= l.peerMax {
		return nil, false
	}
	l.global++
	l.peers[peerKey]++
	return func() {
		l.mu.Lock()
		defer l.mu.Unlock()
		l.global--
		l.peers[peerKey]--
		if l.peers[peerKey] == 0 {
			delete(l.peers, peerKey)
		}
	}, true
}

func peerKey(ctx context.Context) string {
	if remote, ok := peer.FromContext(ctx); ok && remote.Addr != nil {
		return remote.Addr.String()
	}
	return "unknown"
}

type putReceiveResult struct {
	frame *pb.PutPayloadFrame
	err   error
}

// limitedPutReceiver pumps Recv in one goroutine and lets the engine wait on
// both the no-progress timer and the total-duration context.
type limitedPutReceiver struct {
	ctx     context.Context
	idle    time.Duration
	results <-chan putReceiveResult
}

func newLimitedPutReceiver(
	ctx context.Context,
	idle time.Duration,
	stream grpc.ClientStreamingServer[pb.PutPayloadFrame, pb.PutPayloadResult],
) *limitedPutReceiver {
	results := make(chan putReceiveResult)
	go func() {
		defer close(results)
		for {
			frame, err := stream.Recv()
			select {
			case results <- putReceiveResult{frame: frame, err: err}:
			case <-ctx.Done():
				return
			}
			if err != nil {
				return
			}
		}
	}()
	return &limitedPutReceiver{ctx: ctx, idle: idle, results: results}
}

func (r *limitedPutReceiver) Recv() (*pb.PutPayloadFrame, error) {
	if err := r.ctx.Err(); err != nil {
		return nil, err
	}
	timer := time.NewTimer(r.idle)
	defer timer.Stop()
	select {
	case <-r.ctx.Done():
		return nil, r.ctx.Err()
	case <-timer.C:
		// The idle timer detects lack of progress. A frame that raced the
		// timer onto the results channel IS progress — deliver it instead of
		// discarding it. A closed channel is not progress; the timeout stands.
		select {
		case result, ok := <-r.results:
			if ok {
				return result.frame, result.err
			}
		default:
		}
		return nil, context.DeadlineExceeded
	case result, ok := <-r.results:
		if ok {
			// A received frame is progress by definition; neither the idle
			// timer nor a concurrently-expiring total deadline may discard it
			// (the engine observes the deadline on its next Recv).
			return result.frame, result.err
		}
		// Pump exited without a result: surface cancellation or an expired
		// idle timer rather than masking either as a clean EOF.
		if err := r.ctx.Err(); err != nil {
			return nil, err
		}
		select {
		case <-timer.C:
			return nil, context.DeadlineExceeded
		default:
		}
		return nil, io.EOF
	}
}
