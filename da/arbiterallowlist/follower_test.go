package arbiterallowlist

import (
	"context"
	"net"
	"sync"
	"testing"
	"time"

	pb "github.com/sentioxyz/arbiter-proto/gen/pb"
	"github.com/sentioxyz/da-store/da/writeauth"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/emptypb"
)

const testNetwork = "devnet-test"

const (
	signerA = "0x00000000000000000000000000000000000000aa"
	signerB = "0x00000000000000000000000000000000000000bb"
	signerC = "0x00000000000000000000000000000000000000cc"
)

func entry(id uint64, signer, node string) *pb.SIIndexerEntry {
	return &pb.SIIndexerEntry{IndexerId: id, ActivationBlock: 1, Signer: signer, SnodeNodeId: node}
}

// fakeArbiter is one TableRegistry server. Get answers getErr or snapshot;
// each Watch records its request and then sends what the test pushes on
// send (a snapshot, or an error that ends the stream).
type fakeArbiter struct {
	pb.UnimplementedTableRegistryServer

	mu       sync.Mutex
	getErr   error
	snapshot *pb.TableRegistrySnapshot
	gets     int

	watches chan *pb.WatchTableRegistryRequest
	send    chan any
}

func newFakeArbiter() *fakeArbiter {
	return &fakeArbiter{watches: make(chan *pb.WatchTableRegistryRequest, 16), send: make(chan any)}
}

func (a *fakeArbiter) set(snapshot *pb.TableRegistrySnapshot, err error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.snapshot, a.getErr = snapshot, err
}

func (a *fakeArbiter) GetTableRegistry(context.Context, *emptypb.Empty) (*pb.TableRegistrySnapshot, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.gets++
	if a.getErr != nil {
		return nil, a.getErr
	}
	return a.snapshot, nil
}

func (a *fakeArbiter) WatchTableRegistry(request *pb.WatchTableRegistryRequest, stream grpc.ServerStreamingServer[pb.TableRegistrySnapshot]) error {
	a.watches <- request
	for {
		select {
		case <-stream.Context().Done():
			return stream.Context().Err()
		case item := <-a.send:
			switch item := item.(type) {
			case error:
				return item
			case *pb.TableRegistrySnapshot:
				if err := stream.Send(item); err != nil {
					return err
				}
			}
		}
	}
}

// push sends item on the arbiter's open watch stream.
func (a *fakeArbiter) push(t *testing.T, item any) {
	t.Helper()
	select {
	case a.send <- item:
	case <-time.After(5 * time.Second):
		t.Fatal("no watch stream took the message")
	}
}

func (a *fakeArbiter) nextWatch(t *testing.T) *pb.WatchTableRegistryRequest {
	t.Helper()
	select {
	case request := <-a.watches:
		return request
	case <-time.After(5 * time.Second):
		t.Fatal("no watch was opened")
		return nil
	}
}

// cluster serves fake arbiters on in-memory listeners named
// passthrough:///<name>.
type cluster struct {
	listeners map[string]*bufconn.Listener
}

func newCluster(t *testing.T, arbiters map[string]*fakeArbiter) *cluster {
	t.Helper()
	c := &cluster{listeners: make(map[string]*bufconn.Listener)}
	for name, arbiter := range arbiters {
		listener := bufconn.Listen(1 << 20)
		server := grpc.NewServer()
		pb.RegisterTableRegistryServer(server, arbiter)
		go func() { _ = server.Serve(listener) }()
		t.Cleanup(server.Stop)
		c.listeners[name] = listener
	}
	return c
}

func (c *cluster) dialer() grpc.DialOption {
	return grpc.WithContextDialer(func(ctx context.Context, name string) (net.Conn, error) {
		listener, ok := c.listeners[name]
		if !ok {
			return nil, &net.OpError{Op: "dial", Err: net.UnknownNetworkError(name)}
		}
		return listener.DialContext(ctx)
	})
}

type recorder struct {
	mu          sync.Mutex
	installed   []uint64
	quarantines [][]uint64
	messages    []uint64
	errors      map[string]int
	connected   bool
}

func (r *recorder) events() Events {
	return Events{
		Installed: func(version uint64, _ *writeauth.Allowlist) {
			r.mu.Lock()
			defer r.mu.Unlock()
			r.installed = append(r.installed, version)
		},
		QuarantineInstalled: func(_ uint64, ids []uint64) {
			r.mu.Lock()
			defer r.mu.Unlock()
			r.quarantines = append(r.quarantines, ids)
		},
		Message: func(version uint64) {
			r.mu.Lock()
			defer r.mu.Unlock()
			r.messages = append(r.messages, version)
		},
		Connected: func(value bool) {
			r.mu.Lock()
			defer r.mu.Unlock()
			r.connected = value
		},
		Error: func(kind string, _ error) {
			r.mu.Lock()
			defer r.mu.Unlock()
			if r.errors == nil {
				r.errors = make(map[string]int)
			}
			r.errors[kind]++
		},
	}
}

func (r *recorder) errorCount(kind string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.errors[kind]
}

func (r *recorder) isConnected() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.connected
}

func eventually(t *testing.T, what string, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !condition() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func startFollower(t *testing.T, c *cluster, addrs ...string) (*writeauth.Verifier, *recorder) {
	t.Helper()
	return startFollowerWith(t, c, nil, addrs...)
}

func startFollowerWith(t *testing.T, c *cluster, quarantine *writeauth.Quarantine, addrs ...string) (*writeauth.Verifier, *recorder) {
	t.Helper()
	verifier, err := writeauth.NewPendingVerifier(testNetwork, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	rec := &recorder{}
	follower, err := New(Config{
		Addrs:           addrs,
		NetworkID:       testNetwork,
		RetryBackoffMin: time.Millisecond,
		RetryBackoffMax: 10 * time.Millisecond,
		DisabledRetry:   10 * time.Millisecond,
		Quarantine:      quarantine,
		DialOptions:     []grpc.DialOption{c.dialer()},
	}, verifier, rec.events())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		follower.Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	return verifier, rec
}

func signers(v *writeauth.Verifier) map[uint64]string {
	out := make(map[uint64]string)
	for _, writer := range v.Allowlist().Writers {
		out[writer.IndexerID] = writer.Signer
	}
	return out
}

func TestFollowsSnapshotsAndDeltas(t *testing.T) {
	arbiter := newFakeArbiter()
	arbiter.set(&pb.TableRegistrySnapshot{Version: 5, SiIndexers: []*pb.SIIndexerEntry{entry(0, signerA, "snode-a")}}, nil)
	c := newCluster(t, map[string]*fakeArbiter{"arbiter-0": arbiter})
	verifier, rec := startFollower(t, c, "passthrough:///arbiter-0")

	request := arbiter.nextWatch(t)
	if request.GetSinceVersion() != 5 || !request.GetAcceptDelta() {
		t.Fatalf("watch request = %v, want since 5 with deltas", request)
	}
	if !verifier.Ready() || signers(verifier)[0] != signerA {
		t.Fatalf("allowlist after Get = %+v", verifier.Allowlist())
	}

	// A delta carries si_indexers in full: a new indexer and a rotation.
	arbiter.push(t, &pb.TableRegistrySnapshot{Version: 7, DeltaBaseVersion: 5, IncarnationCount: 3,
		SiIndexers: []*pb.SIIndexerEntry{entry(0, signerC, "snode-a"), entry(1, signerB, "snode-b")}})
	eventually(t, "the delta's allowlist", func() bool {
		got := signers(verifier)
		return got[0] == signerC && got[1] == signerB
	})
	if !rec.isConnected() {
		t.Error("not reported connected while the watch delivers")
	}

	// An older version, an empty list and an invalid one keep the allowlist.
	arbiter.push(t, &pb.TableRegistrySnapshot{Version: 6, SiIndexers: []*pb.SIIndexerEntry{entry(9, signerA, "snode-z")}})
	arbiter.push(t, &pb.TableRegistrySnapshot{Version: 8})
	arbiter.push(t, &pb.TableRegistrySnapshot{Version: 9, SiIndexers: []*pb.SIIndexerEntry{entry(0, "0xAB", "snode-a")}})
	// A heartbeat with the same writers is seen but not reinstalled.
	arbiter.push(t, &pb.TableRegistrySnapshot{Version: 10, SiIndexers: []*pb.SIIndexerEntry{entry(0, signerC, "snode-a"), entry(1, signerB, "snode-b")}})
	eventually(t, "the heartbeat", func() bool {
		rec.mu.Lock()
		defer rec.mu.Unlock()
		return len(rec.messages) > 0 && rec.messages[len(rec.messages)-1] == 10
	})
	if got := signers(verifier); len(got) != 2 || got[0] != signerC {
		t.Fatalf("allowlist changed by a refused snapshot: %v", got)
	}
	if rec.errorCount(KindSnapshotEmpty) != 1 || rec.errorCount(KindSnapshotInvalid) != 1 {
		t.Fatalf("errors = %v", rec.errors)
	}
	rec.mu.Lock()
	installed := append([]uint64(nil), rec.installed...)
	rec.mu.Unlock()
	if len(installed) != 2 || installed[0] != 5 || installed[1] != 7 {
		t.Fatalf("installed versions = %v, want [5 7]", installed)
	}

	// The stream ends: the follower keeps the allowlist and resumes from
	// the last version it saw, without another Get.
	arbiter.push(t, status.Error(codes.Unavailable, "leader stepped down"))
	if request := arbiter.nextWatch(t); request.GetSinceVersion() != 10 {
		t.Fatalf("resumed watch since %d, want 10", request.GetSinceVersion())
	}
	if got := signers(verifier); got[0] != signerC {
		t.Fatalf("allowlist lost on reconnect: %v", got)
	}
	arbiter.mu.Lock()
	gets := arbiter.gets
	arbiter.mu.Unlock()
	if gets != 1 {
		t.Fatalf("gets = %d, want 1", gets)
	}
}

func TestFollowsTheQuarantine(t *testing.T) {
	writers := []*pb.SIIndexerEntry{entry(0, signerA, "snode-a"), entry(1, signerB, "snode-b")}
	arbiter := newFakeArbiter()
	// Before the tracks activation the list is empty: nothing to install.
	arbiter.set(&pb.TableRegistrySnapshot{Version: 5, SiIndexers: writers}, nil)
	c := newCluster(t, map[string]*fakeArbiter{"arbiter-0": arbiter})
	quarantine := writeauth.NewQuarantine()
	verifier, rec := startFollowerWith(t, c, quarantine, "passthrough:///arbiter-0")
	arbiter.nextWatch(t)
	if !verifier.Ready() || len(quarantine.IDs()) != 0 {
		t.Fatalf("ready = %v, quarantine = %v", verifier.Ready(), quarantine.IDs())
	}

	// A delta carries quarantined_indexers in full.
	arbiter.push(t, &pb.TableRegistrySnapshot{Version: 6, DeltaBaseVersion: 5, SiIndexers: writers, QuarantinedIndexers: []uint64{1}})
	eventually(t, "indexer 1 quarantined", func() bool { return quarantine.Contains(1) })
	if quarantine.Contains(0) {
		t.Fatal("indexer 0 quarantined")
	}
	// A snapshot whose si_indexers are refused still updates the quarantine.
	arbiter.push(t, &pb.TableRegistrySnapshot{Version: 7, QuarantinedIndexers: []uint64{0, 1}})
	eventually(t, "indexer 0 quarantined", func() bool { return quarantine.Contains(0) })
	// The same list again is not reinstalled; a release empties it.
	arbiter.push(t, &pb.TableRegistrySnapshot{Version: 8, SiIndexers: writers, QuarantinedIndexers: []uint64{1, 0}})
	arbiter.push(t, &pb.TableRegistrySnapshot{Version: 9, SiIndexers: writers})
	eventually(t, "the release", func() bool { return len(quarantine.IDs()) == 0 })
	// An older version is ignored.
	arbiter.push(t, &pb.TableRegistrySnapshot{Version: 4, SiIndexers: writers, QuarantinedIndexers: []uint64{0}})
	arbiter.push(t, &pb.TableRegistrySnapshot{Version: 10, SiIndexers: writers})
	eventually(t, "version 10", func() bool {
		rec.mu.Lock()
		defer rec.mu.Unlock()
		return rec.messages[len(rec.messages)-1] == 10
	})
	if quarantine.Contains(0) {
		t.Fatal("an older version changed the quarantine")
	}
	rec.mu.Lock()
	defer rec.mu.Unlock()
	if len(rec.quarantines) != 3 || len(rec.quarantines[0]) != 1 || len(rec.quarantines[1]) != 2 || len(rec.quarantines[2]) != 0 {
		t.Fatalf("installed quarantines = %v, want [[1] [0 1] []]", rec.quarantines)
	}
	if signers(verifier)[1] != signerB {
		t.Fatalf("allowlist = %v", signers(verifier))
	}
}

func notLeader(t *testing.T, leader string) error {
	t.Helper()
	st, err := status.New(codes.FailedPrecondition, "not leader").WithDetails(&pb.NotLeader{LeaderAddr: leader})
	if err != nil {
		t.Fatal(err)
	}
	return st.Err()
}

func TestFollowsTheLeaderHint(t *testing.T) {
	follower := newFakeArbiter()
	follower.set(nil, notLeader(t, "passthrough:///arbiter-1"))
	leader := newFakeArbiter()
	leader.set(&pb.TableRegistrySnapshot{Version: 2, SiIndexers: []*pb.SIIndexerEntry{entry(4, signerA, "snode-a")}}, nil)
	c := newCluster(t, map[string]*fakeArbiter{"arbiter-0": follower, "arbiter-1": leader})
	// arbiter-1 is not configured: it is reached only through the hint.
	verifier, rec := startFollower(t, c, "passthrough:///arbiter-0")
	leader.nextWatch(t)
	if !verifier.Ready() || signers(verifier)[4] != signerA {
		t.Fatalf("allowlist = %+v", verifier.Allowlist())
	}
	if rec.errorCount(KindNotLeader) == 0 {
		t.Fatal("NotLeader not reported")
	}
}

func TestStaysPendingWhileTheRegistryIsUnavailable(t *testing.T) {
	arbiter := newFakeArbiter()
	arbiter.set(nil, status.Error(codes.FailedPrecondition, DisabledMessage))
	c := newCluster(t, map[string]*fakeArbiter{"arbiter-0": arbiter})
	// The second voter is down: dials to it fail and are retried.
	verifier, rec := startFollower(t, c, "passthrough:///arbiter-0", "passthrough:///arbiter-down")
	eventually(t, "disabled answers", func() bool { return rec.errorCount(KindDisabled) >= 2 })
	if verifier.Ready() {
		t.Fatal("ready while the registry is disabled")
	}
	// Enabled, but before the signed-claims activation: still pending.
	arbiter.set(&pb.TableRegistrySnapshot{Version: 3}, nil)
	arbiter.nextWatch(t)
	if verifier.Ready() || rec.errorCount(KindSnapshotEmpty) != 1 {
		t.Fatalf("ready = %v, errors = %v", verifier.Ready(), rec.errors)
	}
	arbiter.push(t, &pb.TableRegistrySnapshot{Version: 4, SiIndexers: []*pb.SIIndexerEntry{entry(0, signerA, "snode-a")}})
	eventually(t, "the first allowlist", verifier.Ready)
}

func TestNewValidates(t *testing.T) {
	verifier, err := writeauth.NewPendingVerifier(testNetwork, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	for name, cfg := range map[string]Config{
		"no addrs":      {NetworkID: testNetwork},
		"blank addr":    {Addrs: []string{" "}, NetworkID: testNetwork},
		"no network":    {Addrs: []string{"a:1"}},
		"other network": {Addrs: []string{"a:1"}, NetworkID: "mainnet"},
	} {
		if _, err := New(cfg, verifier, Events{}); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}
