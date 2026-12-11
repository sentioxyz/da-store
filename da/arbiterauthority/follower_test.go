package arbiterauthority

import (
	"context"
	"net"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	pb "github.com/sentioxyz/arbiter-proto/gen/pb"
	"github.com/sentioxyz/da-store/da/releaseauth"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

const testNetwork = "devnet-test"

const (
	govA = "0x00000000000000000000000000000000000000aa"
	govB = "0x00000000000000000000000000000000000000bb"
	opsC = "0x00000000000000000000000000000000000000cc"
	opsD = "0x00000000000000000000000000000000000000dd"
)

// fakeHistory serves a committed history: bootstrap plus updates, each
// update setting governance and optionally operations.
type fakeHistory struct {
	pb.UnimplementedConsensusHistoryServiceServer

	mu        sync.Mutex
	network   string
	bootstrap []string
	updates   []*pb.UpdateConsensusParamsCmd
	behind    uint64 // answer as if this many epochs behind
	err       error
	froms     []uint64
}

func (h *fakeHistory) commit(governance []string, ops ...string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.updates = append(h.updates, &pb.UpdateConsensusParamsCmd{Update: &pb.ConsensusParamsUpdate{
		NetworkId: h.network, ExpectedEpoch: uint64(len(h.updates)), AuthorityAddresses: governance, OperationsAuthorityAddresses: ops,
	}, AuthorityJws: "h.p.s"})
}

func (h *fakeHistory) GetConsensusHistory(_ context.Context, req *pb.GetConsensusHistoryRequest) (*pb.ConsensusHistory, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.froms = append(h.froms, req.GetFromEpoch())
	if h.err != nil {
		return nil, h.err
	}
	current := uint64(len(h.updates)) - h.behind
	out := &pb.ConsensusHistory{NetworkId: h.network, GenesisSnapshotId: "0xg", CurrentEpoch: current, BootstrapAuthorityAddresses: h.bootstrap}
	if req.GetFromEpoch() < current {
		out.Updates = h.updates[req.GetFromEpoch():current]
	}
	return out, nil
}

func serve(t *testing.T, histories map[string]*fakeHistory) grpc.DialOption {
	t.Helper()
	listeners := map[string]*bufconn.Listener{}
	for name, h := range histories {
		listener := bufconn.Listen(1 << 20)
		server := grpc.NewServer()
		if h != nil {
			pb.RegisterConsensusHistoryServiceServer(server, h)
		}
		go func() { _ = server.Serve(listener) }()
		t.Cleanup(server.Stop)
		listeners[name] = listener
	}
	return grpc.WithContextDialer(func(ctx context.Context, name string) (net.Conn, error) {
		listener, ok := listeners[name]
		if !ok {
			return nil, &net.OpError{Op: "dial", Err: net.UnknownNetworkError(name)}
		}
		return listener.DialContext(ctx)
	})
}

func newFollower(t *testing.T, dial grpc.DialOption, verifier *releaseauth.Verifier, events Events, addrs ...string) *Follower {
	t.Helper()
	f, err := New(Config{Addrs: addrs, NetworkID: testNetwork, DialOptions: []grpc.DialOption{dial},
		PollInterval: 10 * time.Millisecond, RetryBackoffMin: 5 * time.Millisecond, RetryBackoffMax: 10 * time.Millisecond}, verifier, events)
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func mustPoll(t *testing.T, f *Follower, addr string) {
	t.Helper()
	if kind, err := f.Poll(context.Background(), addr); err != nil {
		t.Fatalf("poll %s: %s %v", addr, kind, err)
	}
}

func authorities(t *testing.T, v *releaseauth.Verifier, want ...string) {
	t.Helper()
	slices.Sort(want)
	if got := v.Authorities(); !slices.Equal(got, want) {
		t.Fatalf("authorities = %v, want %v", got, want)
	}
}

// TestFollowerInstallsTheOperationalSet: the bootstrap set at epoch 0, the
// authority set of each update before the operations set exists, then the
// operations set alone, a revocation, and never a rollback to a lagging
// voter's older answer.
func TestFollowerInstallsTheOperationalSet(t *testing.T) {
	h := &fakeHistory{network: testNetwork, bootstrap: []string{strings.ToUpper("0x" + govA[2:])}}
	dial := serve(t, map[string]*fakeHistory{"a": h})
	verifier := releaseauth.NewPendingVerifier(0)
	var installed [][]string
	f := newFollower(t, dial, verifier, Events{Installed: func(_ uint64, addrs []string) { installed = append(installed, addrs) }}, "passthrough:///a")

	mustPoll(t, f, "passthrough:///a")
	authorities(t, verifier, govA)
	h.commit([]string{govA, govB})
	mustPoll(t, f, "passthrough:///a")
	authorities(t, verifier, govA, govB)
	h.commit([]string{govB}, opsC, opsD) // the split
	mustPoll(t, f, "passthrough:///a")
	authorities(t, verifier, opsC, opsD)
	mustPoll(t, f, "passthrough:///a") // unchanged: no reinstall
	h.commit([]string{govB}, opsD)     // revoke opsC
	mustPoll(t, f, "passthrough:///a")
	authorities(t, verifier, opsD)
	if len(installed) != 4 {
		t.Fatalf("installed %d times, want 4: %v", len(installed), installed)
	}
	if got := h.froms; !slices.Equal(got, []uint64{0, 0, 0, 1, 1}) {
		t.Fatalf("from epochs = %v", got)
	}

	h.behind = 2
	if kind, err := f.Poll(context.Background(), "passthrough:///a"); kind != KindBehind || err == nil {
		t.Fatalf("lagging answer = %s %v", kind, err)
	}
	authorities(t, verifier, opsD)
}

func TestFollowerRefusals(t *testing.T) {
	other := &fakeHistory{network: "other", bootstrap: []string{govA}}
	empty := &fakeHistory{network: testNetwork}
	broken := &fakeHistory{network: testNetwork, err: status.Error(codes.Unavailable, "down")}
	dial := serve(t, map[string]*fakeHistory{"other": other, "empty": empty, "broken": broken, "old": nil})
	verifier := releaseauth.NewPendingVerifier(0)
	f := newFollower(t, dial, verifier, Events{}, "passthrough:///other")
	for addr, want := range map[string]string{
		"passthrough:///other": KindNetworkMismatch, "passthrough:///empty": KindEmpty,
		"passthrough:///broken": KindRPC, "passthrough:///old": KindUnimplemented,
	} {
		if kind, err := f.Poll(context.Background(), addr); kind != want || err == nil {
			t.Fatalf("%s: %s %v, want %s", addr, kind, err, want)
		}
	}
	if verifier.Ready() {
		t.Fatal("a refused answer installed a list")
	}
}

// TestFollowerRunMovesToTheNextVoter: a failing voter is skipped and the
// list loads from the next one; Run stops with ctx.
func TestFollowerRunMovesToTheNextVoter(t *testing.T) {
	good := &fakeHistory{network: testNetwork, bootstrap: []string{govA}}
	good.commit([]string{govB}, opsC)
	dial := serve(t, map[string]*fakeHistory{"down": {network: testNetwork, err: status.Error(codes.Unavailable, "down")}, "up": good})
	verifier := releaseauth.NewPendingVerifier(0)
	var mu sync.Mutex
	var kinds []string
	f := newFollower(t, dial, verifier, Events{Error: func(kind string, _ error) { mu.Lock(); kinds = append(kinds, kind); mu.Unlock() }}, "passthrough:///down", "passthrough:///up")
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { f.Run(ctx); close(done) }()
	deadline := time.Now().Add(5 * time.Second)
	for !verifier.Ready() && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	<-done
	authorities(t, verifier, opsC)
	mu.Lock()
	defer mu.Unlock()
	if len(kinds) == 0 || kinds[0] != KindRPC {
		t.Fatalf("errors = %v", kinds)
	}
}

func TestNewValidates(t *testing.T) {
	v := releaseauth.NewPendingVerifier(0)
	for name, cfg := range map[string]Config{
		"no addrs":   {NetworkID: testNetwork},
		"blank addr": {Addrs: []string{" "}, NetworkID: testNetwork},
		"no network": {Addrs: []string{"a"}},
	} {
		if _, err := New(cfg, v, Events{}); err == nil {
			t.Fatalf("%s accepted", name)
		}
	}
	if _, err := New(Config{Addrs: []string{"a"}, NetworkID: testNetwork}, nil, Events{}); err == nil {
		t.Fatal("nil verifier accepted")
	}
}

// TestFollowerRunRotatesAfterSuccessfulPolls: a voter that answers but stopped
// applying updates does not hide a revocation another voter committed.
func TestFollowerRunRotatesAfterSuccessfulPolls(t *testing.T) {
	stuck := &fakeHistory{network: testNetwork}
	stuck.commit([]string{govA}, opsC, opsD)
	current := &fakeHistory{network: testNetwork}
	current.commit([]string{govA}, opsC, opsD)
	current.commit([]string{govA}, opsD) // the revocation stuck never applied
	dial := serve(t, map[string]*fakeHistory{"stuck": stuck, "current": current})
	verifier := releaseauth.NewPendingVerifier(0)
	f := newFollower(t, dial, verifier, Events{}, "passthrough:///stuck", "passthrough:///current")
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { f.Run(ctx); close(done) }()
	deadline := time.Now().Add(5 * time.Second)
	for !slices.Equal(verifier.Authorities(), []string{opsD}) && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	<-done
	authorities(t, verifier, opsD)
}

// TestFollowerKeepsTheEpochOfARefusedList: an answer whose list is invalid
// does not advance the followed epoch, so a valid older answer still installs.
func TestFollowerKeepsTheEpochOfARefusedList(t *testing.T) {
	bad := &fakeHistory{network: testNetwork}
	for i := 0; i < 3; i++ {
		bad.commit([]string{govA}, "0xnot-an-address")
	}
	good := &fakeHistory{network: testNetwork}
	good.commit([]string{govA}, opsC)
	good.commit([]string{govA}, opsC)
	dial := serve(t, map[string]*fakeHistory{"bad": bad, "good": good})
	verifier := releaseauth.NewPendingVerifier(0)
	f := newFollower(t, dial, verifier, Events{}, "passthrough:///bad")
	if kind, err := f.Poll(context.Background(), "passthrough:///bad"); kind != KindInvalid || err == nil {
		t.Fatalf("invalid list = %s %v", kind, err)
	}
	mustPoll(t, f, "passthrough:///good")
	authorities(t, verifier, opsC)
}
