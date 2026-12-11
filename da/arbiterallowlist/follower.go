// Package arbiterallowlist keeps the put allowlist in step with the Arbiter:
// it follows TableRegistry.WatchTableRegistry and installs the snapshot's
// si_indexers entries (indexer_id, signer, snode_node_id) as the verifier's
// allowlist and, when asked, its quarantined_indexers as the put quarantine.
//
// It depends on arbiter-proto only. The registry follower of arbiter-core
// also decodes every table incarnation, which pulls the HouseGate replay
// stack into the binary; the allowlist needs none of that. A delta message
// carries every field but incarnations in full, so si_indexers can be read
// from each message without merging deltas.
package arbiterallowlist

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"strings"
	"sync"
	"time"

	pb "github.com/sentioxyz/arbiter-proto/gen/pb"
	"github.com/sentioxyz/da-store/da/writeauth"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
)

// DisabledMessage is the FAILED_PRECONDITION message the arbiter leader
// answers GetTableRegistry with while the registry is disabled.
const DisabledMessage = "table registry is disabled"

// DefaultMaxRecvMsgSize matches arbiter-core's data-plane default: the first
// message of every stream is the whole registry, incarnations included.
const DefaultMaxRecvMsgSize = 256 << 20

// Error kinds reported through Events.Error, used as metric label values.
const (
	KindSnapshotEmpty   = "snapshot_empty"
	KindSnapshotInvalid = "snapshot_invalid"
	KindNotLeader       = "not_leader"
	KindDisabled        = "disabled"
	KindUnimplemented   = "unimplemented"
	KindStreamEnd       = "stream_end"
	KindRPC             = "rpc"
)

// Config configures a Follower.
type Config struct {
	// Addrs are the arbiter voters' gRPC addresses (host:port or a gRPC
	// target). Any voter will do: followers redirect to the leader.
	Addrs []string
	// NetworkID is the store's network; the registry does not carry it.
	NetworkID string
	// MaxRecvMsgSize bounds each received message; <= 0 selects
	// DefaultMaxRecvMsgSize.
	MaxRecvMsgSize int
	// RetryBackoffMin and RetryBackoffMax bound the reconnect backoff;
	// defaults 100ms and 3s.
	RetryBackoffMin time.Duration
	RetryBackoffMax time.Duration
	// DisabledRetry is the wait after a disabled registry or an arbiter
	// without the TableRegistry service; default 10s.
	DisabledRetry time.Duration
	// CallTimeout bounds GetTableRegistry; default 30s.
	CallTimeout time.Duration
	// Quarantine, when set, receives each snapshot's quarantined_indexers.
	Quarantine *writeauth.Quarantine
	// TransportCredentials secure every dial (da/arbitertls, verifying the
	// server is an Arbiter voter of the network); nil dials in plaintext.
	TransportCredentials credentials.TransportCredentials
	// DialOptions are appended to every dial (tests use a custom dialer).
	DialOptions []grpc.DialOption
	// Logger receives diagnostics; nil discards them.
	Logger *log.Logger
}

// Events are optional callbacks for metrics.
type Events struct {
	// Installed runs after a changed allowlist is installed.
	Installed func(version uint64, list *writeauth.Allowlist)
	// QuarantineInstalled runs after a changed quarantine set is installed.
	QuarantineInstalled func(version uint64, ids []uint64)
	// Message runs for every message of a newer registry version, whether
	// or not its allowlist changed: the arbiter sends one at least every
	// heartbeat, so it measures the allowlist's freshness.
	Message func(version uint64)
	// Connected reports whether a watch stream is delivering.
	Connected func(connected bool)
	// Error reports a refused snapshot or a failed call; the current
	// allowlist is kept.
	Error func(kind string, err error)
}

// Follower installs the arbiter's si_indexers into a verifier.
type Follower struct {
	cfg      Config
	verifier *writeauth.Verifier
	events   Events

	mu    sync.Mutex
	conns map[string]*grpc.ClientConn

	// Owned by Run.
	have    bool
	version uint64
}

// New returns a follower that installs into verifier, which must be for
// cfg.NetworkID.
func New(cfg Config, verifier *writeauth.Verifier, events Events) (*Follower, error) {
	if len(cfg.Addrs) == 0 {
		return nil, errors.New("arbiterallowlist: at least one arbiter address is required")
	}
	for _, addr := range cfg.Addrs {
		if strings.TrimSpace(addr) == "" {
			return nil, errors.New("arbiterallowlist: empty arbiter address")
		}
	}
	if strings.TrimSpace(cfg.NetworkID) == "" {
		return nil, errors.New("arbiterallowlist: network id is required")
	}
	if verifier == nil {
		return nil, errors.New("arbiterallowlist: nil verifier")
	}
	if got := verifier.Allowlist().NetworkID; got != cfg.NetworkID {
		return nil, fmt.Errorf("arbiterallowlist: verifier is for network %q, not %q", got, cfg.NetworkID)
	}
	if cfg.MaxRecvMsgSize <= 0 {
		cfg.MaxRecvMsgSize = DefaultMaxRecvMsgSize
	}
	if cfg.RetryBackoffMin <= 0 {
		cfg.RetryBackoffMin = 100 * time.Millisecond
	}
	if cfg.RetryBackoffMax < cfg.RetryBackoffMin {
		cfg.RetryBackoffMax = max(3*time.Second, cfg.RetryBackoffMin)
	}
	if cfg.DisabledRetry <= 0 {
		cfg.DisabledRetry = 10 * time.Second
	}
	if cfg.CallTimeout <= 0 {
		cfg.CallTimeout = 30 * time.Second
	}
	if cfg.Logger == nil {
		cfg.Logger = log.New(io.Discard, "", 0)
	}
	return &Follower{cfg: cfg, verifier: verifier, events: events, conns: make(map[string]*grpc.ClientConn)}, nil
}

// Run follows the registry until ctx ends. On any failure it keeps the
// current allowlist, reconnects (to the leader hint of a NotLeader answer,
// otherwise to the next configured voter) and resumes from the last version
// it saw.
func (f *Follower) Run(ctx context.Context) {
	defer f.closeConns()
	backoff := f.cfg.RetryBackoffMin
	next := 0
	hint := ""
	for ctx.Err() == nil {
		addr := hint
		if addr == "" {
			addr = f.cfg.Addrs[next%len(f.cfg.Addrs)]
			next++
		}
		hint = ""
		progressed, err := f.session(ctx, addr)
		if ctx.Err() != nil {
			return
		}
		if progressed {
			backoff = f.cfg.RetryBackoffMin
		}
		kind := classify(err)
		wait, grow := backoff, true
		switch kind {
		case KindNotLeader:
			if leader := leaderAddr(err); leader != "" && leader != addr {
				hint = leader
				wait, grow = f.cfg.RetryBackoffMin, false
			}
		case KindDisabled, KindUnimplemented:
			wait, grow = f.cfg.DisabledRetry, false
		}
		if grow {
			backoff = min(backoff*2, f.cfg.RetryBackoffMax)
		}
		f.report(kind, fmt.Errorf("arbiter %s: %w", addr, err))
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
	}
}

// session reads the registry from addr until the call fails. progressed
// reports whether any message arrived.
func (f *Follower) session(ctx context.Context, addr string) (progressed bool, err error) {
	conn, err := f.conn(addr)
	if err != nil {
		return false, err
	}
	client := pb.NewTableRegistryClient(conn)
	if !f.have {
		// Get first: unlike the watch, it says when the registry is
		// disabled instead of waiting silently.
		callCtx, cancel := context.WithTimeout(ctx, f.cfg.CallTimeout)
		snapshot, err := client.GetTableRegistry(callCtx, &emptypb.Empty{})
		cancel()
		if err != nil {
			return false, err
		}
		f.deliver(snapshot)
		progressed = true
	}
	streamCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	stream, err := client.WatchTableRegistry(streamCtx, &pb.WatchTableRegistryRequest{SinceVersion: f.version, AcceptDelta: true})
	if err != nil {
		return progressed, err
	}
	connected := false
	defer func() {
		if connected {
			f.connected(false)
		}
	}()
	for {
		snapshot, err := stream.Recv()
		if err != nil {
			if errors.Is(err, io.EOF) {
				err = errStreamEnd
			}
			return progressed, err
		}
		if !connected {
			connected = true
			f.connected(true)
		}
		f.deliver(snapshot)
		progressed = true
	}
}

var errStreamEnd = errors.New("watch stream ended")

// deliver installs the allowlist of a snapshot newer than the last one seen.
// A snapshot that cannot be installed keeps the current allowlist; its
// version still counts as seen, so the watch resumes after it.
func (f *Follower) deliver(snapshot *pb.TableRegistrySnapshot) {
	version := snapshot.GetVersion()
	if f.have && version <= f.version {
		return
	}
	f.have, f.version = true, version
	if f.events.Message != nil {
		f.events.Message(version)
	}
	f.installQuarantine(version, snapshot.GetQuarantinedIndexers())
	entries := snapshot.GetSiIndexers()
	if len(entries) == 0 {
		// Before the signed-claims activation the registry has no
		// si_indexers. An empty allowlist would refuse every writer, so it
		// is never installed.
		f.report(KindSnapshotEmpty, fmt.Errorf("registry version %d lists no si_indexers; keeping the current allowlist", version))
		return
	}
	writers := make([]writeauth.Writer, 0, len(entries))
	for _, entry := range entries {
		writers = append(writers, writeauth.Writer{IndexerID: entry.GetIndexerId(), Signer: entry.GetSigner(), SNodeNodeID: entry.GetSnodeNodeId()})
	}
	list, err := writeauth.NewAllowlist(f.cfg.NetworkID, writers)
	if err == nil && f.verifier.Ready() && f.verifier.Allowlist().SameWriters(list) {
		return
	}
	if err == nil {
		err = f.verifier.SetAllowlist(list)
	}
	if err != nil {
		f.report(KindSnapshotInvalid, fmt.Errorf("registry version %d: %w; keeping the current allowlist", version, err))
		return
	}
	f.cfg.Logger.Printf("write allowlist from arbiter registry version %d: %d writer(s)", version, len(list.Writers))
	if f.events.Installed != nil {
		f.events.Installed(version, list)
	}
}

// installQuarantine installs the snapshot's quarantined_indexers, which a
// delta carries in full like si_indexers. It is independent of the
// allowlist: an empty list is the normal state (and the only one before the
// tracks activation), and it is installed even when the snapshot's
// si_indexers are refused. It runs first, so a writer that is enrolled and
// quarantined in the same version is never admitted in between.
func (f *Follower) installQuarantine(version uint64, ids []uint64) {
	q := f.cfg.Quarantine
	if q == nil || !q.Set(ids) {
		return
	}
	installed := q.IDs()
	f.cfg.Logger.Printf("put quarantine from arbiter registry version %d: indexers %v", version, installed)
	if f.events.QuarantineInstalled != nil {
		f.events.QuarantineInstalled(version, installed)
	}
}

func (f *Follower) report(kind string, err error) {
	f.cfg.Logger.Printf("write allowlist (%s): %v", kind, err)
	if f.events.Error != nil {
		f.events.Error(kind, err)
	}
}

func (f *Follower) connected(value bool) {
	if f.events.Connected != nil {
		f.events.Connected(value)
	}
}

func (f *Follower) conn(addr string) (*grpc.ClientConn, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if conn, ok := f.conns[addr]; ok {
		return conn, nil
	}
	creds := f.cfg.TransportCredentials
	if creds == nil {
		creds = insecure.NewCredentials()
	}
	options := append([]grpc.DialOption{
		grpc.WithTransportCredentials(creds),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(f.cfg.MaxRecvMsgSize)),
	}, f.cfg.DialOptions...)
	conn, err := grpc.NewClient(addr, options...)
	if err != nil {
		return nil, fmt.Errorf("dial: %w", err)
	}
	f.conns[addr] = conn
	return conn, nil
}

func (f *Follower) closeConns() {
	f.mu.Lock()
	defer f.mu.Unlock()
	for addr, conn := range f.conns {
		_ = conn.Close()
		delete(f.conns, addr)
	}
}

func classify(err error) string {
	if errors.Is(err, errStreamEnd) {
		return KindStreamEnd
	}
	st, ok := status.FromError(err)
	if !ok {
		return KindRPC
	}
	switch st.Code() {
	case codes.FailedPrecondition:
		for _, detail := range st.Details() {
			if _, isNotLeader := detail.(*pb.NotLeader); isNotLeader {
				return KindNotLeader
			}
		}
		if st.Message() == DisabledMessage {
			return KindDisabled
		}
	case codes.Unimplemented:
		return KindUnimplemented
	}
	return KindRPC
}

func leaderAddr(err error) string {
	st, _ := status.FromError(err)
	for _, detail := range st.Details() {
		if notLeader, ok := detail.(*pb.NotLeader); ok {
			return notLeader.GetLeaderAddr()
		}
	}
	return ""
}
