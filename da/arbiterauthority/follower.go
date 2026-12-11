// Package arbiterauthority keeps the ReleasePins authority list in step with
// the Arbiter: it polls ConsensusHistoryService.GetConsensusHistory on the
// Arbiter data plane and installs the committed operational set, the set the
// Arbiter leader signs ReleasePins with: the
// operations_authority_addresses of the latest consensus update once set, the
// latest authority_addresses before, and the bootstrap authority set while
// no update has committed.
//
// Like da/arbiterallowlist it depends on arbiter-proto only: arbiter-core
// would pull the HouseGate replay stack, ClickHouse and go-ethereum into the
// binary.
//
// THREAT MODEL. The follower trusts the data-plane answer. It does not verify
// the governance signatures on each consensus update (that needs the
// Arbiter's canonical hash of the whole update, which lives in arbiter-core).
// Whoever can answer GetConsensusHistory as a configured Arbiter address, or
// tamper with the plaintext data-plane connection, chooses the release
// signers: it can add its own key and release pins early, or name no usable
// key and stop every release. This is the trust model of the put allowlist
// the store already takes from the Arbiter's TableRegistry stream
// (--write-allowlist-arbiter), and it relies on the same transport controls:
// a NetworkPolicy that limits who can reach and impersonate the Arbiter data
// plane, and Arbiter transport TLS (Config.TransportCredentials from
// da/arbitertls), which narrows the trust to holders of a voter certificate
// from the network CA. A release still needs a valid ES256K token by a listed key for the
// exact pin key, a fresh iat and a release_seq above the key's watermark; the
// follower changes only which keys are listed. Operators who do not accept
// this keep --release-authority-source=static.
package arbiterauthority

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"slices"
	"strings"
	"sync"
	"time"

	pb "github.com/sentioxyz/arbiter-proto/gen/pb"
	"github.com/sentioxyz/da-store/da/releaseauth"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// Error kinds reported through Events.Error, used as metric label values.
const (
	KindRPC             = "rpc"
	KindUnimplemented   = "unimplemented"
	KindNetworkMismatch = "network_mismatch"
	KindBehind          = "behind"
	KindMalformed       = "malformed"
	KindEmpty           = "empty"
	KindInvalid         = "invalid"
)

// DefaultMaxRecvMsgSize bounds one history answer. Every consensus update
// carries its full parameter set; the first answer carries all of them.
const DefaultMaxRecvMsgSize = 64 << 20

// Config configures a Follower.
type Config struct {
	// Addrs are the Arbiter voters' data-plane gRPC addresses. Any voter
	// answers: the history is a local read, so no leader redirect exists; a
	// lagging voter's older answer is ignored.
	Addrs []string
	// NetworkID is the store's network; an answer for another network is
	// refused.
	NetworkID string
	// PollInterval is the wait between successful polls; default 15s.
	PollInterval time.Duration
	// RetryBackoffMin and RetryBackoffMax bound the retry after a failed
	// poll; defaults 1s and 15s.
	RetryBackoffMin time.Duration
	RetryBackoffMax time.Duration
	// CallTimeout bounds one GetConsensusHistory call; default 10s.
	CallTimeout time.Duration
	// MaxRecvMsgSize bounds each answer; <= 0 selects DefaultMaxRecvMsgSize.
	MaxRecvMsgSize int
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
	// Installed runs after a changed authority list is installed.
	Installed func(epoch uint64, addresses []string)
	// Polled runs after every accepted answer, changed or not.
	Polled func(epoch uint64)
	// Error reports a failed call or a refused answer; the current list is
	// kept.
	Error func(kind string, err error)
}

// Follower installs the Arbiter's committed operational set into a
// releaseauth.Verifier.
type Follower struct {
	cfg      Config
	verifier *releaseauth.Verifier
	events   Events

	mu    sync.Mutex
	conns map[string]*grpc.ClientConn

	// Owned by Run.
	have  bool
	epoch uint64
}

// New returns a follower that installs into verifier.
func New(cfg Config, verifier *releaseauth.Verifier, events Events) (*Follower, error) {
	if len(cfg.Addrs) == 0 {
		return nil, errors.New("arbiterauthority: at least one arbiter address is required")
	}
	for _, addr := range cfg.Addrs {
		if strings.TrimSpace(addr) == "" {
			return nil, errors.New("arbiterauthority: empty arbiter address")
		}
	}
	if strings.TrimSpace(cfg.NetworkID) == "" {
		return nil, errors.New("arbiterauthority: network id is required")
	}
	if verifier == nil {
		return nil, errors.New("arbiterauthority: nil verifier")
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 15 * time.Second
	}
	if cfg.RetryBackoffMin <= 0 {
		cfg.RetryBackoffMin = time.Second
	}
	if cfg.RetryBackoffMax < cfg.RetryBackoffMin {
		cfg.RetryBackoffMax = max(15*time.Second, cfg.RetryBackoffMin)
	}
	if cfg.CallTimeout <= 0 {
		cfg.CallTimeout = 10 * time.Second
	}
	if cfg.MaxRecvMsgSize <= 0 {
		cfg.MaxRecvMsgSize = DefaultMaxRecvMsgSize
	}
	if cfg.Logger == nil {
		cfg.Logger = log.New(io.Discard, "", 0)
	}
	return &Follower{cfg: cfg, verifier: verifier, events: events, conns: make(map[string]*grpc.ClientConn)}, nil
}

// Run polls until ctx ends, one configured voter per poll in turn: a voter
// that answers but stopped applying updates would otherwise hide a later
// revocation forever. A failed or refused poll keeps the current list and
// waits a growing backoff.
func (f *Follower) Run(ctx context.Context) {
	defer f.closeConns()
	backoff := f.cfg.RetryBackoffMin
	next := 0
	for ctx.Err() == nil {
		addr := f.cfg.Addrs[next%len(f.cfg.Addrs)]
		next++
		wait := f.cfg.PollInterval
		if kind, err := f.Poll(ctx, addr); err != nil {
			if ctx.Err() != nil {
				return
			}
			f.report(kind, fmt.Errorf("arbiter %s: %w", addr, err))
			wait = backoff
			backoff = min(backoff*2, f.cfg.RetryBackoffMax)
		} else {
			backoff = f.cfg.RetryBackoffMin
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
	}
}

// Poll asks addr once and installs the answer's operational set. It returns
// the error kind and error of a failed call or a refused answer.
func (f *Follower) Poll(ctx context.Context, addr string) (string, error) {
	conn, err := f.conn(addr)
	if err != nil {
		return KindRPC, err
	}
	// Ask from the epoch before the one already seen, so the answer always
	// carries the latest update: every update holds the complete sets.
	from := uint64(0)
	if f.have && f.epoch > 0 {
		from = f.epoch - 1
	}
	callCtx, cancel := context.WithTimeout(ctx, f.cfg.CallTimeout)
	history, err := pb.NewConsensusHistoryServiceClient(conn).GetConsensusHistory(callCtx, &pb.GetConsensusHistoryRequest{FromEpoch: from})
	cancel()
	if err != nil {
		if status.Code(err) == codes.Unimplemented {
			return KindUnimplemented, fmt.Errorf("the arbiter does not serve ConsensusHistoryService: %w", err)
		}
		return KindRPC, err
	}
	if got := history.GetNetworkId(); got != f.cfg.NetworkID {
		return KindNetworkMismatch, fmt.Errorf("answer is for network %q, not %q", got, f.cfg.NetworkID)
	}
	epoch := history.GetCurrentEpoch()
	if f.have && epoch < f.epoch {
		// A lagging voter: never roll back to an older set.
		return KindBehind, fmt.Errorf("answer is at epoch %d, behind the followed epoch %d", epoch, f.epoch)
	}
	addresses, err := operationalSet(history, from)
	if err != nil {
		return KindMalformed, err
	}
	if len(addresses) == 0 {
		return KindEmpty, fmt.Errorf("epoch %d names no operational authority; keeping the current list", epoch)
	}
	// The followed epoch advances only with a list that is installed (or
	// already in force): an answer whose list is refused must not make a
	// valid older answer from another voter look behind.
	changed := !f.verifier.Ready() || !slices.Equal(f.verifier.Authorities(), addresses)
	if changed {
		if err := f.verifier.SetAuthorities(addresses); err != nil {
			return KindInvalid, fmt.Errorf("epoch %d: %w; keeping the current list", epoch, err)
		}
	}
	f.have, f.epoch = true, epoch
	if f.events.Polled != nil {
		f.events.Polled(epoch)
	}
	if changed {
		f.cfg.Logger.Printf("release authority list from arbiter consensus epoch %d: %s", epoch, strings.Join(addresses, ","))
		if f.events.Installed != nil {
			f.events.Installed(epoch, addresses)
		}
	}
	return "", nil
}

// operationalSet is the committed operational set at the answer's current
// epoch, lowercase, sorted and unique.
func operationalSet(history *pb.ConsensusHistory, from uint64) ([]string, error) {
	epoch := history.GetCurrentEpoch()
	updates := history.GetUpdates()
	if epoch == 0 {
		if len(updates) != 0 {
			return nil, fmt.Errorf("answer at epoch 0 carries %d updates", len(updates))
		}
		return normalize(history.GetBootstrapAuthorityAddresses()), nil
	}
	if from >= epoch || len(updates) == 0 {
		return nil, fmt.Errorf("answer at epoch %d carries no update from epoch %d", epoch, from)
	}
	last := updates[len(updates)-1].GetUpdate()
	if last.GetExpectedEpoch() != epoch-1 {
		return nil, fmt.Errorf("answer at epoch %d ends with the update for epoch %d", epoch, last.GetExpectedEpoch())
	}
	if ops := last.GetOperationsAuthorityAddresses(); len(ops) != 0 {
		return normalize(ops), nil
	}
	return normalize(last.GetAuthorityAddresses()), nil
}

func normalize(addresses []string) []string {
	out := make([]string, 0, len(addresses))
	for _, a := range addresses {
		if a = strings.ToLower(strings.TrimSpace(a)); a != "" {
			out = append(out, a)
		}
	}
	slices.Sort(out)
	return slices.Compact(out)
}

func (f *Follower) report(kind string, err error) {
	f.cfg.Logger.Printf("release authority (%s): %v", kind, err)
	if f.events.Error != nil {
		f.events.Error(kind, err)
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
