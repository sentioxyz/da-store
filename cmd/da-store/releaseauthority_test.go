package main

import (
	"bytes"
	"context"
	"log"
	"net"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/decred/dcrd/dcrec/secp256k1/v4"
	pb "github.com/sentioxyz/arbiter-proto/gen/pb"
	"github.com/sentioxyz/da-store/da/releaseauth"
	"github.com/sentioxyz/da-store/da/writeauth"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const testFollowNetwork = "devnet-follow"

func TestReleaseAuthoritySourceValidates(t *testing.T) {
	if cfg := defaultConfig(); cfg.ReleaseAuthoritySource != releaseAuthoritySourceStatic || cfg.ReleaseAuthorityPollInterval != 15*time.Second {
		t.Fatalf("defaults = %q %s", cfg.ReleaseAuthoritySource, cfg.ReleaseAuthorityPollInterval)
	}
	environment := map[string]string{
		"DA_STORE_ENFORCEMENT":                     "on",
		"DA_STORE_RELEASE_AUTHORITY_SOURCE":        "follow",
		"DA_STORE_RELEASE_AUTHORITY_ARBITER":       "arb-0:9000, arb-1:9000",
		"DA_STORE_RELEASE_AUTHORITY_NETWORK_ID":    testFollowNetwork,
		"DA_STORE_RELEASE_AUTHORITY_POLL_INTERVAL": "5s",
	}
	cfg, err := parseConfig([]string{"--dev"}, func(name string) (string, bool) {
		value, ok := environment[name]
		return value, ok
	}, os.Stderr)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.ReleaseAuthoritySource != "follow" || cfg.ReleaseAuthorityArbiter != "arb-0:9000, arb-1:9000" || cfg.ReleaseAuthorityNetworkID != testFollowNetwork || cfg.ReleaseAuthorityPollInterval != 5*time.Second {
		t.Fatalf("parsed = %+v", cfg)
	}
	if err := cfg.validate(); err != nil {
		t.Fatal(err)
	}
	follow := func(c *config) {
		c.Enforcement, c.ReleaseAuthoritySource, c.ReleaseAuthorityArbiter, c.ReleaseAuthorityNetworkID = "dry_run", "follow", "arb-0:9000", testFollowNetwork
	}
	for name, tc := range map[string]struct {
		mutate func(*config)
		want   string
	}{
		"bad source":             {func(c *config) { c.ReleaseAuthoritySource = "both" }, "static or follow"},
		"follow with off":        {func(c *config) { follow(c); c.Enforcement = "off" }, "need --enforcement=dry_run or on"},
		"arbiter with off":       {func(c *config) { c.ReleaseAuthorityArbiter = "arb-0:9000" }, "need --enforcement=dry_run or on"},
		"follow and static list": {func(c *config) { follow(c); c.ReleaseAuthorityAddresses = testAuthority }, "mutually exclusive"},
		"follow without arbiter": {func(c *config) { follow(c); c.ReleaseAuthorityArbiter = " , " }, "--release-authority-arbiter"},
		"follow without network": {func(c *config) { follow(c); c.ReleaseAuthorityNetworkID = "" }, "--release-authority-network-id"},
		"follow zero poll":       {func(c *config) { follow(c); c.ReleaseAuthorityPollInterval = 0 }, "poll-interval"},
		"static with arbiter": {func(c *config) {
			c.Enforcement, c.ReleaseAuthorityAddresses, c.ReleaseAuthorityArbiter = "dry_run", testAuthority, "arb-0:9000"
		}, "need --release-authority-source=follow"},
	} {
		cfg := defaultConfig()
		cfg.Dev = true
		tc.mutate(&cfg)
		if err := cfg.validate(); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: %v, want an error naming %q", name, err, tc.want)
		}
	}
}

// historyServer is a TCP ConsensusHistoryService whose operational set the
// test changes.
type historyServer struct {
	pb.UnimplementedConsensusHistoryServiceServer
	mu      sync.Mutex
	updates []*pb.UpdateConsensusParamsCmd
}

func (h *historyServer) commit(governance string, ops ...string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.updates = append(h.updates, &pb.UpdateConsensusParamsCmd{Update: &pb.ConsensusParamsUpdate{
		NetworkId: testFollowNetwork, ExpectedEpoch: uint64(len(h.updates)), AuthorityAddresses: []string{governance}, OperationsAuthorityAddresses: ops}})
}

func (h *historyServer) GetConsensusHistory(_ context.Context, req *pb.GetConsensusHistoryRequest) (*pb.ConsensusHistory, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := &pb.ConsensusHistory{NetworkId: testFollowNetwork, CurrentEpoch: uint64(len(h.updates))}
	if from := req.GetFromEpoch(); from < uint64(len(h.updates)) {
		out.Updates = h.updates[from:]
	}
	return out, nil
}

func serveHistory(t *testing.T, h *historyServer) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		if strings.Contains(err.Error(), "operation not permitted") {
			t.Skipf("host sandbox forbids loopback listeners: %v", err)
		}
		t.Fatal(err)
	}
	server := grpc.NewServer()
	pb.RegisterConsensusHistoryServiceServer(server, h)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	return listener.Addr().String()
}

// TestDevModeReleaseAuthorityFollowSmoke: under --enforcement=on with
// --release-authority-source=follow the store refuses releases until the
// arbiter's operational set loads, then accepts only that set's keys, and a
// governance revocation reaches it on the next poll. The watermark rules are
// unchanged.
func TestDevModeReleaseAuthorityFollowSmoke(t *testing.T) {
	governance := secp256k1.PrivKeyFromBytes(bytes.Repeat([]byte{9}, 32))
	opsA := secp256k1.PrivKeyFromBytes(bytes.Repeat([]byte{10}, 32))
	opsB := secp256k1.PrivKeyFromBytes(bytes.Repeat([]byte{11}, 32))
	history := &historyServer{}
	history.commit(writeauth.Address(governance.PubKey()), writeauth.Address(opsA.PubKey()), writeauth.Address(opsB.PubKey()))
	arbiter := serveHistory(t, history)

	var logs bytes.Buffer
	var logMu sync.Mutex
	cfg := defaultConfig()
	cfg.Dev = true
	cfg.DataListenAddr = "127.0.0.1:0"
	cfg.Enforcement = "on"
	cfg.ReleaseAuthoritySource = "follow"
	cfg.ReleaseAuthorityArbiter = arbiter
	cfg.ReleaseAuthorityNetworkID = testFollowNetwork
	cfg.ReleaseAuthorityPollInterval = 20 * time.Millisecond
	running, err := start(context.Background(), cfg, log.New(&lockedWriter{w: &logs, mu: &logMu}, "", 0))
	if err != nil {
		if strings.Contains(err.Error(), "operation not permitted") {
			t.Skipf("host sandbox forbids loopback listeners: %v", err)
		}
		t.Fatal(err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = running.Shutdown(ctx)
	}()
	connection, err := grpc.NewClient(running.ControlAddr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()
	lifecycle := pb.NewPayloadLifecycleClient(connection)
	seq := uint64(1<<32 | 1)
	release := func(signer *secp256k1.PrivateKey, scope string) pb.ReleaseCode {
		t.Helper()
		seq++
		s := seq
		token, err := releaseauth.Sign(signer, releaseauth.Claims{Purpose: releaseauth.Purpose, IssuedAt: time.Now().Unix(), ReleaseSeq: &s,
			CmdHash: releaseauth.KeyHash(releaseauth.KeyBody{HolderID: "arbiter", Purpose: int32(pb.PinPurpose_PIN_PURPOSE_REPLAY), ScopeKey: scope})})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		result, err := lifecycle.ReleasePins(ctx, &pb.ReleasePinsRequest{Key: &pb.PinKey{HolderId: "arbiter", Purpose: pb.PinPurpose_PIN_PURPOSE_REPLAY, ScopeKey: scope}, AuthorityJws: token})
		if err != nil {
			t.Fatal(err)
		}
		return result.GetCode()
	}
	eventually := func(what string, ok func() bool) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for !ok() {
			if time.Now().After(deadline) {
				logMu.Lock()
				defer logMu.Unlock()
				t.Fatalf("%s did not happen:\n%s", what, logs.String())
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	eventually("the operations key is accepted", func() bool { return release(opsA, "1") == pb.ReleaseCode_RELEASE_CODE_OK })
	if code := release(governance, "2"); code != pb.ReleaseCode_RELEASE_CODE_UNAUTHORIZED {
		t.Fatalf("governance key release = %s", code)
	}
	// Governance revokes opsA.
	history.commit(writeauth.Address(governance.PubKey()), writeauth.Address(opsB.PubKey()))
	eventually("the revocation reaches the store", func() bool { return release(opsA, "3") == pb.ReleaseCode_RELEASE_CODE_UNAUTHORIZED })
	if code := release(opsB, "4"); code != pb.ReleaseCode_RELEASE_CODE_OK {
		t.Fatalf("remaining operations key release = %s", code)
	}
	logMu.Lock()
	defer logMu.Unlock()
	for _, want := range []string{"follows the arbiter's committed operational set", "release_auth=not_allowed", "release authority list from arbiter consensus epoch 2"} {
		if !strings.Contains(logs.String(), want) {
			t.Errorf("logs do not contain %q:\n%s", want, logs.String())
		}
	}
}

// TestDevModeReleaseAuthorityFollowDryRunPending: dry_run with a followed
// list that never loads (no arbiter answers) counts every token as
// unavailable and still releases, exactly as dry_run does for any failure.
func TestDevModeReleaseAuthorityFollowDryRunPending(t *testing.T) {
	signer := secp256k1.PrivKeyFromBytes(bytes.Repeat([]byte{12}, 32))
	var logs bytes.Buffer
	var logMu sync.Mutex
	cfg := defaultConfig()
	cfg.Dev = true
	cfg.DataListenAddr = "127.0.0.1:0"
	cfg.Enforcement = "dry_run"
	cfg.ReleaseAuthoritySource = "follow"
	cfg.ReleaseAuthorityArbiter = "127.0.0.1:1" // nothing listens
	cfg.ReleaseAuthorityNetworkID = testFollowNetwork
	running, err := start(context.Background(), cfg, log.New(&lockedWriter{w: &logs, mu: &logMu}, "", 0))
	if err != nil {
		if strings.Contains(err.Error(), "operation not permitted") {
			t.Skipf("host sandbox forbids loopback listeners: %v", err)
		}
		t.Fatal(err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = running.Shutdown(ctx)
	}()
	connection, err := grpc.NewClient(running.ControlAddr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer connection.Close()
	seq := uint64(1<<32 | 1)
	token, err := releaseauth.Sign(signer, releaseauth.Claims{Purpose: releaseauth.Purpose, IssuedAt: time.Now().Unix(), ReleaseSeq: &seq,
		CmdHash: releaseauth.KeyHash(releaseauth.KeyBody{HolderID: "arbiter", Purpose: int32(pb.PinPurpose_PIN_PURPOSE_REPLAY), ScopeKey: "1"})})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	result, err := pb.NewPayloadLifecycleClient(connection).ReleasePins(ctx, &pb.ReleasePinsRequest{Key: &pb.PinKey{HolderId: "arbiter", Purpose: pb.PinPurpose_PIN_PURPOSE_REPLAY, ScopeKey: "1"}, AuthorityJws: token})
	if err != nil || result.GetCode() != pb.ReleaseCode_RELEASE_CODE_OK {
		t.Fatalf("dry_run release while pending = %v, %v; want OK", result, err)
	}
	logMu.Lock()
	defer logMu.Unlock()
	if !strings.Contains(logs.String(), "release_auth=unavailable") {
		t.Fatalf("logs do not count the token unavailable:\n%s", logs.String())
	}
}

type lockedWriter struct {
	w  *bytes.Buffer
	mu *sync.Mutex
}

func (l *lockedWriter) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.w.Write(p)
}
