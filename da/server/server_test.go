package server_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"log"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/decred/dcrd/dcrec/secp256k1/v4"
	"github.com/prometheus/client_golang/prometheus"
	pb "github.com/sentioxyz/arbiter-proto/gen/pb"
	"github.com/sentioxyz/da-store/da/blob"
	"github.com/sentioxyz/da-store/da/blob/faultinject"
	"github.com/sentioxyz/da-store/da/blob/mem"
	"github.com/sentioxyz/da-store/da/core"
	ctlmem "github.com/sentioxyz/da-store/da/ctl/mem"
	"github.com/sentioxyz/da-store/da/releaseauth"
	storegrpc "github.com/sentioxyz/da-store/da/server"
	"github.com/sentioxyz/da-store/da/writeauth"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

func TestStoreLimitsAreConfigSnapshot(t *testing.T) {
	config := testConfig()
	server, err := storegrpc.New(mem.New(), config)
	if err != nil {
		t.Fatal(err)
	}
	config.Limits.MaxChunkBytes++
	limits, err := server.GetStoreLimits(context.Background(), &pb.GetStoreLimitsRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if limits.GetMaxChunkBytes() != testConfig().Limits.MaxChunkBytes {
		t.Fatalf("max_chunk_bytes = %d, want snapshot %d", limits.GetMaxChunkBytes(), testConfig().Limits.MaxChunkBytes)
	}
}

func TestRequestValidationUsesInvalidArgument(t *testing.T) {
	client, cleanup := startServer(t)
	defer cleanup()

	if _, err := client.StatPayloads(context.Background(), &pb.StatPayloadsRequest{}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("empty Stat error = %v, want INVALID_ARGUMENT", err)
	}
	if _, err := client.StatPayloads(context.Background(), &pb.StatPayloadsRequest{PayloadRefs: []string{""}}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("empty Stat ref error = %v, want INVALID_ARGUMENT", err)
	}
	fetch, err := client.FetchPayloads(context.Background(), &pb.FetchPayloadsRequest{})
	if err != nil {
		t.Fatalf("FetchPayloads setup = %v", err)
	}
	if _, err := fetch.Recv(); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("empty Fetch error = %v, want INVALID_ARGUMENT", err)
	}
}

func TestInlineMalformedIsResultNotGRPCError(t *testing.T) {
	client, cleanup := startServer(t)
	defer cleanup()
	result, err := client.PutPayloadInline(context.Background(), &pb.PutPayloadInlineRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if result.GetCode() != pb.PutCode_PUT_CODE_MALFORMED {
		t.Fatalf("code = %v, want MALFORMED", result.GetCode())
	}
}

func TestStatPayloadsIsolatesTransientBackendError(t *testing.T) {
	backend := faultinject.New(mem.New(), faultinject.Config{})
	config := testConfig()
	config.Limits.MaxBatchRefs = 1024
	client, cleanup := startServerWith(t, backend, config)
	defer cleanup()

	goodPayload := []byte("stat-good")
	good, err := client.PutPayloadInline(context.Background(), &pb.PutPayloadInlineRequest{
		Header: protoHeader(goodPayload), Payload: goodPayload,
	})
	if err != nil || good.GetCode() != pb.PutCode_PUT_CODE_OK {
		t.Fatalf("seed good = %+v, %v", good, err)
	}
	faultPayload := []byte("stat-transient-fault")
	faulted, err := client.PutPayloadInline(context.Background(), &pb.PutPayloadInlineRequest{
		Header: protoHeader(faultPayload), Payload: faultPayload,
	})
	if err != nil || faulted.GetCode() != pb.PutCode_PUT_CODE_OK {
		t.Fatalf("seed faulted = %+v, %v", faulted, err)
	}
	faultID, ok := core.ParseRef(faulted.GetPayloadRef())
	if !ok {
		t.Fatalf("parse faulted ref %q", faulted.GetPayloadRef())
	}
	backend.SetStatError(blob.ID{Hash: faultID.Hash, Length: faultID.Length}, errors.New("transient metadata failure"))

	refs := make([]string, 1024)
	for index := range refs {
		refs[index] = good.GetPayloadRef()
	}
	refs[2] = faulted.GetPayloadRef()
	result, err := client.StatPayloads(context.Background(), &pb.StatPayloadsRequest{PayloadRefs: refs})
	if err != nil {
		t.Fatalf("StatPayloads = %v, want gRPC OK with per-ref result", err)
	}
	if len(result.GetStats()) != len(refs) {
		t.Fatalf("stats count = %d, want %d", len(result.GetStats()), len(refs))
	}
	for index, stat := range result.GetStats() {
		if index == 2 {
			if stat.GetCode() != pb.StatCode_STAT_CODE_UNSPECIFIED || stat.GetMessage() == "" {
				t.Fatalf("stats[2] = %+v, want UNSPECIFIED with message", stat)
			}
			continue
		}
		if stat.GetCode() != pb.StatCode_STAT_CODE_OK || stat.GetState() != pb.PayloadState_PAYLOAD_STATE_AVAILABLE {
			t.Fatalf("stats[%d] = %+v, want OK/AVAILABLE", index, stat)
		}
	}
}

func TestReleaseAuthNeedsAVerifier(t *testing.T) {
	config := testConfig()
	for _, mode := range []storegrpc.Mode{storegrpc.ModeDryRun, storegrpc.ModeEnforce} {
		config.ReleaseAuth = storegrpc.ReleaseAuthConfig{Mode: mode}
		if _, err := storegrpc.New(mem.New(), config); err == nil {
			t.Fatalf("release auth %s without a verifier accepted", mode)
		}
	}
}

func TestReleaseAuthEnforceKeepsThePerKeyWatermark(t *testing.T) {
	authority := secp256k1.PrivKeyFromBytes(bytes.Repeat([]byte{5}, 32))
	stranger := secp256k1.PrivKeyFromBytes(bytes.Repeat([]byte{6}, 32))
	verifier, err := releaseauth.NewVerifier([]string{writeauth.Address(authority.PubKey())}, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	var audit bytes.Buffer
	registry := prometheus.NewRegistry()
	pins := ctlmem.New()
	config := testConfig()
	config.AuditLogger = log.New(&audit, "", 0)
	config.Registerer = registry
	config.PinStore = pins
	config.ReleaseAuth = storegrpc.ReleaseAuthConfig{Mode: storegrpc.ModeEnforce, Verifier: verifier}
	server, err := storegrpc.New(mem.New(), config)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	payload := []byte("enforced release")
	stored, err := server.PutPayloadInline(ctx, &pb.PutPayloadInlineRequest{Header: protoHeader(payload), Payload: payload})
	if err != nil || stored.GetCode() != pb.PutCode_PUT_CODE_OK {
		t.Fatalf("put = %+v, %v", stored, err)
	}
	key := &pb.PinKey{HolderId: "arbiter", Purpose: pb.PinPurpose_PIN_PURPOSE_REPLAY, ScopeKey: "42"}
	coreKey := core.PinKey{HolderID: "arbiter", Purpose: pb.PinPurpose_PIN_PURPOSE_REPLAY, ScopeKey: "42"}
	pin := func() {
		t.Helper()
		if _, err := server.PinPayloads(ctx, &pb.PinPayloadsRequest{Key: key, PayloadRefs: []string{stored.GetPayloadRef()}}); err != nil {
			t.Fatal(err)
		}
	}
	iat := time.Now().Unix()
	sign := func(signer *secp256k1.PrivateKey, seq *uint64) string {
		t.Helper()
		iat-- // every token differs from every other, even with the same seq
		token, err := releaseauth.Sign(signer, releaseauth.Claims{Purpose: releaseauth.Purpose, IssuedAt: iat, ReleaseSeq: seq,
			CmdHash: releaseauth.KeyHash(releaseauth.KeyBody{HolderID: "arbiter", Purpose: int32(pb.PinPurpose_PIN_PURPOSE_REPLAY), ScopeKey: "42"})})
		if err != nil {
			t.Fatal(err)
		}
		return token
	}
	seqOf := func(v uint64) *uint64 { return &v }
	release := func(token string) pb.ReleaseCode {
		t.Helper()
		result, err := server.ReleasePins(ctx, &pb.ReleasePinsRequest{Key: key, AuthorityJws: token})
		if err != nil {
			t.Fatal(err)
		}
		return result.GetCode()
	}
	state := func() string {
		t.Helper()
		record, _, _, err := pins.Load(ctx, coreKey)
		if err != nil {
			t.Fatal(err)
		}
		return record.State
	}

	pin()
	first := sign(authority, seqOf(7<<32|1))
	if code := release(first); code != pb.ReleaseCode_RELEASE_CODE_OK || state() != "released" {
		t.Fatalf("first release = %s, state %s", code, state())
	}
	pin() // a failed-over leader re-asserts the key
	for name, token := range map[string]string{
		"replayed old token": sign(authority, seqOf(6<<32|9)),
		"same seq":           sign(authority, seqOf(7<<32|1)),
		"no seq":             sign(authority, nil),
		"foreign signer":     sign(stranger, seqOf(8<<32|1)),
		"empty":              "",
	} {
		if code := release(token); code != pb.ReleaseCode_RELEASE_CODE_UNAUTHORIZED || state() != "active" {
			t.Fatalf("%s: release = %s, state %s; want UNAUTHORIZED and the re-pin kept", name, code, state())
		}
	}
	if code := release(first); code != pb.ReleaseCode_RELEASE_CODE_OK || state() != "active" {
		t.Fatalf("identical retry = %s, state %s; want OK without effect", code, state())
	}
	if code := release(sign(authority, seqOf(8<<32|1))); code != pb.ReleaseCode_RELEASE_CODE_OK || state() != "released" {
		t.Fatalf("new leader's release = %s, state %s", code, state())
	}
	if code := release(sign(authority, seqOf(8<<32|2))); code != pb.ReleaseCode_RELEASE_CODE_OK {
		t.Fatalf("re-release = %s", code)
	}
	for result, want := range map[string]float64{"ok": 3, "seq_stale": 2, "seq_missing": 1, "not_allowed": 1, "missing": 1, "identical_retry": 1} {
		if got := counter(t, registry, "da_store_release_auth_total", map[string]string{"result": result}); got != want {
			t.Errorf("release auth %s = %v, want %v", result, got, want)
		}
	}
	for result, want := range map[string]float64{"release": 2, "watermark": 1} {
		if got := counter(t, registry, "da_store_release_watermark_writes_total", map[string]string{"result": result}); got != want {
			t.Errorf("watermark writes %s = %v, want %v", result, got, want)
		}
	}
	if !strings.Contains(audit.String(), "release_auth=seq_stale signer=") {
		t.Errorf("audit log %q has no seq_stale line", audit.String())
	}
}

func TestReleaseAuthDryRunVerifiesAndNeverRefuses(t *testing.T) {
	authority := secp256k1.PrivKeyFromBytes(bytes.Repeat([]byte{5}, 32))
	stranger := secp256k1.PrivKeyFromBytes(bytes.Repeat([]byte{6}, 32))
	verifier, err := releaseauth.NewVerifier([]string{writeauth.Address(authority.PubKey())}, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	var audit bytes.Buffer
	registry := prometheus.NewRegistry()
	config := testConfig()
	config.AuditLogger = log.New(&audit, "", 0)
	config.Registerer = registry
	config.ReleaseAuth = storegrpc.ReleaseAuthConfig{Mode: storegrpc.ModeDryRun, Verifier: verifier}
	server, err := storegrpc.New(mem.New(), config)
	if err != nil {
		t.Fatal(err)
	}
	key := &pb.PinKey{HolderId: "arbiter", Purpose: pb.PinPurpose_PIN_PURPOSE_REPLAY, ScopeKey: "42"}
	seq := uint64(3)
	claims := releaseauth.Claims{Purpose: releaseauth.Purpose, IssuedAt: time.Now().Unix(), ReleaseSeq: &seq,
		CmdHash: releaseauth.KeyHash(releaseauth.KeyBody{HolderID: "arbiter", Purpose: int32(pb.PinPurpose_PIN_PURPOSE_REPLAY), ScopeKey: "42"})}
	valid, err := releaseauth.Sign(authority, claims)
	if err != nil {
		t.Fatal(err)
	}
	foreign, err := releaseauth.Sign(stranger, claims)
	if err != nil {
		t.Fatal(err)
	}
	for _, token := range []string{valid, foreign, "", "header.payload.signature"} {
		result, err := server.ReleasePins(context.Background(), &pb.ReleasePinsRequest{Key: key, AuthorityJws: token})
		if err != nil || result.GetCode() != pb.ReleaseCode_RELEASE_CODE_OK {
			t.Fatalf("dry_run release with %q = %v, %v; want OK", token, result, err)
		}
	}
	for result, want := range map[string]float64{"ok": 1, "not_allowed": 1, "missing": 1, "malformed": 1} {
		if got := counter(t, registry, "da_store_release_auth_total", map[string]string{"result": result}); got != want {
			t.Errorf("release auth %s = %v, want %v", result, got, want)
		}
	}
	signer := writeauth.Address(authority.PubKey())
	for _, want := range []string{"release_auth=ok signer=" + signer + " release_seq=3", "release_auth=not_allowed", "release_auth=missing"} {
		if !strings.Contains(audit.String(), want) {
			t.Errorf("audit log %q does not contain %q", audit.String(), want)
		}
	}
}

func TestReleaseAcceptsAndAuditLogsAuthorityJWS(t *testing.T) {
	var audit bytes.Buffer
	config := testConfig()
	config.AuditLogger = log.New(&audit, "", 0)
	server, err := storegrpc.New(mem.New(), config)
	if err != nil {
		t.Fatal(err)
	}
	request := &pb.ReleasePinsRequest{
		Key: &pb.PinKey{
			HolderId: "arbiter",
			Purpose:  pb.PinPurpose_PIN_PURPOSE_ARCHIVE,
			ScopeKey: "legal-1",
		},
		AuthorityJws: "header.payload.signature",
	}
	result, err := server.ReleasePins(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	if result.GetCode() != pb.ReleaseCode_RELEASE_CODE_OK {
		t.Fatalf("release = %+v", result)
	}
	for _, want := range []string{"release_pins", `holder="arbiter"`, `authority_jws="header.payload.signature"`} {
		if !strings.Contains(audit.String(), want) {
			t.Fatalf("audit log %q does not contain %q", audit.String(), want)
		}
	}
}

func TestPinRequestValidationUsesInvalidArgument(t *testing.T) {
	server, err := storegrpc.New(mem.New(), testConfig())
	if err != nil {
		t.Fatal(err)
	}
	validKey := &pb.PinKey{HolderId: "h", Purpose: pb.PinPurpose_PIN_PURPOSE_REPLAY}
	requests := []*pb.PinPayloadsRequest{
		{},
		{Key: &pb.PinKey{}, PayloadRefs: []string{"ref"}},
		{Key: &pb.PinKey{HolderId: "h"}, PayloadRefs: []string{"ref"}},
		{Key: validKey},
		{Key: validKey, PayloadRefs: []string{"1", "2", "3", "4", "5"}},
	}
	for index, request := range requests {
		if _, err := server.PinPayloads(context.Background(), request); status.Code(err) != codes.InvalidArgument {
			t.Errorf("request %d error = %v, want INVALID_ARGUMENT", index, err)
		}
	}
}

func TestPutAdmissionRejectsBeforeBackend(t *testing.T) {
	inner := mem.New()
	backend := &blockingStatBackend{
		Backend: inner,
		started: make(chan struct{}),
		release: make(chan struct{}),
	}
	config := testConfig()
	config.Limits.MaxConcurrentPutsGlobal = 1
	config.Limits.MaxConcurrentPutsPeer = 1
	client, cleanup := startServerWith(t, backend, config)
	defer cleanup()

	payload := []byte("abc")
	stream, err := client.PutPayload(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.Send(&pb.PutPayloadFrame{Frame: &pb.PutPayloadFrame_Header{Header: protoHeader(payload)}}); err != nil {
		t.Fatal(err)
	}
	<-backend.started
	if _, err := client.PutPayloadInline(context.Background(), &pb.PutPayloadInlineRequest{
		Header: protoHeader(payload), Payload: payload,
	}); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("second put error = %v, want RESOURCE_EXHAUSTED", err)
	}
	close(backend.release)
	if err := stream.Send(&pb.PutPayloadFrame{Frame: &pb.PutPayloadFrame_Chunk{Chunk: payload}}); err != nil {
		t.Fatal(err)
	}
	if result, err := stream.CloseAndRecv(); err != nil || result.GetCode() != pb.PutCode_PUT_CODE_OK {
		t.Fatalf("first put = %+v, %v", result, err)
	}
}

func TestFetchAdmissionReturnsNoFrames(t *testing.T) {
	inner := mem.New()
	backend := &blockingReadBackend{Backend: inner, started: make(chan struct{}), release: make(chan struct{})}
	config := testConfig()
	config.Limits.MaxConcurrentFetchGlobal = 1
	config.Limits.MaxConcurrentFetchPeer = 1
	client, cleanup := startServerWith(t, backend, config)
	defer cleanup()
	payload := []byte("fetch admission payload")
	stored, err := client.PutPayloadInline(context.Background(), &pb.PutPayloadInlineRequest{Header: protoHeader(payload), Payload: payload})
	if err != nil {
		t.Fatal(err)
	}

	first, err := client.FetchPayloads(context.Background(), &pb.FetchPayloadsRequest{Specs: []*pb.FetchSpec{{PayloadRef: stored.GetPayloadRef()}}})
	if err != nil {
		t.Fatal(err)
	}
	if frame, err := first.Recv(); err != nil || frame.GetBegin() == nil {
		t.Fatalf("first fetch initial frame = %+v, %v", frame, err)
	}
	<-backend.started
	second, err := client.FetchPayloads(context.Background(), &pb.FetchPayloadsRequest{Specs: []*pb.FetchSpec{{PayloadRef: stored.GetPayloadRef()}}})
	if err != nil {
		t.Fatal(err)
	}
	if frame, err := second.Recv(); status.Code(err) != codes.ResourceExhausted || frame != nil {
		t.Fatalf("second fetch frame=%+v error=%v, want no frame + RESOURCE_EXHAUSTED", frame, err)
	}
	close(backend.release)
	for {
		if _, err := first.Recv(); err == io.EOF {
			break
		} else if err != nil {
			t.Fatal(err)
		}
	}
}

func TestPutStreamDeadlinesAbortUpload(t *testing.T) {
	for name, durations := range map[string]struct {
		idle  time.Duration
		total time.Duration
	}{
		"no progress": {idle: 25 * time.Millisecond, total: time.Second},
		"total":       {idle: time.Second, total: 25 * time.Millisecond},
	} {
		t.Run(name, func(t *testing.T) {
			config := testConfig()
			config.Limits.PutNoProgressTimeout = durations.idle
			config.Limits.PutMaxDuration = durations.total
			client, cleanup := startServerWith(t, mem.New(), config)
			defer cleanup()
			payload := []byte("deadline payload")
			stream, err := client.PutPayload(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			if err := stream.Send(&pb.PutPayloadFrame{Frame: &pb.PutPayloadFrame_Header{Header: protoHeader(payload)}}); err != nil {
				t.Fatal(err)
			}
			time.Sleep(75 * time.Millisecond)
			if _, err := stream.CloseAndRecv(); status.Code(err) != codes.DeadlineExceeded {
				t.Fatalf("stream error = %v, want DEADLINE_EXCEEDED", err)
			}
			stat, err := client.StatPayloads(context.Background(), &pb.StatPayloadsRequest{PayloadRefs: []string{protoRef(payload)}})
			if err != nil || len(stat.GetStats()) != 1 || stat.GetStats()[0].GetCode() != pb.StatCode_STAT_CODE_NOT_FOUND {
				t.Fatalf("timed-out upload stat = %+v, %v", stat, err)
			}
		})
	}
}

func startServer(t *testing.T) (pb.PayloadStoreClient, func()) {
	t.Helper()
	return startServerWith(t, mem.New(), testConfig())
}

func startServerWith(t *testing.T, backend blob.Backend, config storegrpc.Config) (pb.PayloadStoreClient, func()) {
	t.Helper()
	listener := bufconn.Listen(1 << 20)
	grpcServer := grpc.NewServer()
	store, err := storegrpc.New(backend, config)
	if err != nil {
		t.Fatal(err)
	}
	store.Register(grpcServer)
	go func() {
		_ = grpcServer.Serve(listener)
	}()
	connection, err := grpc.NewClient(
		"passthrough:///bufconn",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }),
	)
	if err != nil {
		grpcServer.Stop()
		listener.Close()
		t.Fatal(err)
	}
	return pb.NewPayloadStoreClient(connection), func() {
		connection.Close()
		grpcServer.Stop()
		listener.Close()
	}
}

func protoHeader(payload []byte) *pb.PutPayloadHeader {
	hash := sha256.Sum256(payload)
	return &pb.PutPayloadHeader{PayloadHash: "0x" + hex.EncodeToString(hash[:]), PayloadLength: uint64(len(payload))}
}

func protoRef(payload []byte) string {
	hash := sha256.Sum256(payload)
	return core.MintRef(core.ContentID{Hash: hash, Length: uint64(len(payload))})
}

type blockingStatBackend struct {
	blob.Backend
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func (b *blockingStatBackend) Stat(ctx context.Context, id blob.ID) (blob.Info, error) {
	b.once.Do(func() { close(b.started) })
	select {
	case <-b.release:
		return b.Backend.Stat(ctx, id)
	case <-ctx.Done():
		return blob.Info{}, ctx.Err()
	}
}

type blockingReadBackend struct {
	blob.Backend
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func (b *blockingReadBackend) NewRangeReader(ctx context.Context, id blob.ID, offset, length int64) (io.ReadCloser, error) {
	reader, err := b.Backend.NewRangeReader(ctx, id, offset, length)
	if err != nil {
		return nil, err
	}
	return &blockingReader{ReadCloser: reader, started: b.started, release: b.release, once: &b.once}, nil
}

type blockingReader struct {
	io.ReadCloser
	started chan struct{}
	release chan struct{}
	once    *sync.Once
}

func (r *blockingReader) Read(buffer []byte) (int, error) {
	r.once.Do(func() { close(r.started) })
	<-r.release
	return r.ReadCloser.Read(buffer)
}

func testConfig() storegrpc.Config {
	return storegrpc.Config{Limits: core.Limits{
		MaxInlineBytes:  64,
		MaxChunkBytes:   16,
		MaxBatchRefs:    4,
		MaxPayloadBytes: 1024,
		IngestLeaseMS:   60_000,
	}}
}
