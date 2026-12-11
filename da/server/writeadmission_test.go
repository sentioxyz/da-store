package server_test

import (
	"bytes"
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/decred/dcrd/dcrec/secp256k1/v4"
	"github.com/prometheus/client_golang/prometheus"
	pb "github.com/sentioxyz/arbiter-proto/gen/pb"
	"github.com/sentioxyz/da-store/da/blob/mem"
	"github.com/sentioxyz/da-store/da/quota"
	storegrpc "github.com/sentioxyz/da-store/da/server"
	"github.com/sentioxyz/da-store/da/writeauth"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const testNetwork = "devnet-test"

type testWriter struct {
	key       *secp256k1.PrivateKey
	indexerID uint64
	node      string
}

func newTestWriter(t *testing.T, seed byte, indexerID uint64, node string) testWriter {
	t.Helper()
	raw := bytes.Repeat([]byte{seed}, 32)
	return testWriter{key: secp256k1.PrivKeyFromBytes(raw), indexerID: indexerID, node: node}
}

func (w testWriter) entry() string {
	return `{"indexer_id":` + strconv.FormatUint(w.indexerID, 10) + `,"signer":"` + writeauth.Address(w.key.PubKey()) + `","snode_node_id":"` + w.node + `"}`
}

func (w testWriter) ctx(t *testing.T, payload []byte) context.Context {
	t.Helper()
	header := protoHeader(payload)
	token, err := writeauth.Sign(w.key, writeauth.Claims{
		Purpose:       writeauth.Purpose,
		NetworkID:     testNetwork,
		IndexerID:     w.indexerID,
		SNodeNodeID:   w.node,
		PayloadHash:   header.GetPayloadHash(),
		PayloadLength: header.GetPayloadLength(),
		IssuedAt:      time.Now().Unix(),
	})
	if err != nil {
		t.Fatal(err)
	}
	return metadata.AppendToOutgoingContext(context.Background(), writeauth.MetadataKey, token)
}

func writeAuthConfig(t *testing.T, authMode, quotaMode storegrpc.Mode, quotaConfig quota.Config, writers ...testWriter) (storegrpc.Config, *prometheus.Registry) {
	t.Helper()
	entries := ""
	for index, writer := range writers {
		if index > 0 {
			entries += ","
		}
		entries += writer.entry()
	}
	list, err := writeauth.ParseAllowlist([]byte(`{"network_id":"` + testNetwork + `","writers":[` + entries + `]}`))
	if err != nil {
		t.Fatal(err)
	}
	verifier, err := writeauth.NewVerifier(list, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	registry := prometheus.NewRegistry()
	config := testConfig()
	config.Registerer = registry
	config.WriteAuth = storegrpc.WriteAuthConfig{Mode: authMode, Verifier: verifier}
	if quotaMode != storegrpc.ModeOff {
		limiter, err := quota.New(quotaConfig)
		if err != nil {
			t.Fatal(err)
		}
		config.WriteQuota = storegrpc.WriteQuotaConfig{Mode: quotaMode, Limiter: limiter}
	}
	return config, registry
}

func putInline(ctx context.Context, client pb.PayloadStoreClient, payload []byte, opts ...grpc.CallOption) (*pb.PutPayloadResult, error) {
	return client.PutPayloadInline(ctx, &pb.PutPayloadInlineRequest{Header: protoHeader(payload), Payload: payload}, opts...)
}

func putStream(ctx context.Context, client pb.PayloadStoreClient, header *pb.PutPayloadHeader, payload []byte) (*pb.PutPayloadResult, error) {
	stream, err := client.PutPayload(ctx)
	if err != nil {
		return nil, err
	}
	if err := stream.Send(&pb.PutPayloadFrame{Frame: &pb.PutPayloadFrame_Header{Header: header}}); err != nil {
		return nil, err
	}
	for offset := 0; offset < len(payload); offset += 16 {
		end := min(offset+16, len(payload))
		if err := stream.Send(&pb.PutPayloadFrame{Frame: &pb.PutPayloadFrame_Chunk{Chunk: payload[offset:end]}}); err != nil {
			break // the server may already have refused; CloseAndRecv reports it
		}
	}
	return stream.CloseAndRecv()
}

func counter(t *testing.T, registry *prometheus.Registry, name string, labels map[string]string) float64 {
	t.Helper()
	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		if family.GetName() != name {
			continue
		}
	metrics:
		for _, metric := range family.GetMetric() {
			for _, pair := range metric.GetLabel() {
				if want, ok := labels[pair.GetName()]; ok && want != pair.GetValue() {
					continue metrics
				}
			}
			return metric.GetCounter().GetValue()
		}
	}
	return 0
}

func TestWriteAuthEnforce(t *testing.T) {
	alice := newTestWriter(t, 1, 7, "snode-a")
	mallory := newTestWriter(t, 2, 8, "snode-m") // not allowlisted
	config, registry := writeAuthConfig(t, storegrpc.ModeEnforce, storegrpc.ModeOff, quota.Config{}, alice)
	client, cleanup := startServerWith(t, mem.New(), config)
	defer cleanup()
	payload := []byte("hello payload")

	if _, err := putInline(context.Background(), client, payload); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("no token: %v, want UNAUTHENTICATED", err)
	}
	if _, err := putInline(mallory.ctx(t, payload), client, payload); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("unlisted writer: %v, want PERMISSION_DENIED", err)
	}
	// A token for other content does not authorise this put.
	if _, err := putInline(alice.ctx(t, []byte("other")), client, payload); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("token for other content: %v, want PERMISSION_DENIED", err)
	}
	result, err := putInline(alice.ctx(t, payload), client, payload)
	if err != nil || result.GetCode() != pb.PutCode_PUT_CODE_OK {
		t.Fatalf("authenticated inline put = %v, %v", result, err)
	}

	large := bytes.Repeat([]byte("x"), 100) // over max_inline_bytes: streamed
	if _, err := putStream(alice.ctx(t, []byte("other")), client, protoHeader(large), large); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("stream with token for other content: %v, want PERMISSION_DENIED", err)
	}
	result, err = putStream(alice.ctx(t, large), client, protoHeader(large), large)
	if err != nil || result.GetCode() != pb.PutCode_PUT_CODE_OK {
		t.Fatalf("authenticated stream put = %v, %v", result, err)
	}

	if got := counter(t, registry, "da_store_write_auth_total", map[string]string{"result": "ok"}); got != 2 {
		t.Errorf("auth ok = %v, want 2", got)
	}
	if got := counter(t, registry, "da_store_write_auth_total", map[string]string{"result": "payload_mismatch"}); got != 2 {
		t.Errorf("auth payload_mismatch = %v, want 2", got)
	}
	if got := counter(t, registry, "da_store_put_total", map[string]string{"indexer": "7", "outcome": "ok"}); got != 2 {
		t.Errorf("puts ok for indexer 7 = %v, want 2", got)
	}
	if got := counter(t, registry, "da_store_put_refused_total", map[string]string{"indexer": "anonymous", "reason": "unauthenticated"}); got != 1 {
		t.Errorf("refused unauthenticated = %v, want 1", got)
	}

	// Reads stay unauthenticated.
	stats, err := client.StatPayloads(context.Background(), &pb.StatPayloadsRequest{PayloadRefs: []string{protoRef(payload)}})
	if err != nil || stats.GetStats()[0].GetCode() != pb.StatCode_STAT_CODE_OK {
		t.Fatalf("stat = %v, %v", stats, err)
	}
}

func TestWriteAuthDryRunRefusesNothing(t *testing.T) {
	alice := newTestWriter(t, 1, 7, "snode-a")
	config, registry := writeAuthConfig(t, storegrpc.ModeDryRun, storegrpc.ModeOff, quota.Config{}, alice)
	client, cleanup := startServerWith(t, mem.New(), config)
	defer cleanup()
	payload := []byte("hello payload")
	for _, ctx := range []context.Context{context.Background(), alice.ctx(t, []byte("other")), alice.ctx(t, payload)} {
		if result, err := putInline(ctx, client, payload); err != nil || result.GetCode() != pb.PutCode_PUT_CODE_OK {
			t.Fatalf("dry_run put = %v, %v", result, err)
		}
	}
	for result, want := range map[string]float64{"missing": 1, "payload_mismatch": 1, "ok": 1} {
		if got := counter(t, registry, "da_store_write_auth_total", map[string]string{"result": result}); got != want {
			t.Errorf("auth %s = %v, want %v", result, got, want)
		}
	}
	// The token-less put and the mismatched one are not attributed.
	for outcome, want := range map[string]float64{"ok": 1, "deduplicated": 1} {
		if got := counter(t, registry, "da_store_put_total", map[string]string{"indexer": "anonymous", "outcome": outcome}); got != want {
			t.Errorf("anonymous %s = %v, want %v", outcome, got, want)
		}
	}
	if got := counter(t, registry, "da_store_put_total", map[string]string{"indexer": "7", "outcome": "deduplicated"}); got != 1 {
		t.Errorf("indexer 7 deduplicated = %v, want 1", got)
	}
}

func TestWriteQuotaEnforce(t *testing.T) {
	alice := newTestWriter(t, 1, 7, "snode-a")
	bob := newTestWriter(t, 3, 0, "snode-b")
	config, registry := writeAuthConfig(t, storegrpc.ModeEnforce, storegrpc.ModeEnforce,
		quota.Config{PutsPerSecond: 0.001, PutsBurst: 4, BytesPerSecond: 0.001, BytesBurst: 1024}, alice, bob)
	client, cleanup := startServerWith(t, mem.New(), config)
	defer cleanup()

	first := bytes.Repeat([]byte("a"), 600)
	second := bytes.Repeat([]byte("b"), 600)
	if result, err := putStream(alice.ctx(t, first), client, protoHeader(first), first); err != nil || result.GetCode() != pb.PutCode_PUT_CODE_OK {
		t.Fatalf("first = %v, %v", result, err)
	}
	// A dedupe hit costs a put but no bytes.
	if result, err := putStream(alice.ctx(t, first), client, protoHeader(first), first); err != nil || !result.GetDeduplicated() {
		t.Fatalf("dedupe = %v, %v", result, err)
	}
	// New content over the remaining 424 bytes is refused, retryably.
	_, err := putStream(alice.ctx(t, second), client, protoHeader(second), second)
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("over byte quota: %v, want RESOURCE_EXHAUSTED", err)
	}
	// Another writer has its own buckets.
	if result, err := putStream(bob.ctx(t, second), client, protoHeader(second), second); err != nil || result.GetCode() != pb.PutCode_PUT_CODE_OK {
		t.Fatalf("other writer = %v, %v", result, err)
	}
	small := []byte("tiny")
	if _, err := putInline(alice.ctx(t, small), client, small); err != nil {
		t.Fatalf("third put: %v", err)
	}
	// Put count: the refused put spent nothing, so this is alice's fourth.
	if _, err := putInline(alice.ctx(t, small), client, small); err != nil {
		t.Fatalf("fourth put: %v", err)
	}
	var trailer metadata.MD
	_, err = putInline(alice.ctx(t, small), client, small, grpc.Trailer(&trailer))
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("over put quota: %v, want RESOURCE_EXHAUSTED", err)
	}
	if values := trailer.Get(storegrpc.RetryAfterTrailer); len(values) != 1 {
		t.Fatalf("retry-after trailer = %v", values)
	}
	for labels, want := range map[[2]string]float64{{"7", "quota_bytes"}: 1, {"7", "quota_puts"}: 1} {
		if got := counter(t, registry, "da_store_put_refused_total", map[string]string{"indexer": labels[0], "reason": labels[1]}); got != want {
			t.Errorf("refused %v = %v, want %v", labels, got, want)
		}
	}
	// The first payload's dedupe hit plus the second "tiny" put.
	if got := counter(t, registry, "da_store_put_bytes_total", map[string]string{"indexer": "7", "kind": "deduplicated"}); got != 600+4 {
		t.Errorf("deduplicated bytes = %v, want 604", got)
	}
	if got := counter(t, registry, "da_store_put_bytes_total", map[string]string{"indexer": "7", "kind": "new"}); got != 600+4 {
		t.Errorf("new bytes = %v, want 604", got)
	}
}

func TestWriteQuotaDryRunCountsButAdmits(t *testing.T) {
	alice := newTestWriter(t, 1, 7, "snode-a")
	config, registry := writeAuthConfig(t, storegrpc.ModeDryRun, storegrpc.ModeDryRun,
		quota.Config{PutsPerSecond: 0.001, PutsBurst: 1, BytesPerSecond: 0.001, BytesBurst: 1024}, alice)
	client, cleanup := startServerWith(t, mem.New(), config)
	defer cleanup()
	for _, payload := range [][]byte{[]byte("one"), []byte("two"), []byte("three")} {
		if _, err := putInline(alice.ctx(t, payload), client, payload); err != nil {
			t.Fatal(err)
		}
	}
	if got := counter(t, registry, "da_store_write_quota_exceeded_total", map[string]string{"indexer": "7", "dimension": "puts"}); got != 2 {
		t.Errorf("exceeded = %v, want 2", got)
	}
}

func TestWritePolicyValidation(t *testing.T) {
	alice := newTestWriter(t, 1, 7, "snode-a")
	quotaConfig := quota.Config{PutsPerSecond: 1, PutsBurst: 1, BytesPerSecond: 1, BytesBurst: 1}
	for name, modes := range map[string][2]storegrpc.Mode{
		"quota without auth":              {storegrpc.ModeOff, storegrpc.ModeDryRun},
		"quota enforce over dry_run auth": {storegrpc.ModeDryRun, storegrpc.ModeEnforce},
		"bad mode":                        {"on", storegrpc.ModeOff},
	} {
		config, _ := writeAuthConfig(t, storegrpc.ModeDryRun, modes[1], quotaConfig, alice)
		config.WriteAuth.Mode = modes[0]
		if _, err := storegrpc.New(mem.New(), config); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	config := testConfig()
	config.WriteAuth.Mode = storegrpc.ModeEnforce
	if _, err := storegrpc.New(mem.New(), config); err == nil {
		t.Error("auth without verifier accepted")
	}
}

func TestWriteAuthBeforeTheAllowlistLoads(t *testing.T) {
	alice := newTestWriter(t, 1, 7, "snode-a")
	payload := []byte("hello payload")
	for _, mode := range []storegrpc.Mode{storegrpc.ModeEnforce, storegrpc.ModeDryRun} {
		verifier, err := writeauth.NewPendingVerifier(testNetwork, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		registry := prometheus.NewRegistry()
		config := testConfig()
		config.Registerer = registry
		config.WriteAuth = storegrpc.WriteAuthConfig{Mode: mode, Verifier: verifier}
		client, cleanup := startServerWith(t, mem.New(), config)
		_, err = putInline(alice.ctx(t, payload), client, payload)
		if mode == storegrpc.ModeEnforce {
			// Retryable: the writer backs off until the allowlist arrives.
			if status.Code(err) != codes.Unavailable {
				t.Fatalf("enforce, no allowlist: %v, want UNAVAILABLE", err)
			}
			if got := counter(t, registry, "da_store_put_refused_total", map[string]string{"indexer": "anonymous", "reason": "allowlist_unavailable"}); got != 1 {
				t.Errorf("refused allowlist_unavailable = %v, want 1", got)
			}
		} else if err != nil {
			t.Fatalf("dry_run, no allowlist: %v", err)
		}
		if got := counter(t, registry, "da_store_write_auth_total", map[string]string{"result": "unavailable"}); got != 1 {
			t.Errorf("%s: auth unavailable = %v, want 1", mode, got)
		}
		list, err := writeauth.ParseAllowlist([]byte(`{"network_id":"` + testNetwork + `","writers":[` + alice.entry() + `]}`))
		if err != nil {
			t.Fatal(err)
		}
		if err := verifier.SetAllowlist(list); err != nil {
			t.Fatal(err)
		}
		if result, err := putInline(alice.ctx(t, []byte("second")), client, []byte("second")); err != nil || result.GetCode() != pb.PutCode_PUT_CODE_OK {
			t.Fatalf("%s: put after the allowlist loads = %v, %v", mode, result, err)
		}
		cleanup()
	}
}

func TestWriteQuarantine(t *testing.T) {
	alice := newTestWriter(t, 1, 7, "snode-a")
	bob := newTestWriter(t, 3, 0, "snode-b")
	for _, mode := range []storegrpc.Mode{storegrpc.ModeEnforce, storegrpc.ModeDryRun} {
		config, registry := writeAuthConfig(t, mode, storegrpc.ModeOff, quota.Config{}, alice, bob)
		quarantine := writeauth.NewQuarantine()
		quarantine.Set([]uint64{7})
		config.WriteQuarantine = storegrpc.WriteQuarantineConfig{Mode: mode, Set: quarantine}
		client, cleanup := startServerWith(t, mem.New(), config)

		payload := []byte("quarantined payload")
		_, inlineErr := putInline(alice.ctx(t, payload), client, payload)
		large := bytes.Repeat([]byte("q"), 100)
		_, streamErr := putStream(alice.ctx(t, large), client, protoHeader(large), large)
		if mode == storegrpc.ModeEnforce {
			if status.Code(inlineErr) != codes.PermissionDenied || status.Code(streamErr) != codes.PermissionDenied {
				t.Fatalf("enforce: quarantined puts = %v, %v; want PERMISSION_DENIED", inlineErr, streamErr)
			}
			if got := counter(t, registry, "da_store_put_refused_total", map[string]string{"indexer": "7", "reason": "quarantined"}); got != 2 {
				t.Errorf("refused quarantined = %v, want 2", got)
			}
			stats, err := client.StatPayloads(context.Background(), &pb.StatPayloadsRequest{PayloadRefs: []string{protoRef(payload)}})
			if err != nil || stats.GetStats()[0].GetCode() == pb.StatCode_STAT_CODE_OK {
				t.Fatalf("a refused put was stored: %v, %v", stats, err)
			}
		} else {
			if inlineErr != nil || streamErr != nil {
				t.Fatalf("dry_run: quarantined puts = %v, %v; want admitted", inlineErr, streamErr)
			}
			if got := counter(t, registry, "da_store_put_refused_total", map[string]string{"indexer": "7", "reason": "quarantined"}); got != 0 {
				t.Errorf("dry_run refused quarantined = %v, want 0", got)
			}
		}
		if got := counter(t, registry, "da_store_write_quarantined_total", map[string]string{"indexer": "7"}); got != 2 {
			t.Errorf("%s: quarantined = %v, want 2", mode, got)
		}
		// Another indexer is unaffected, and a release readmits the first.
		if result, err := putInline(bob.ctx(t, payload), client, payload); err != nil || result.GetCode() != pb.PutCode_PUT_CODE_OK {
			t.Fatalf("%s: other writer = %v, %v", mode, result, err)
		}
		quarantine.Set(nil)
		if result, err := putInline(alice.ctx(t, payload), client, payload); err != nil || result.GetCode() != pb.PutCode_PUT_CODE_OK {
			t.Fatalf("%s: put after release = %v, %v", mode, result, err)
		}
		cleanup()
	}
}

func TestWriteQuarantineValidation(t *testing.T) {
	alice := newTestWriter(t, 1, 7, "snode-a")
	set := writeauth.NewQuarantine()
	for name, tc := range map[string]struct {
		auth       storegrpc.Mode
		quarantine storegrpc.WriteQuarantineConfig
	}{
		"without auth":              {storegrpc.ModeOff, storegrpc.WriteQuarantineConfig{Mode: storegrpc.ModeDryRun, Set: set}},
		"enforce over dry_run auth": {storegrpc.ModeDryRun, storegrpc.WriteQuarantineConfig{Mode: storegrpc.ModeEnforce, Set: set}},
		"without a set":             {storegrpc.ModeEnforce, storegrpc.WriteQuarantineConfig{Mode: storegrpc.ModeEnforce}},
		"bad mode":                  {storegrpc.ModeEnforce, storegrpc.WriteQuarantineConfig{Mode: "on", Set: set}},
	} {
		config, _ := writeAuthConfig(t, storegrpc.ModeDryRun, storegrpc.ModeOff, quota.Config{}, alice)
		config.WriteAuth.Mode = tc.auth
		config.WriteQuarantine = tc.quarantine
		if _, err := storegrpc.New(mem.New(), config); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}
