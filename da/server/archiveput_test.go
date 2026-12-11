package server_test

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"github.com/decred/dcrd/dcrec/secp256k1/v4"
	"github.com/prometheus/client_golang/prometheus"
	pb "github.com/sentioxyz/arbiter-proto/gen/pb"
	"github.com/sentioxyz/da-store/da/blob/mem"
	ctlmem "github.com/sentioxyz/da-store/da/ctl/mem"
	"github.com/sentioxyz/da-store/da/quota"
	"github.com/sentioxyz/da-store/da/releaseauth"
	storegrpc "github.com/sentioxyz/da-store/da/server"
	"github.com/sentioxyz/da-store/da/usage"
	"github.com/sentioxyz/da-store/da/writeauth"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

var archiveAuthority = secp256k1.PrivKeyFromBytes(bytes.Repeat([]byte{0x31}, 32))

// archiveCtx carries an archive put token for payload, with mutate applied
// to its claims.
func archiveCtx(t *testing.T, key *secp256k1.PrivateKey, payload []byte, mutate func(*writeauth.ArchiveClaims)) context.Context {
	t.Helper()
	header := protoHeader(payload)
	claims := writeauth.ArchiveClaims{
		Purpose:       writeauth.ArchivePurpose,
		NetworkID:     testNetwork,
		HolderID:      writeauth.ArchiveHolderID,
		PinPurpose:    writeauth.ArchivePinPurpose,
		ScopeKey:      writeauth.ArchiveScopeKey(testNetwork, 512),
		PayloadHash:   header.GetPayloadHash(),
		PayloadLength: header.GetPayloadLength(),
		IssuedAt:      time.Now().Unix(),
	}
	if mutate != nil {
		mutate(&claims)
	}
	token, err := writeauth.SignArchive(key, claims)
	if err != nil {
		t.Fatal(err)
	}
	return metadata.AppendToOutgoingContext(context.Background(), writeauth.MetadataKey, token)
}

// archiveConfig is a write policy with every indexer-keyed check on, so an
// archive put that touched any of them would fail: a one-put rate quota, a
// one-byte stored-bytes cap and a quarantine of indexer 0 (the zero value of
// an indexer id).
func archiveConfig(t *testing.T, authMode storegrpc.Mode, release storegrpc.ReleaseAuthConfig, writers ...testWriter) (storegrpc.Config, *prometheus.Registry, *ctlmem.Store, *usage.Ledger) {
	t.Helper()
	quotaMode := authMode
	config, registry := writeAuthConfig(t, authMode, quotaMode, quota.Config{PutsPerSecond: 0.001, PutsBurst: 1, BytesPerSecond: 0.001, BytesBurst: 1}, writers...)
	store := ctlmem.New()
	ledger, err := usage.New(store, registry)
	if err != nil {
		t.Fatal(err)
	}
	config.StoredBytesQuota = storegrpc.StoredBytesQuotaConfig{Mode: authMode, Limit: 1, Ledger: ledger}
	quarantine := writeauth.NewQuarantine()
	quarantine.Set([]uint64{0})
	config.WriteQuarantine = storegrpc.WriteQuarantineConfig{Mode: authMode, Set: quarantine}
	config.ReleaseAuth = release
	return config, registry, store, ledger
}

func staticRelease(t *testing.T, mode storegrpc.Mode, keys ...*secp256k1.PrivateKey) storegrpc.ReleaseAuthConfig {
	t.Helper()
	var addresses []string
	for _, key := range keys {
		addresses = append(addresses, writeauth.Address(key.PubKey()))
	}
	verifier, err := releaseauth.NewVerifier(addresses, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	return storegrpc.ReleaseAuthConfig{Mode: mode, Verifier: verifier}
}

func TestArchivePutEnforce(t *testing.T) {
	stranger := secp256k1.PrivKeyFromBytes(bytes.Repeat([]byte{0x32}, 32))
	alice := newTestWriter(t, 1, 0, "snode-a") // indexer 0, quarantined
	config, registry, store, ledger := archiveConfig(t, storegrpc.ModeEnforce, staticRelease(t, storegrpc.ModeEnforce, archiveAuthority), alice)
	client, cleanup := startServerWith(t, mem.New(), config)
	defer cleanup()

	// Accepted inline and streamed, repeatedly: no rate quota, stored-bytes
	// cap or quarantine applies to the Arbiter's archive.
	archives := [][]byte{[]byte("archive one"), []byte("archive two"), bytes.Repeat([]byte("h"), 100)}
	for _, payload := range archives {
		var result *pb.PutPayloadResult
		var err error
		if len(payload) > 64 {
			result, err = putStream(archiveCtx(t, archiveAuthority, payload, nil), client, protoHeader(payload), payload)
		} else {
			result, err = putInline(archiveCtx(t, archiveAuthority, payload, nil), client, payload)
		}
		if err != nil || result.GetCode() != pb.PutCode_PUT_CODE_OK {
			t.Fatalf("archive put = %v, %v", result, err)
		}
	}
	if result, err := putInline(archiveCtx(t, archiveAuthority, archives[0], nil), client, archives[0]); err != nil || !result.GetDeduplicated() {
		t.Fatalf("archive re-put = %v, %v", result, err)
	}
	// The quarantined indexer 0 is still refused: archive attribution does
	// not leak into the indexer path.
	if _, err := putInline(alice.ctx(t, []byte("indexer")), client, []byte("indexer")); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("quarantined indexer: %v, want PERMISSION_DENIED", err)
	}

	payload := []byte("archive refused")
	for name, test := range map[string]struct {
		ctx  context.Context
		code codes.Code
	}{
		"content mismatch": {archiveCtx(t, archiveAuthority, []byte("other"), nil), codes.PermissionDenied},
		"wrong signer":     {archiveCtx(t, stranger, payload, nil), codes.PermissionDenied},
		"wrong holder":     {archiveCtx(t, archiveAuthority, payload, func(c *writeauth.ArchiveClaims) { c.HolderID = "indexer-7" }), codes.PermissionDenied},
		"wrong purpose":    {archiveCtx(t, archiveAuthority, payload, func(c *writeauth.ArchiveClaims) { c.PinPurpose = 1 }), codes.PermissionDenied},
		"wrong scope":      {archiveCtx(t, archiveAuthority, payload, func(c *writeauth.ArchiveClaims) { c.ScopeKey = "history:" + testNetwork + ":0" }), codes.PermissionDenied},
		"wrong network": {archiveCtx(t, archiveAuthority, payload, func(c *writeauth.ArchiveClaims) {
			c.NetworkID, c.ScopeKey = "mainnet", writeauth.ArchiveScopeKey("mainnet", 512)
		}), codes.PermissionDenied},
		"stale":     {archiveCtx(t, archiveAuthority, payload, func(c *writeauth.ArchiveClaims) { c.IssuedAt -= 3600 }), codes.Unauthenticated},
		"malformed": {archiveCtx(t, archiveAuthority, payload, func(c *writeauth.ArchiveClaims) { c.PayloadLength = 0 }), codes.Unauthenticated},
	} {
		if _, err := putInline(test.ctx, client, payload); status.Code(err) != test.code {
			t.Errorf("%s: %v, want %s", name, err, test.code)
		}
	}
	stats, err := client.StatPayloads(context.Background(), &pb.StatPayloadsRequest{PayloadRefs: []string{protoRef(payload)}})
	if err != nil || stats.GetStats()[0].GetCode() == pb.StatCode_STAT_CODE_OK {
		t.Fatalf("a refused archive put was stored: %v, %v", stats, err)
	}

	for result, want := range map[string]float64{
		"archive_ok": 4, "archive_payload_mismatch": 1, "archive_not_allowed": 1, "archive_wrong_scope": 4,
		"archive_stale": 1, "archive_malformed": 1, "ok": 0, "malformed": 0,
	} {
		if got := counter(t, registry, "da_store_write_auth_total", map[string]string{"result": result}); got != want {
			t.Errorf("auth %s = %v, want %v", result, got, want)
		}
	}
	for outcome, want := range map[string]float64{"ok": 3, "deduplicated": 1} {
		if got := counter(t, registry, "da_store_put_total", map[string]string{"indexer": "arbiter_archive", "outcome": outcome}); got != want {
			t.Errorf("arbiter_archive %s = %v, want %v", outcome, got, want)
		}
	}
	if got := counter(t, registry, "da_store_put_refused_total", map[string]string{"indexer": "arbiter_archive", "reason": "permission_denied"}); got != 1 {
		t.Errorf("arbiter_archive refused (content mismatch) = %v, want 1", got)
	}
	for _, name := range []string{"da_store_write_quota_exceeded_total", "da_store_write_quarantined_total"} {
		if got := counter(t, registry, name, map[string]string{"indexer": "arbiter_archive"}); got != 0 {
			t.Errorf("%s{arbiter_archive} = %v, want 0", name, got)
		}
	}
	if err := ledger.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	if record, _, found, _ := store.LoadUsage(context.Background(), 0); found || record.StoredBytes != 0 {
		t.Errorf("archive bytes charged to the ledger: %+v", record)
	}
}

func TestArchivePutDryRunCountsAndAdmits(t *testing.T) {
	stranger := secp256k1.PrivKeyFromBytes(bytes.Repeat([]byte{0x32}, 32))
	config, registry, _, _ := archiveConfig(t, storegrpc.ModeDryRun, staticRelease(t, storegrpc.ModeDryRun, archiveAuthority))
	client, cleanup := startServerWith(t, mem.New(), config)
	defer cleanup()
	payload := []byte("dry run archive")
	for _, ctx := range []context.Context{
		archiveCtx(t, archiveAuthority, payload, nil),
		archiveCtx(t, stranger, payload, nil),
		archiveCtx(t, archiveAuthority, []byte("other"), nil),
	} {
		if result, err := putInline(ctx, client, payload); err != nil || result.GetCode() != pb.PutCode_PUT_CODE_OK {
			t.Fatalf("dry_run archive put = %v, %v", result, err)
		}
	}
	for result, want := range map[string]float64{"archive_ok": 1, "archive_not_allowed": 1, "archive_payload_mismatch": 1} {
		if got := counter(t, registry, "da_store_write_auth_total", map[string]string{"result": result}); got != want {
			t.Errorf("auth %s = %v, want %v", result, got, want)
		}
	}
	if got := counter(t, registry, "da_store_put_total", map[string]string{"indexer": "arbiter_archive", "outcome": "ok"}); got != 1 {
		t.Errorf("arbiter_archive ok = %v, want 1", got)
	}
	if got := counter(t, registry, "da_store_put_total", map[string]string{"indexer": "anonymous", "outcome": "deduplicated"}); got != 2 {
		t.Errorf("anonymous deduplicated = %v, want 2", got)
	}
}

// TestArchivePutWithoutAReleaseAuthorityList: with release enforcement off
// there is no list to verify against, so enforce refuses with a clear
// reason and dry_run counts and admits.
func TestArchivePutWithoutAReleaseAuthorityList(t *testing.T) {
	payload := []byte("no list")
	for _, release := range []storegrpc.ReleaseAuthConfig{
		{Mode: storegrpc.ModeOff},
		// A verifier handed over with release auth off is not used.
		{Mode: storegrpc.ModeOff, Verifier: staticRelease(t, storegrpc.ModeOff, archiveAuthority).Verifier},
	} {
		for _, mode := range []storegrpc.Mode{storegrpc.ModeEnforce, storegrpc.ModeDryRun} {
			config, registry, _, _ := archiveConfig(t, mode, release)
			client, cleanup := startServerWith(t, mem.New(), config)
			_, err := putInline(archiveCtx(t, archiveAuthority, payload, nil), client, payload)
			if mode == storegrpc.ModeEnforce {
				if status.Code(err) != codes.PermissionDenied || !strings.Contains(status.Convert(err).Message(), "archive puts need a release authority list (--enforcement=dry_run|on)") {
					t.Fatalf("enforce without a list: %v", err)
				}
			} else if err != nil {
				t.Fatalf("dry_run without a list: %v", err)
			}
			if got := counter(t, registry, "da_store_write_auth_total", map[string]string{"result": "archive_no_authority"}); got != 1 {
				t.Errorf("%s: archive_no_authority = %v, want 1", mode, got)
			}
			cleanup()
		}
	}
}

// TestArchivePutFollowedList: until the follower installs the Arbiter's
// operational set, enforce refuses archive puts retryably (UNAVAILABLE),
// like a put before the write allowlist loads; afterwards they verify
// against the installed set and a replacement revokes the old signer.
func TestArchivePutFollowedList(t *testing.T) {
	verifier := releaseauth.NewPendingVerifier(time.Minute)
	config, registry, _, _ := archiveConfig(t, storegrpc.ModeEnforce, storegrpc.ReleaseAuthConfig{Mode: storegrpc.ModeEnforce, Verifier: verifier})
	client, cleanup := startServerWith(t, mem.New(), config)
	defer cleanup()
	payload := []byte("followed archive")
	if _, err := putInline(archiveCtx(t, archiveAuthority, payload, nil), client, payload); status.Code(err) != codes.Unavailable {
		t.Fatalf("pending list: %v, want UNAVAILABLE", err)
	}
	if got := counter(t, registry, "da_store_put_refused_total", map[string]string{"indexer": "anonymous", "reason": "release_authority_unavailable"}); got != 1 {
		t.Errorf("refused release_authority_unavailable = %v, want 1", got)
	}
	if got := counter(t, registry, "da_store_write_auth_total", map[string]string{"result": "archive_unavailable"}); got != 1 {
		t.Errorf("archive_unavailable = %v, want 1", got)
	}
	if err := verifier.SetAuthorities([]string{writeauth.Address(archiveAuthority.PubKey())}); err != nil {
		t.Fatal(err)
	}
	if result, err := putInline(archiveCtx(t, archiveAuthority, payload, nil), client, payload); err != nil || result.GetCode() != pb.PutCode_PUT_CODE_OK {
		t.Fatalf("installed list = %v, %v", result, err)
	}
	if err := verifier.SetAuthorities([]string{"0x00000000000000000000000000000000000000aa"}); err != nil {
		t.Fatal(err)
	}
	if _, err := putInline(archiveCtx(t, archiveAuthority, payload, nil), client, payload); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("revoked signer: %v, want PERMISSION_DENIED", err)
	}
}

// TestArchivePutWriteAuthOff: with write auth off the token is not looked at.
func TestArchivePutWriteAuthOff(t *testing.T) {
	registry := prometheus.NewRegistry()
	config := testConfig()
	config.Registerer = registry
	client, cleanup := startServerWith(t, mem.New(), config)
	defer cleanup()
	payload := []byte("off")
	if _, err := putInline(archiveCtx(t, archiveAuthority, []byte("other"), nil), client, payload); err != nil {
		t.Fatal(err)
	}
	if got := counter(t, registry, "da_store_put_total", map[string]string{"indexer": "anonymous", "outcome": "ok"}); got != 1 {
		t.Errorf("anonymous ok = %v, want 1", got)
	}
}
