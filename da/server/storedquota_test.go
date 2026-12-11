package server_test

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	pb "github.com/sentioxyz/arbiter-proto/gen/pb"
	"github.com/sentioxyz/da-store/da/blob/mem"
	"github.com/sentioxyz/da-store/da/core"
	ctlmem "github.com/sentioxyz/da-store/da/ctl/mem"
	"github.com/sentioxyz/da-store/da/quota"
	storegrpc "github.com/sentioxyz/da-store/da/server"
	"github.com/sentioxyz/da-store/da/usage"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func storedQuotaConfig(t *testing.T, authMode, storedMode storegrpc.Mode, limit uint64, store core.UsageStore, writers ...testWriter) (storegrpc.Config, *prometheus.Registry, *usage.Ledger) {
	t.Helper()
	config, registry := writeAuthConfig(t, authMode, storegrpc.ModeOff, quota.Config{}, writers...)
	ledger, err := usage.New(store, registry)
	if err != nil {
		t.Fatal(err)
	}
	config.StoredBytesQuota = storegrpc.StoredBytesQuotaConfig{Mode: storedMode, Limit: limit, Ledger: ledger}
	return config, registry, ledger
}

func gaugeValue(t *testing.T, registry *prometheus.Registry, name string, labels map[string]string) float64 {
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
			return metric.GetGauge().GetValue()
		}
	}
	return 0
}

func TestStoredBytesQuotaEnforce(t *testing.T) {
	alice := newTestWriter(t, 1, 7, "snode-a")
	bob := newTestWriter(t, 3, 9, "snode-b")
	store := ctlmem.New()
	config, registry, ledger := storedQuotaConfig(t, storegrpc.ModeEnforce, storegrpc.ModeEnforce, 1000, store, alice, bob)
	client, cleanup := startServerWith(t, mem.New(), config)
	defer cleanup()

	first := bytes.Repeat([]byte("a"), 600)
	second := bytes.Repeat([]byte("b"), 600)
	fill := bytes.Repeat([]byte("c"), 400)
	if result, err := putStream(alice.ctx(t, first), client, protoHeader(first), first); err != nil || result.GetCode() != pb.PutCode_PUT_CODE_OK {
		t.Fatalf("first = %v, %v", result, err)
	}
	// A dedupe hit stores nothing new and is not charged.
	if result, err := putStream(alice.ctx(t, first), client, protoHeader(first), first); err != nil || !result.GetDeduplicated() {
		t.Fatalf("dedupe = %v, %v", result, err)
	}
	// 600 + 600 is over the 1000-byte cap: refused before any byte is read,
	// with no retry-after (waiting frees nothing).
	_, err := putStream(alice.ctx(t, second), client, protoHeader(second), second)
	if status.Code(err) != codes.ResourceExhausted || !strings.Contains(status.Convert(err).Message(), "stored-bytes quota exhausted") {
		t.Fatalf("over the stored-bytes cap: %v, want RESOURCE_EXHAUSTED stored-bytes quota exhausted", err)
	}
	// Another writer has its own budget, and stores second first.
	if result, err := putStream(bob.ctx(t, second), client, protoHeader(second), second); err != nil || result.GetCode() != pb.PutCode_PUT_CODE_OK {
		t.Fatalf("other writer = %v, %v", result, err)
	}
	// alice can still re-put content that is already stored (now bob's).
	if result, err := putStream(alice.ctx(t, second), client, protoHeader(second), second); err != nil || !result.GetDeduplicated() {
		t.Fatalf("dedupe of another writer's content = %v, %v", result, err)
	}
	// Exactly up to the cap is fine.
	if result, err := putStream(alice.ctx(t, fill), client, protoHeader(fill), fill); err != nil || result.GetCode() != pb.PutCode_PUT_CODE_OK {
		t.Fatalf("fill to the cap = %v, %v", result, err)
	}
	tiny := []byte("x")
	var trailer metadata.MD
	if _, err := putInline(alice.ctx(t, tiny), client, tiny, grpc.Trailer(&trailer)); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("one byte over the cap: %v, want RESOURCE_EXHAUSTED", err)
	}
	if values := trailer.Get(storegrpc.RetryAfterTrailer); len(values) != 0 {
		t.Fatalf("stored-bytes refusal sent retry-after %v", values)
	}

	if got := counter(t, registry, "da_store_put_refused_total", map[string]string{"indexer": "7", "reason": "quota_stored_bytes"}); got != 2 {
		t.Errorf("refused quota_stored_bytes = %v, want 2", got)
	}
	if got := counter(t, registry, "da_store_write_quota_exceeded_total", map[string]string{"indexer": "7", "dimension": "stored_bytes"}); got != 2 {
		t.Errorf("exceeded stored_bytes = %v, want 2", got)
	}
	if got := gaugeValue(t, registry, "da_store_stored_bytes", map[string]string{"indexer": "7"}); got != 1000 {
		t.Errorf("da_store_stored_bytes{7} = %v, want 1000", got)
	}
	if err := ledger.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	for id, want := range map[uint64]uint64{7: 1000, 9: 600} {
		if record, _, _, _ := store.LoadUsage(context.Background(), id); record.StoredBytes != want {
			t.Errorf("ledger record %d = %+v, want %d bytes", id, record, want)
		}
	}
}

func TestStoredBytesQuotaStartsFromTheDurableLedger(t *testing.T) {
	alice := newTestWriter(t, 1, 7, "snode-a")
	store := ctlmem.New()
	if _, err := store.CreateUsage(context.Background(), core.UsageRecord{IndexerID: 7, StoredBytes: 1000}); err != nil {
		t.Fatal(err)
	}
	config, _, _ := storedQuotaConfig(t, storegrpc.ModeEnforce, storegrpc.ModeEnforce, 1000, store, alice)
	client, cleanup := startServerWith(t, mem.New(), config)
	defer cleanup()
	payload := []byte("new")
	if _, err := putInline(alice.ctx(t, payload), client, payload); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("put by a writer at its cap: %v, want RESOURCE_EXHAUSTED", err)
	}
}

func TestStoredBytesQuotaDryRunCountsButAdmits(t *testing.T) {
	alice := newTestWriter(t, 1, 7, "snode-a")
	config, registry, _ := storedQuotaConfig(t, storegrpc.ModeDryRun, storegrpc.ModeDryRun, 5, ctlmem.New(), alice)
	client, cleanup := startServerWith(t, mem.New(), config)
	defer cleanup()
	for _, payload := range [][]byte{[]byte("one"), []byte("two"), []byte("three")} {
		if _, err := putInline(alice.ctx(t, payload), client, payload); err != nil {
			t.Fatal(err)
		}
	}
	// A token-less put is not attributed, so it is never charged.
	anonymous := []byte("anonymous payload")
	if _, err := putInline(context.Background(), client, anonymous); err != nil {
		t.Fatal(err)
	}
	if got := counter(t, registry, "da_store_write_quota_exceeded_total", map[string]string{"indexer": "7", "dimension": "stored_bytes"}); got != 2 {
		t.Errorf("exceeded = %v, want 2", got)
	}
	if got := gaugeValue(t, registry, "da_store_stored_bytes", map[string]string{"indexer": "7"}); got != 3+3+5 {
		t.Errorf("da_store_stored_bytes{7} = %v, want 11", got)
	}
}

type downUsageStore struct{ core.UsageStore }

func (downUsageStore) LoadUsage(context.Context, uint64) (core.UsageRecord, string, bool, error) {
	return core.UsageRecord{}, "", false, errors.New("control bucket down")
}

func TestStoredBytesQuotaAdmitsWhenTheLedgerIsUnreadable(t *testing.T) {
	alice := newTestWriter(t, 1, 7, "snode-a")
	config, registry, _ := storedQuotaConfig(t, storegrpc.ModeEnforce, storegrpc.ModeEnforce, 1, downUsageStore{ctlmem.New()}, alice)
	client, cleanup := startServerWith(t, mem.New(), config)
	defer cleanup()
	payload := []byte("admitted anyway")
	if result, err := putInline(alice.ctx(t, payload), client, payload); err != nil || result.GetCode() != pb.PutCode_PUT_CODE_OK {
		t.Fatalf("put with an unreadable ledger = %v, %v", result, err)
	}
	if got := counter(t, registry, "da_store_stored_bytes_ledger_errors_total", map[string]string{"op": "load"}); got != 1 {
		t.Errorf("ledger load errors = %v, want 1", got)
	}
}

func TestStoredBytesQuotaValidation(t *testing.T) {
	alice := newTestWriter(t, 1, 7, "snode-a")
	for name, tc := range map[string]struct {
		auth, stored storegrpc.Mode
		limit        uint64
		noLedger     bool
	}{
		"without auth":              {auth: storegrpc.ModeOff, stored: storegrpc.ModeDryRun, limit: 1},
		"enforce over dry_run auth": {auth: storegrpc.ModeDryRun, stored: storegrpc.ModeEnforce, limit: 1},
		"zero limit":                {auth: storegrpc.ModeEnforce, stored: storegrpc.ModeEnforce},
		"no ledger":                 {auth: storegrpc.ModeEnforce, stored: storegrpc.ModeDryRun, limit: 1, noLedger: true},
		"bad mode":                  {auth: storegrpc.ModeEnforce, stored: "on", limit: 1},
	} {
		config, _, _ := storedQuotaConfig(t, storegrpc.ModeDryRun, tc.stored, tc.limit, ctlmem.New(), alice)
		config.WriteAuth.Mode = tc.auth
		if tc.noLedger {
			config.StoredBytesQuota.Ledger = nil
		}
		if _, err := storegrpc.New(mem.New(), config); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}
