package server_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/sentioxyz/da-store/da/blob/mem"
	"github.com/sentioxyz/da-store/da/core"
	ctlmem "github.com/sentioxyz/da-store/da/ctl/mem"
	"github.com/sentioxyz/da-store/da/objects"
	storegrpc "github.com/sentioxyz/da-store/da/server"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// failFirstCreate makes the first CreateObject fail with a non-conflict error.
type failFirstCreate struct {
	core.ObjectStore
	mu     sync.Mutex
	failed bool
}

func (f *failFirstCreate) CreateObject(ctx context.Context, id core.ContentID, record core.ObjectRecord) (string, error) {
	f.mu.Lock()
	first := !f.failed
	f.failed = true
	f.mu.Unlock()
	if first {
		return "", errors.New("control store down")
	}
	return f.ObjectStore.CreateObject(ctx, id, record)
}

func objectRecordsConfig(t *testing.T, store core.ObjectStore, usageStore core.UsageStore, writers ...testWriter) (storegrpc.Config, func(context.Context) error) {
	t.Helper()
	config, _, ledger := storedQuotaConfig(t, storegrpc.ModeEnforce, storegrpc.ModeDryRun, 1<<30, usageStore, writers...)
	recorder, err := objects.NewRecorder(store, 3_600_000, time.Minute, nil)
	if err != nil {
		t.Fatal(err)
	}
	config.ObjectRecords = recorder
	return config, ledger.Flush
}

func idOf(t *testing.T, ref string) core.ContentID {
	t.Helper()
	id, ok := core.ParseRef(ref)
	if !ok {
		t.Fatalf("unparseable ref %q", ref)
	}
	return id
}

func TestPutWritesObjectRecord(t *testing.T) {
	alice := newTestWriter(t, 1, 7, "snode-a")
	store := ctlmem.New()
	config, _ := objectRecordsConfig(t, store, store, alice)
	client, cleanup := startServerWith(t, mem.New(), config)
	defer cleanup()
	payload := []byte("owned payload")
	result, err := putInline(alice.ctx(t, payload), client, payload)
	if err != nil {
		t.Fatal(err)
	}
	record, _, ok, err := store.LoadObject(context.Background(), idOf(t, result.PayloadRef))
	if err != nil || !ok {
		t.Fatalf("LoadObject ok=%v err=%v", ok, err)
	}
	if record.Owner == nil || *record.Owner != 7 {
		t.Fatalf("owner = %v, want 7", record.Owner)
	}
}

func TestPutObjectRecordFailureThenRetryChargesOnce(t *testing.T) {
	alice := newTestWriter(t, 1, 7, "snode-a")
	store := ctlmem.New()
	config, flush := objectRecordsConfig(t, &failFirstCreate{ObjectStore: store}, store, alice)
	client, cleanup := startServerWith(t, mem.New(), config)
	defer cleanup()
	payload := []byte("retried payload")
	if _, err := putInline(alice.ctx(t, payload), client, payload); status.Code(err) != codes.Unavailable {
		t.Fatalf("first put: %v, want UNAVAILABLE", err)
	}
	result, err := putInline(alice.ctx(t, payload), client, payload)
	if err != nil {
		t.Fatal(err)
	}
	if !result.Deduplicated {
		t.Fatal("retry should report Deduplicated")
	}
	if err := flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	record, _, ok, err := store.LoadUsage(context.Background(), 7)
	if err != nil || !ok {
		t.Fatalf("LoadUsage ok=%v err=%v", ok, err)
	}
	if record.StoredBytes != uint64(len(payload)) || record.Objects != 1 {
		t.Fatalf("usage = %+v, want %d bytes, 1 object", record, len(payload))
	}
}

func TestPutRaceLoserDoesNotDoubleCharge(t *testing.T) {
	alice := newTestWriter(t, 1, 7, "snode-a")
	bob := newTestWriter(t, 3, 9, "snode-b")
	store := ctlmem.New()
	config, flush := objectRecordsConfig(t, store, store, alice, bob)
	client, cleanup := startServerWith(t, mem.New(), config)
	defer cleanup()
	payload := []byte("contended payload")
	var wg sync.WaitGroup
	for _, w := range []testWriter{alice, bob} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := putInline(w.ctx(t, payload), client, payload); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if err := flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	var total uint64
	for _, id := range []uint64{7, 9} {
		record, _, _, err := store.LoadUsage(context.Background(), id)
		if err != nil {
			t.Fatal(err)
		}
		total += record.StoredBytes
	}
	if total != uint64(len(payload)) {
		t.Fatalf("total charged = %d, want %d", total, len(payload))
	}
}

func TestPutObjectRecordsOffKeepsTodayCharging(t *testing.T) {
	alice := newTestWriter(t, 1, 7, "snode-a")
	store := ctlmem.New()
	config, _, ledger := storedQuotaConfig(t, storegrpc.ModeEnforce, storegrpc.ModeDryRun, 1<<30, store, alice)
	client, cleanup := startServerWith(t, mem.New(), config)
	defer cleanup()
	payload := []byte("legacy payload")
	result, err := putInline(alice.ctx(t, payload), client, payload)
	if err != nil {
		t.Fatal(err)
	}
	if err := ledger.Flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	record, _, _, err := store.LoadUsage(context.Background(), 7)
	if err != nil {
		t.Fatal(err)
	}
	if record.StoredBytes != uint64(len(payload)) {
		t.Fatalf("stored = %d, want %d", record.StoredBytes, len(payload))
	}
	if _, _, ok, err := store.LoadObject(context.Background(), idOf(t, result.PayloadRef)); err != nil || ok {
		t.Fatalf("object record exists=%v err=%v, want none", ok, err)
	}
}
