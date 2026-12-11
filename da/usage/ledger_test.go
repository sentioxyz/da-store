package usage_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/sentioxyz/da-store/da/core"
	ctlmem "github.com/sentioxyz/da-store/da/ctl/mem"
	"github.com/sentioxyz/da-store/da/usage"
)

func newLedger(t *testing.T, store core.UsageStore) (*usage.Ledger, *prometheus.Registry) {
	t.Helper()
	registry := prometheus.NewRegistry()
	ledger, err := usage.New(store, registry)
	if err != nil {
		t.Fatal(err)
	}
	return ledger, registry
}

func stored(t *testing.T, ledger *usage.Ledger, indexerID uint64) uint64 {
	t.Helper()
	total, err := ledger.Stored(context.Background(), indexerID)
	if err != nil {
		t.Fatal(err)
	}
	return total
}

func TestStoredStartsFromTheDurableRecord(t *testing.T) {
	store := ctlmem.New()
	if _, err := store.CreateUsage(context.Background(), core.UsageRecord{IndexerID: 7, StoredBytes: 500, Objects: 3}); err != nil {
		t.Fatal(err)
	}
	ledger, _ := newLedger(t, store)
	if got := stored(t, ledger, 7); got != 500 {
		t.Fatalf("Stored(7) = %d, want 500", got)
	}
	if got := stored(t, ledger, 8); got != 0 {
		t.Fatalf("Stored(8) without a record = %d, want 0", got)
	}
}

func TestAddCountsAtOnceAndFlushPersists(t *testing.T) {
	store := ctlmem.New()
	ledger, registry := newLedger(t, store)
	ctx := context.Background()
	ledger.Add(7, 100, 0)
	ledger.Add(7, 50, 0)
	ledger.Add(9, 10, 0)
	if got := stored(t, ledger, 7); got != 150 {
		t.Fatalf("Stored(7) before flush = %d, want 150", got)
	}
	if _, _, ok, _ := store.LoadUsage(ctx, 7); ok {
		t.Fatal("Add wrote through before Flush")
	}
	if err := ledger.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	record, _, ok, err := store.LoadUsage(ctx, 7)
	if err != nil || !ok || record.StoredBytes != 150 || record.Objects != 2 || record.IndexerID != 7 || record.UpdatedMS == 0 {
		t.Fatalf("record 7 = %+v ok=%t err=%v", record, ok, err)
	}
	if record, _, _, _ := store.LoadUsage(ctx, 9); record.StoredBytes != 10 || record.Objects != 1 {
		t.Fatalf("record 9 = %+v", record)
	}
	if got := stored(t, ledger, 7); got != 150 {
		t.Fatalf("Stored(7) after flush = %d, want 150", got)
	}
	if got := value(t, registry, "da_store_stored_bytes", "indexer", "7"); got != 150 {
		t.Fatalf("da_store_stored_bytes{indexer=7} = %v, want 150", got)
	}
	// A second flush with nothing pending writes nothing.
	_, before, _, _ := store.LoadUsage(ctx, 7)
	if err := ledger.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if _, after, _, _ := store.LoadUsage(ctx, 7); after != before {
		t.Fatal("idle flush rewrote the record")
	}
}

func TestReplicasConvergeThroughTheStore(t *testing.T) {
	store := ctlmem.New()
	ctx := context.Background()
	a, _ := newLedger(t, store)
	b, _ := newLedger(t, store)
	if stored(t, a, 7) != 0 || stored(t, b, 7) != 0 {
		t.Fatal("fresh ledgers should start at zero")
	}
	a.Add(7, 100, 0)
	b.Add(7, 40, 0)
	if err := a.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if err := b.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if got := stored(t, b, 7); got != 140 {
		t.Fatalf("replica b after its flush = %d, want 140", got)
	}
	// a has nothing pending: its next flush refreshes from the store.
	if err := a.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if got := stored(t, a, 7); got != 140 {
		t.Fatalf("replica a after refresh = %d, want 140", got)
	}
}

func TestConcurrentFlushesLoseNothing(t *testing.T) {
	store := ctlmem.New()
	ctx := context.Background()
	const replicas, adds = 8, 25
	var wait sync.WaitGroup
	errs := make(chan error, replicas*adds)
	for range replicas {
		ledger, _ := newLedger(t, store)
		wait.Add(1)
		go func() {
			defer wait.Done()
			for range adds {
				ledger.Add(7, 3, 0)
				errs <- ledger.Flush(ctx)
			}
		}()
	}
	wait.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	record, _, _, _ := store.LoadUsage(ctx, 7)
	if record.StoredBytes != replicas*adds*3 || record.Objects != replicas*adds {
		t.Fatalf("record = %+v, want %d bytes in %d objects", record, replicas*adds*3, replicas*adds)
	}
}

// failingStore fails every call while fail is set.
type failingStore struct {
	*ctlmem.Store
	mu   sync.Mutex
	fail bool
}

var errDown = errors.New("control bucket down")

func (s *failingStore) set(fail bool) { s.mu.Lock(); s.fail = fail; s.mu.Unlock() }
func (s *failingStore) err() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.fail {
		return errDown
	}
	return nil
}
func (s *failingStore) LoadUsage(ctx context.Context, id uint64) (core.UsageRecord, string, bool, error) {
	if err := s.err(); err != nil {
		return core.UsageRecord{}, "", false, err
	}
	return s.Store.LoadUsage(ctx, id)
}
func (s *failingStore) CreateUsage(ctx context.Context, record core.UsageRecord) (string, error) {
	if err := s.err(); err != nil {
		return "", err
	}
	return s.Store.CreateUsage(ctx, record)
}
func (s *failingStore) ReplaceUsage(ctx context.Context, record core.UsageRecord, version string) (string, error) {
	if err := s.err(); err != nil {
		return "", err
	}
	return s.Store.ReplaceUsage(ctx, record, version)
}

func TestFailedFlushKeepsTheDeltaForTheNextOne(t *testing.T) {
	store := &failingStore{Store: ctlmem.New()}
	ledger, registry := newLedger(t, store)
	ctx := context.Background()
	ledger.Add(7, 100, 0)
	store.set(true)
	if err := ledger.Flush(ctx); !errors.Is(err, errDown) {
		t.Fatalf("Flush error = %v, want %v", err, errDown)
	}
	if got := value(t, registry, "da_store_stored_bytes_ledger_errors_total", "op", "flush"); got != 1 {
		t.Fatalf("flush errors = %v, want 1", got)
	}
	ledger.Add(7, 5, 0)
	store.set(false)
	if err := ledger.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if record, _, _, _ := store.LoadUsage(ctx, 7); record.StoredBytes != 105 || record.Objects != 2 {
		t.Fatalf("record = %+v, want 105 bytes in 2 objects", record)
	}
}

func TestStoredReportsALoadFailure(t *testing.T) {
	store := &failingStore{Store: ctlmem.New(), fail: true}
	ledger, registry := newLedger(t, store)
	if _, err := ledger.Stored(context.Background(), 7); !errors.Is(err, errDown) {
		t.Fatalf("Stored error = %v, want %v", err, errDown)
	}
	if got := value(t, registry, "da_store_stored_bytes_ledger_errors_total", "op", "load"); got != 1 {
		t.Fatalf("load errors = %v, want 1", got)
	}
	store.set(false)
	if got := stored(t, ledger, 7); got != 0 {
		t.Fatalf("Stored after recovery = %d", got)
	}
}

func TestRunFlushesUntilCancelled(t *testing.T) {
	store := ctlmem.New()
	ledger, _ := newLedger(t, store)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		ledger.Run(ctx, 5*time.Millisecond, func(error) {})
		close(done)
	}()
	ledger.Add(7, 9, 0)
	deadline := time.Now().Add(5 * time.Second)
	for {
		if record, _, ok, _ := store.LoadUsage(context.Background(), 7); ok && record.StoredBytes == 9 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("Run never flushed")
		}
		time.Sleep(time.Millisecond)
	}
	cancel()
	<-done
}

// seed creates writer 7's record and returns a ledger over store.
func seed(t *testing.T, store core.UsageStore, record core.UsageRecord) *usage.Ledger {
	t.Helper()
	record.IndexerID = 7
	if _, err := store.CreateUsage(context.Background(), record); err != nil {
		t.Fatal(err)
	}
	ledger, _ := newLedger(t, store)
	return ledger
}

func flushAndLoad(t *testing.T, ledger *usage.Ledger, store core.UsageStore) core.UsageRecord {
	t.Helper()
	ctx := context.Background()
	if err := ledger.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	record, _, _, err := store.LoadUsage(ctx, 7)
	if err != nil {
		t.Fatal(err)
	}
	return record
}

func TestFlushSkipsCommitsBeforeCutoff(t *testing.T) {
	store := ctlmem.New()
	ledger := seed(t, store, core.UsageRecord{StoredBytes: 100, Objects: 2, CutoffMS: 1000})
	ledger.Add(7, 50, 999)
	ledger.Add(7, 30, 1000)
	record := flushAndLoad(t, ledger, store)
	if record.StoredBytes != 130 || record.Objects != 3 || record.CutoffMS != 1000 {
		t.Fatalf("record = %+v, want 130 bytes in 3 objects at cutoff 1000", record)
	}
	if record.DeltaAfterCutoffBytes != 0 || record.DeltaAfterCutoffObjects != 0 {
		t.Fatalf("record = %+v, want no delta without a pending cutoff", record)
	}
	// The skipped commit is already in the durable total (the sweep counted
	// it), so the replica's view is the durable total.
	if got := stored(t, ledger, 7); got != 130 {
		t.Fatalf("Stored(7) = %d, want 130", got)
	}
}

func TestFlushSplitsDeltaAfterPendingCutoff(t *testing.T) {
	store := ctlmem.New()
	ledger := seed(t, store, core.UsageRecord{StoredBytes: 100, Objects: 2, PendingCutoffMS: 2000})
	ledger.Add(7, 10, 1999)
	ledger.Add(7, 20, 2000)
	record := flushAndLoad(t, ledger, store)
	if record.StoredBytes != 130 || record.Objects != 4 {
		t.Fatalf("record = %+v, want 130 bytes in 4 objects", record)
	}
	if record.DeltaAfterCutoffBytes != 20 || record.DeltaAfterCutoffObjects != 1 || record.PendingCutoffMS != 2000 {
		t.Fatalf("record = %+v, want a delta of 20 bytes in 1 object", record)
	}
}

func TestFlushZeroStampAlwaysCounts(t *testing.T) {
	store := ctlmem.New()
	ledger := seed(t, store, core.UsageRecord{StoredBytes: 100, Objects: 2, CutoffMS: 1000, PendingCutoffMS: 2000, DeltaAfterCutoffBytes: 4, DeltaAfterCutoffObjects: 1})
	ledger.Add(7, 5, 0)
	record := flushAndLoad(t, ledger, store)
	if record.StoredBytes != 105 || record.Objects != 3 {
		t.Fatalf("record = %+v, want 105 bytes in 3 objects", record)
	}
	if record.DeltaAfterCutoffBytes != 4 || record.DeltaAfterCutoffObjects != 1 {
		t.Fatalf("record = %+v, want the delta unchanged", record)
	}
}

// sweepingStore runs sweep once, just before the first ReplaceUsage, so that
// Replace conflicts the way it would against a concurrent sweep merge.
type sweepingStore struct {
	*ctlmem.Store
	once  sync.Once
	sweep func(*ctlmem.Store)
}

func (s *sweepingStore) ReplaceUsage(ctx context.Context, record core.UsageRecord, version string) (string, error) {
	s.once.Do(func() { s.sweep(s.Store) })
	return s.Store.ReplaceUsage(ctx, record, version)
}

func TestFlushReappliesAfterCASConflict(t *testing.T) {
	store := &sweepingStore{Store: ctlmem.New()}
	store.sweep = func(inner *ctlmem.Store) {
		ctx := context.Background()
		record, version, _, err := inner.LoadUsage(ctx, 7)
		if err != nil {
			t.Error(err)
			return
		}
		record.StoredBytes, record.Objects, record.CutoffMS = 200, 5, 1000
		if _, err := inner.ReplaceUsage(ctx, record, version); err != nil {
			t.Error(err)
		}
	}
	ledger := seed(t, store, core.UsageRecord{StoredBytes: 100, Objects: 2})
	ledger.Add(7, 50, 999)
	ledger.Add(7, 30, 1000)
	record := flushAndLoad(t, ledger, store)
	if record.StoredBytes != 230 || record.Objects != 6 || record.CutoffMS != 1000 {
		t.Fatalf("record = %+v, want 230 bytes in 6 objects at cutoff 1000", record)
	}
	if got := stored(t, ledger, 7); got != 230 {
		t.Fatalf("Stored(7) = %d, want 230", got)
	}
}

func TestFailedFlushKeepsStampsForTheNextOne(t *testing.T) {
	store := &failingStore{Store: ctlmem.New()}
	ledger := seed(t, store, core.UsageRecord{StoredBytes: 100, Objects: 2})
	ctx := context.Background()
	ledger.Add(7, 50, 999)
	store.set(true)
	if err := ledger.Flush(ctx); !errors.Is(err, errDown) {
		t.Fatalf("Flush error = %v, want %v", err, errDown)
	}
	ledger.Add(7, 30, 1000)
	store.set(false)
	// A sweep merges at cutoff 1000 before the retry: the first commit is
	// now in its total, the second is not.
	record, version, _, _ := store.LoadUsage(ctx, 7)
	record.StoredBytes, record.Objects, record.CutoffMS = 150, 3, 1000
	if _, err := store.ReplaceUsage(ctx, record, version); err != nil {
		t.Fatal(err)
	}
	record = flushAndLoad(t, ledger, store)
	if record.StoredBytes != 180 || record.Objects != 4 {
		t.Fatalf("record = %+v, want 180 bytes in 4 objects", record)
	}
}

// value is the gauge or counter name{label=labelValue} in registry, 0 when
// absent.
func value(t *testing.T, registry *prometheus.Registry, name, label, labelValue string) float64 {
	t.Helper()
	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, family := range families {
		if family.GetName() != name {
			continue
		}
		for _, metric := range family.GetMetric() {
			for _, pair := range metric.GetLabel() {
				if pair.GetName() == label && pair.GetValue() == labelValue {
					if metric.GetGauge() != nil {
						return metric.GetGauge().GetValue()
					}
					return metric.GetCounter().GetValue()
				}
			}
		}
	}
	return 0
}
