package gc

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/sentioxyz/da-store/da/core"
	"github.com/sentioxyz/da-store/da/ctl/mem"
	"github.com/sentioxyz/da-store/da/usage"
)

const (
	testLeaseMS = uint64(60_000)
	testGrace   = 10 * time.Second
	testSweeper = 5 * time.Minute
	// expiredAgo is far enough back that a put's lease is long over.
	expiredAgo = int64(10 * 60_000)
)

type clock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *clock) now() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.t }
func (c *clock) ms() int64      { return c.now().UnixMilli() }
func (c *clock) advance(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

// hookStore runs onObject before each object record is handed to the scan
// (d), and afterList once ListObjectRecords has returned, i.e. between the
// sweep's scan (d) and its merge (e).
type hookStore struct {
	core.GCStore
	onObject          func()
	onPin             func()
	onUsage           func()
	afterList         func()
	beforeCreateUsage func()
}

func (h *hookStore) CreateUsage(ctx context.Context, record core.UsageRecord) (string, error) {
	if hook := h.beforeCreateUsage; hook != nil {
		h.beforeCreateUsage = nil
		hook()
	}
	return h.GCStore.CreateUsage(ctx, record)
}

func (h *hookStore) ListPinRecords(ctx context.Context, fn func(core.PinRecord) error) error {
	if h.onPin == nil {
		return h.GCStore.ListPinRecords(ctx, fn)
	}
	return h.GCStore.ListPinRecords(ctx, func(record core.PinRecord) error {
		h.onPin()
		return fn(record)
	})
}

func (h *hookStore) ListUsageRecords(ctx context.Context, fn func(core.UsageRecord) error) error {
	if h.onUsage == nil {
		return h.GCStore.ListUsageRecords(ctx, fn)
	}
	return h.GCStore.ListUsageRecords(ctx, func(record core.UsageRecord) error {
		h.onUsage()
		return fn(record)
	})
}

func (h *hookStore) ListObjectRecords(ctx context.Context, fn func(core.ContentID, core.ObjectRecord) error) error {
	visit := fn
	if h.onObject != nil {
		visit = func(id core.ContentID, record core.ObjectRecord) error {
			h.onObject()
			return fn(id, record)
		}
	}
	if err := h.GCStore.ListObjectRecords(ctx, visit); err != nil {
		return err
	}
	if h.afterList != nil {
		h.afterList()
	}
	return nil
}

type fixture struct {
	t        *testing.T
	mem      *mem.Store
	store    *hookStore
	clock    *clock
	registry *prometheus.Registry
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	m := mem.New()
	return &fixture{
		t:        t,
		mem:      m,
		store:    &hookStore{GCStore: m},
		clock:    &clock{t: time.UnixMilli(100_000_000)},
		registry: prometheus.NewRegistry(),
	}
}

func (f *fixture) sweeper(mode Mode, holder string, registerer prometheus.Registerer) *Sweeper {
	f.t.Helper()
	s, err := New(Config{
		Store:        f.store,
		Mode:         mode,
		Holder:       holder,
		LeaseMS:      testLeaseMS,
		Grace:        testGrace,
		Interval:     time.Hour,
		SweeperLease: testSweeper,
		Registerer:   registerer,
	})
	if err != nil {
		f.t.Fatal(err)
	}
	s.now = f.clock.now
	s.backoff = func(context.Context, int) error { return nil }
	return s
}

func cid(n byte, length uint64) core.ContentID {
	var id core.ContentID
	id.Hash[0] = n
	id.Length = length
	return id
}

func u64(v uint64) *uint64 { return &v }

func (f *fixture) object(id core.ContentID, owner *uint64, ownerSinceMS, lastPutMS int64) {
	f.t.Helper()
	if _, err := f.mem.CreateObject(context.Background(), id, core.ObjectRecord{Owner: owner, OwnerSinceMS: ownerSinceMS, LastPutMS: lastPutMS}); err != nil {
		f.t.Fatal(err)
	}
}

func (f *fixture) pin(scope, state string, ids ...core.ContentID) {
	f.t.Helper()
	ctx := context.Background()
	key := core.PinKey{HolderID: "arbiter", Purpose: 1, ScopeKey: scope}
	refs := make([]string, 0, len(ids))
	for _, id := range ids {
		refs = append(refs, core.MintRef(id))
	}
	record := core.PinRecord{Holder: key.HolderID, Purpose: int32(key.Purpose), Scope: scope, Epoch: 1, State: state, Refs: refs}
	_, version, ok, err := f.mem.Load(ctx, key)
	if err != nil {
		f.t.Fatal(err)
	}
	if ok {
		_, err = f.mem.Replace(ctx, key, record, version)
	} else {
		_, err = f.mem.Create(ctx, key, record)
	}
	if err != nil {
		f.t.Fatal(err)
	}
}

func (f *fixture) usageRecord(record core.UsageRecord) {
	f.t.Helper()
	if _, err := f.mem.CreateUsage(context.Background(), record); err != nil {
		f.t.Fatal(err)
	}
}

func (f *fixture) loadUsage(id uint64) (core.UsageRecord, string) {
	f.t.Helper()
	record, version, ok, err := f.mem.LoadUsage(context.Background(), id)
	if err != nil || !ok {
		f.t.Fatalf("load usage %d: ok=%v err=%v", id, ok, err)
	}
	return record, version
}

func sweep(t *testing.T, s *Sweeper) Report {
	t.Helper()
	report, err := s.SweepOnce(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return report
}

func TestParseMode(t *testing.T) {
	for in, want := range map[string]Mode{"off": ModeOff, "dry_run": ModeDryRun, "on": ModeOn} {
		got, err := ParseMode(in)
		if err != nil || got != want {
			t.Fatalf("ParseMode(%q) = %q, %v", in, got, err)
		}
	}
	if _, err := ParseMode("dryrun"); err == nil {
		t.Fatal("ParseMode accepted an unknown mode")
	}
}

func TestSweepHeldObjectStaysCharged(t *testing.T) {
	f := newFixture(t)
	now := f.clock.ms()
	id := cid(1, 123)
	f.object(id, u64(7), now-expiredAgo, now-expiredAgo)
	f.pin("s1", "active", id)
	report := sweep(t, f.sweeper(ModeOn, "a", nil))
	if report.LiveBytes[7] != 123 || report.LiveObjects[7] != 1 || report.CollectableBytes[7] != 0 {
		t.Fatalf("report = %+v, want 123 live bytes for 7", report)
	}
	if report.HeldRefs != 1 || report.Scanned != 1 || !report.Wrote {
		t.Fatalf("report = %+v", report)
	}
	record, _ := f.loadUsage(7)
	if record.StoredBytes != 123 || record.Objects != 1 || record.CutoffMS != now || record.PendingCutoffMS != 0 {
		t.Fatalf("usage = %+v", record)
	}
}

func TestSweepReleasedPinAndExpiredLeaseIsCollectable(t *testing.T) {
	f := newFixture(t)
	now := f.clock.ms()
	id := cid(1, 123)
	f.object(id, u64(7), now-expiredAgo, now-expiredAgo)
	f.pin("s1", "released", id)
	f.usageRecord(core.UsageRecord{IndexerID: 7, StoredBytes: 123, Objects: 1})
	report := sweep(t, f.sweeper(ModeOn, "a", nil))
	if report.LiveBytes[7] != 0 || report.CollectableBytes[7] != 123 || report.HeldRefs != 0 {
		t.Fatalf("report = %+v", report)
	}
	record, _ := f.loadUsage(7)
	if record.StoredBytes != 0 || record.Objects != 0 || record.CutoffMS != now {
		t.Fatalf("usage = %+v, want 0 stored", record)
	}
}

func TestSweepFreshLeaseIsLive(t *testing.T) {
	f := newFixture(t)
	k := f.clock.ms()
	edge := k - int64(testLeaseMS) - testGrace.Milliseconds()
	fresh, expired := cid(1, 10), cid(2, 20)
	f.object(fresh, u64(7), edge+1-1000, edge+1)
	f.object(expired, u64(7), edge-1000, edge)
	report := sweep(t, f.sweeper(ModeOn, "a", nil))
	if report.LiveBytes[7] != 10 || report.CollectableBytes[7] != 20 {
		t.Fatalf("report = %+v, want 10 live and 20 collectable", report)
	}
}

func TestSweepUnownedNotCounted(t *testing.T) {
	f := newFixture(t)
	k := f.clock.ms()
	f.object(cid(1, 10), nil, k-1000, k-1000)
	f.object(cid(2, 20), u64(7), k, k)
	report := sweep(t, f.sweeper(ModeOn, "a", nil))
	if len(report.LiveBytes) != 0 || len(report.CollectableBytes) != 0 {
		t.Fatalf("report = %+v, want nothing counted", report)
	}
	if report.Scanned != 2 {
		t.Fatalf("scanned = %d, want 2", report.Scanned)
	}
	if _, _, ok, _ := f.mem.LoadUsage(context.Background(), 7); ok {
		t.Fatal("sweep created a usage record for an owner with nothing live")
	}
}

func TestSweepResurrectionByPin(t *testing.T) {
	f := newFixture(t)
	now := f.clock.ms()
	id := cid(1, 50)
	f.object(id, u64(7), now-expiredAgo, now-expiredAgo)
	f.usageRecord(core.UsageRecord{IndexerID: 7, StoredBytes: 50, Objects: 1})
	s := f.sweeper(ModeOn, "a", nil)
	if report := sweep(t, s); report.CollectableBytes[7] != 50 {
		t.Fatalf("sweep 1 = %+v, want collectable", report)
	}
	if record, _ := f.loadUsage(7); record.StoredBytes != 0 {
		t.Fatalf("after sweep 1 stored = %d, want 0", record.StoredBytes)
	}
	f.pin("s1", "active", id)
	f.clock.advance(time.Hour)
	if report := sweep(t, s); report.LiveBytes[7] != 50 {
		t.Fatalf("sweep 2 = %+v, want live", report)
	}
	if record, _ := f.loadUsage(7); record.StoredBytes != 50 || record.Objects != 1 {
		t.Fatalf("after sweep 2 usage = %+v, want 50 stored", record)
	}
}

func newLedger(t *testing.T, store core.UsageStore) *usage.Ledger {
	t.Helper()
	ledger, err := usage.New(store, nil)
	if err != nil {
		t.Fatal(err)
	}
	return ledger
}

func TestSweepMergeCountsRacingCommitOnce(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	k := f.clock.ms()
	held := cid(1, 60)
	f.object(held, u64(7), k-1, k-1)
	f.pin("s1", "active", held)
	f.usageRecord(core.UsageRecord{IndexerID: 7})
	ledger := newLedger(t, f.mem)
	f.store.afterList = func() {
		// The 40-byte object was committed at K, after the scan's cutoff;
		// the 60-byte one at K-1, already in obj/ and counted by the scan.
		ledger.Add(7, 40, k)
		ledger.Add(7, 60, k-1)
		if err := ledger.Flush(ctx); err != nil {
			t.Error(err)
		}
	}
	sweep(t, f.sweeper(ModeOn, "a", nil))
	f.store.afterList = nil
	record, _ := f.loadUsage(7)
	if record.StoredBytes != 100 || record.Objects != 2 || record.CutoffMS != k || record.PendingCutoffMS != 0 || record.DeltaAfterCutoffBytes != 0 {
		t.Fatalf("after merge usage = %+v, want 100 stored", record)
	}
	if err := ledger.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if record, _ := f.loadUsage(7); record.StoredBytes != 100 {
		t.Fatalf("after no-op flush stored = %d, want 100", record.StoredBytes)
	}
}

func TestSweepCountsStampedPutOnce(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	k := f.clock.ms()
	stamp := k - 1000
	f.object(cid(1, 70), u64(7), stamp, stamp)
	f.object(cid(2, 30), u64(8), stamp, stamp)
	flushedBefore := newLedger(t, f.mem)
	flushedBefore.Add(7, 70, stamp)
	if err := flushedBefore.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	// Writer 8's charge is still unflushed when the sweep runs.
	flushedAfter := newLedger(t, f.mem)
	flushedAfter.Add(8, 30, stamp)

	sweep(t, f.sweeper(ModeOn, "a", nil))
	if err := flushedAfter.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if err := flushedBefore.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if record, _ := f.loadUsage(7); record.StoredBytes != 70 || record.Objects != 1 {
		t.Fatalf("writer 7 usage = %+v, want 70 stored once", record)
	}
	if record, _ := f.loadUsage(8); record.StoredBytes != 30 || record.Objects != 1 || record.CutoffMS != k {
		t.Fatalf("writer 8 usage = %+v, want 30 stored once", record)
	}
}

func TestSweepReplacesStalePendingCutoff(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	k := f.clock.ms()
	// A dead sweep announced cutoff 5 and never merged.
	f.usageRecord(core.UsageRecord{IndexerID: 7, StoredBytes: 100, Objects: 1, CutoffMS: 2, PendingCutoffMS: 5})
	f.object(cid(1, 100), u64(7), 3, 3)
	f.pin("s1", "active", cid(1, 100))
	stamp := k - 1000
	f.object(cid(2, 30), u64(7), stamp, stamp)
	ledger := newLedger(t, f.mem)
	ledger.Add(7, 30, stamp)
	if err := ledger.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if record, _ := f.loadUsage(7); record.StoredBytes != 130 || record.DeltaAfterCutoffBytes != 30 {
		t.Fatalf("flush under a stale cutoff: usage = %+v, want 130 stored", record)
	}
	sweep(t, f.sweeper(ModeOn, "a", nil))
	record, _ := f.loadUsage(7)
	if record.CutoffMS != k || record.PendingCutoffMS != 0 || record.DeltaAfterCutoffBytes != 0 {
		t.Fatalf("usage = %+v, want cutoff %d and no pending", record, k)
	}
	if record.StoredBytes != 130 || record.Objects != 2 {
		t.Fatalf("usage = %+v, want 130 stored (the stale delta is not added twice)", record)
	}
}

func TestSweepSkipsOwnerTakenOverByNewerSweep(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	k := f.clock.ms()
	f.object(cid(1, 10), u64(7), k-1, k-1)
	f.object(cid(2, 20), u64(8), k-1, k-1)
	f.usageRecord(core.UsageRecord{IndexerID: 7, StoredBytes: 999})
	f.usageRecord(core.UsageRecord{IndexerID: 8, StoredBytes: 999})
	f.store.afterList = func() {
		record, version, _, err := f.mem.LoadUsage(ctx, 7)
		if err != nil {
			t.Error(err)
			return
		}
		record.PendingCutoffMS = k + 1
		if _, err := f.mem.ReplaceUsage(ctx, record, version); err != nil {
			t.Error(err)
		}
	}
	report := sweep(t, f.sweeper(ModeOn, "a", nil))
	if report.Skipped != 1 {
		t.Fatalf("skipped = %d, want 1", report.Skipped)
	}
	if record, _ := f.loadUsage(7); record.StoredBytes != 999 || record.PendingCutoffMS != k+1 || record.CutoffMS != 0 {
		t.Fatalf("writer 7 usage = %+v, want untouched by the older sweep", record)
	}
	if record, _ := f.loadUsage(8); record.StoredBytes != 20 || record.CutoffMS != k {
		t.Fatalf("writer 8 usage = %+v, want merged", record)
	}
}

func TestSweepSkipsOwnerWhoseRecordAppearedDuringSweep(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	k := f.clock.ms()
	f.object(cid(1, 10), u64(7), k-1, k-1)
	// A flush creates writer 7's record between the sweep's Load and its
	// Create at (e): the Create conflicts and the reloaded record carries no
	// cutoff of this sweep.
	f.store.beforeCreateUsage = func() {
		if _, err := f.mem.CreateUsage(ctx, core.UsageRecord{IndexerID: 7, StoredBytes: 10, Objects: 1}); err != nil {
			t.Error(err)
		}
	}
	report := sweep(t, f.sweeper(ModeOn, "a", nil))
	if report.Skipped != 1 {
		t.Fatalf("skipped = %d, want 1", report.Skipped)
	}
	if record, _ := f.loadUsage(7); record.CutoffMS != 0 || record.StoredBytes != 10 {
		t.Fatalf("usage = %+v, want the flush's record untouched", record)
	}
}

func TestSweepDryRunWritesNothing(t *testing.T) {
	f := newFixture(t)
	now := f.clock.ms()
	f.object(cid(1, 10), u64(7), now-1, now-1)
	f.object(cid(2, 20), u64(9), now-expiredAgo, now-expiredAgo)
	f.usageRecord(core.UsageRecord{IndexerID: 7, StoredBytes: 500})
	f.usageRecord(core.UsageRecord{IndexerID: 9, StoredBytes: 20, CutoffMS: 1, PendingCutoffMS: 2})
	_, v7 := f.loadUsage(7)
	_, v9 := f.loadUsage(9)
	report := sweep(t, f.sweeper(ModeDryRun, "a", f.registry))
	if report.Wrote {
		t.Fatal("dry_run reported a write")
	}
	if report.LiveBytes[7] != 10 || report.CollectableBytes[9] != 20 {
		t.Fatalf("report = %+v", report)
	}
	if _, v := f.loadUsage(7); v != v7 {
		t.Fatal("dry_run wrote usage/7")
	}
	if _, v := f.loadUsage(9); v != v9 {
		t.Fatal("dry_run wrote usage/9")
	}
	if got := gaugeValue(t, f.registry, "da_store_gc_ledger_drift_bytes", "7"); got != 10-500 {
		t.Fatalf("drift{7} = %v, want -490", got)
	}
}

func TestSweepLeaseExclusive(t *testing.T) {
	f := newFixture(t)
	now := f.clock.ms()
	f.object(cid(1, 10), u64(7), now-1, now-1)
	a := f.sweeper(ModeOn, "a", nil)
	b := f.sweeper(ModeOn, "b", nil)
	sweep(t, a)
	_, usageVersion := f.loadUsage(7)
	_, leaseVersion, _, _ := f.mem.LoadSweeperLease(context.Background())

	f.clock.advance(testSweeper - time.Millisecond)
	if _, err := b.SweepOnce(context.Background()); !errors.Is(err, ErrNotHolder) {
		t.Fatalf("b while a holds: err = %v, want ErrNotHolder", err)
	}
	if _, v := f.loadUsage(7); v != usageVersion {
		t.Fatal("b wrote usage without the lease")
	}
	if _, v, _, _ := f.mem.LoadSweeperLease(context.Background()); v != leaseVersion {
		t.Fatal("b touched the lease")
	}

	f.clock.advance(time.Millisecond)
	sweep(t, b)
	lease, _, _, _ := f.mem.LoadSweeperLease(context.Background())
	if lease.Holder != "b" || lease.ExpiresMS != f.clock.ms()+testSweeper.Milliseconds() {
		t.Fatalf("lease = %+v, want b's", lease)
	}
}

func TestSweepAbortsWhenLeaseLost(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	now := f.clock.ms()
	f.object(cid(1, 10), u64(7), now-1, now-1)
	f.usageRecord(core.UsageRecord{IndexerID: 7, StoredBytes: 999})
	f.store.afterList = func() {
		_, version, _, err := f.mem.LoadSweeperLease(ctx)
		if err != nil {
			t.Error(err)
			return
		}
		if _, err := f.mem.ReplaceSweeperLease(ctx, core.SweeperLease{Holder: "thief", ExpiresMS: now + time.Hour.Milliseconds()}, version); err != nil {
			t.Error(err)
		}
	}
	if _, err := f.sweeper(ModeOn, "a", nil).SweepOnce(ctx); !errors.Is(err, ErrNotHolder) {
		t.Fatalf("err = %v, want ErrNotHolder", err)
	}
	if record, _ := f.loadUsage(7); record.StoredBytes != 999 || record.CutoffMS != 0 {
		t.Fatalf("usage = %+v, want no merge after the lease was lost", record)
	}
}

func TestSweepMetricsRegistered(t *testing.T) {
	f := newFixture(t)
	now := f.clock.ms()
	f.object(cid(1, 10), u64(7), now-1, now-1)
	f.object(cid(2, 20), u64(7), now-expiredAgo, now-expiredAgo)
	s := f.sweeper(ModeOn, "a", f.registry)
	sweep(t, s)
	families, err := f.registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]bool{}
	for _, family := range families {
		got[family.GetName()] = true
	}
	for _, name := range []string{
		"da_store_gc_live_bytes",
		"da_store_gc_collectable_bytes",
		"da_store_gc_held_refs",
		"da_store_gc_objects_scanned",
		"da_store_gc_sweep_duration_seconds",
		"da_store_gc_sweeps_total",
		"da_store_gc_ledger_drift_bytes",
	} {
		if !got[name] {
			t.Errorf("metric %s not registered", name)
		}
	}
	if v := gaugeValue(t, f.registry, "da_store_gc_live_bytes", "7"); v != 10 {
		t.Fatalf("live{7} = %v, want 10", v)
	}
}

func TestSweepResetsVanishedIndexerGauges(t *testing.T) {
	f := newFixture(t)
	now := f.clock.ms()
	f.object(cid(1, 10), u64(7), now-1, now-1)
	s := f.sweeper(ModeOn, "a", f.registry)
	sweep(t, s)
	if v := gaugeValue(t, f.registry, "da_store_gc_live_bytes", "7"); v != 10 {
		t.Fatalf("live{7} = %v, want 10", v)
	}
	f.clock.advance(time.Hour)
	sweep(t, s)
	if hasSeries(t, f.registry, "da_store_gc_live_bytes", "7") {
		t.Fatal("live{7} kept a stale value after writer 7 had nothing live")
	}
}

func hasSeries(t *testing.T, registry *prometheus.Registry, name, indexer string) bool {
	t.Helper()
	_, ok := lookupGauge(t, registry, name, indexer)
	return ok
}

func gaugeValue(t *testing.T, registry *prometheus.Registry, name, indexer string) float64 {
	t.Helper()
	v, ok := lookupGauge(t, registry, name, indexer)
	if !ok {
		t.Fatalf("no %s{indexer=%q}", name, indexer)
	}
	return v
}

func lookupGauge(t *testing.T, registry *prometheus.Registry, name, indexer string) (float64, bool) {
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
			for _, label := range metric.GetLabel() {
				if label.GetName() == "indexer" && label.GetValue() == indexer {
					return metric.GetGauge().GetValue(), true
				}
			}
		}
	}
	return 0, false
}

func TestSweepRenewsLeaseDuringLongScan(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	now := f.clock.ms()
	for n := byte(1); n <= 6; n++ {
		f.object(cid(n, 10), u64(7), now-1, now-1)
	}
	f.usageRecord(core.UsageRecord{IndexerID: 7, StoredBytes: 999})
	a := f.sweeper(ModeOn, "a", nil)
	b := f.sweeper(ModeOn, "b", nil)
	// Each record takes half a sweeper lease, so the scan as a whole runs
	// for three leases; without renewal b would take the lease after the
	// second record.
	f.store.onObject = func() {
		f.clock.advance(testSweeper / 2)
		if err := b.holdLease(ctx); !errors.Is(err, ErrNotHolder) {
			t.Errorf("b took the lease mid-scan: err = %v", err)
		}
	}
	report, err := a.SweepOnce(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if report.Scanned != 6 || !report.Wrote {
		t.Fatalf("report = %+v", report)
	}
	record, _ := f.loadUsage(7)
	if record.StoredBytes != 60 || record.CutoffMS != now {
		t.Fatalf("usage = %+v, want the merge of a's sweep", record)
	}
	lease, _, _, _ := f.mem.LoadSweeperLease(ctx)
	if lease.Holder != "a" || lease.ExpiresMS <= f.clock.ms() {
		t.Fatalf("lease = %+v at %d, want a's live lease", lease, f.clock.ms())
	}
}

func TestSweepAbortsWhenLeaseLostMidScan(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	now := f.clock.ms()
	for n := byte(1); n <= 4; n++ {
		f.object(cid(n, 10), u64(7), now-1, now-1)
	}
	f.usageRecord(core.UsageRecord{IndexerID: 7, StoredBytes: 999})
	visits := 0
	f.store.onObject = func() {
		visits++
		if visits != 2 {
			return
		}
		_, version, _, err := f.mem.LoadSweeperLease(ctx)
		if err != nil {
			t.Error(err)
			return
		}
		if _, err := f.mem.ReplaceSweeperLease(ctx, core.SweeperLease{Holder: "thief", ExpiresMS: f.clock.ms() + time.Hour.Milliseconds()}, version); err != nil {
			t.Error(err)
		}
		// Make the next renewal due, so the scan notices the theft.
		f.clock.advance(testSweeper / 3)
	}
	_, err := f.sweeper(ModeOn, "a", nil).SweepOnce(ctx)
	if !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("err = %v, want ErrLeaseLost", err)
	}
	if visits != 2 {
		t.Fatalf("scan visited %d records after losing the lease at the 2nd, want it to stop", visits)
	}
	if record, _ := f.loadUsage(7); record.StoredBytes != 999 || record.CutoffMS != 0 {
		t.Fatalf("usage = %+v, want no merge after the lease was lost", record)
	}
	if lease, _, _, _ := f.mem.LoadSweeperLease(ctx); lease.Holder != "thief" {
		t.Fatalf("lease = %+v, want the thief's", lease)
	}
}

func TestRunSweepsBeforeFirstInterval(t *testing.T) {
	f := newFixture(t)
	now := f.clock.ms()
	f.object(cid(1, 10), u64(7), now-1, now-1)
	s := f.sweeper(ModeOn, "a", nil) // Interval is an hour
	s.firstDelay = func() time.Duration { return 0 }
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.Run(ctx, func(err error) { t.Error(err) })
	}()
	deadline := time.Now().Add(10 * time.Second)
	for {
		record, _, ok, err := f.mem.LoadUsage(ctx, 7)
		if err != nil {
			t.Fatal(err)
		}
		if ok {
			if record.StoredBytes != 10 {
				t.Fatalf("usage = %+v", record)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("Run did not sweep before the first Interval")
		}
		time.Sleep(time.Millisecond)
	}
	cancel()
	<-done
}

func TestJitteredFirstDelay(t *testing.T) {
	for range 100 {
		if d := jitteredFirstDelay(); d < time.Minute || d >= 2*time.Minute {
			t.Fatalf("first delay = %v, want [1m, 2m)", d)
		}
	}
}

// Listing pins and usage records loads every record on S3 and GCS, so
// either listing alone can outlast a lease; both renew it as they go.
func TestSweepRenewsLeaseDuringLongPinAndUsageListings(t *testing.T) {
	for _, phase := range []string{"pins", "usage"} {
		t.Run(phase, func(t *testing.T) {
			f := newFixture(t)
			ctx := context.Background()
			now := f.clock.ms()
			f.object(cid(1, 10), u64(7), now-1, now-1)
			for n := byte(1); n <= 6; n++ {
				f.pin(fmt.Sprintf("s%d", n), "active", cid(1, 10))
				f.usageRecord(core.UsageRecord{IndexerID: uint64(n), StoredBytes: 999})
			}
			a := f.sweeper(ModeOn, "a", nil)
			b := f.sweeper(ModeOn, "b", nil)
			// Each record takes half a lease, so the listing alone runs for
			// three leases; without renewal b takes the lease mid-listing.
			step := func() {
				f.clock.advance(testSweeper / 2)
				if err := b.holdLease(ctx); !errors.Is(err, ErrNotHolder) {
					t.Errorf("b took the lease while a listed %s: err = %v", phase, err)
				}
			}
			if phase == "pins" {
				f.store.onPin = step
			} else {
				f.store.onUsage = step
			}
			report, err := a.SweepOnce(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if !report.Wrote || report.LiveBytes[7] != 10 {
				t.Fatalf("report = %+v", report)
			}
		})
	}
}
