package archive

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/sentioxyz/da-store/da/blob"
	"github.com/sentioxyz/da-store/da/blob/faultinject"
	blobmem "github.com/sentioxyz/da-store/da/blob/mem"
	"github.com/sentioxyz/da-store/da/core"
	ctlmem "github.com/sentioxyz/da-store/da/ctl/mem"
)

type fixture struct {
	primary  *faultinject.Backend
	archive  *flakyBackend
	store    *ctlmem.Store
	archiver *Archiver
	clock    *clock
}

type clock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *clock) advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	f := &fixture{
		primary: faultinject.New(blobmem.New(), faultinject.Config{}),
		archive: &flakyBackend{Backend: blobmem.New()},
		store:   ctlmem.New(),
		clock:   &clock{now: time.UnixMilli(1_000_000)},
	}
	f.archiver = f.newArchiver(t, "replica-a")
	return f
}

func (f *fixture) newArchiver(t *testing.T, holder string) *Archiver {
	t.Helper()
	archiver, err := New(Config{
		Store:       f.store,
		Copier:      Copier{Source: f.primary, Dest: f.archive},
		Holder:      holder,
		Lease:       time.Minute,
		Interval:    time.Second,
		Concurrency: 4,
	})
	if err != nil {
		t.Fatal(err)
	}
	archiver.now = f.clock.Now
	return archiver
}

// put stores data in the primary tier under its content id and queues it.
func (f *fixture) put(t *testing.T, data []byte) core.ContentID {
	t.Helper()
	id := core.ContentID{Hash: sha256.Sum256(data), Length: uint64(len(data))}
	f.store_(t, f.primary, id, data)
	if err := (Queue{Store: f.store, Now: f.clock.Now}).Enqueue(context.Background(), id, false); err != nil {
		t.Fatal(err)
	}
	return id
}

func (f *fixture) store_(t *testing.T, backend blob.Backend, id core.ContentID, data []byte) {
	t.Helper()
	writer, err := backend.NewWriter(context.Background(), blob.ID{Hash: id.Hash, Length: id.Length})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := writer.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := writer.Commit(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func archived(t *testing.T, backend blob.Backend, id core.ContentID) []byte {
	t.Helper()
	reader, info, err := blob.Open(context.Background(), backend, blob.ID{Hash: id.Hash, Length: id.Length}, 0, -1)
	if err != nil {
		t.Fatal(err)
	}
	if !info.Exists {
		return nil
	}
	defer reader.Close()
	data, err := io.ReadAll(reader)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

// flakyBackend fails every call while down, and can count commits.
type flakyBackend struct {
	*blobmem.Backend
	mu      sync.Mutex
	down    bool
	commits int
}

func (b *flakyBackend) setDown(down bool) {
	b.mu.Lock()
	b.down = down
	b.mu.Unlock()
}

func (b *flakyBackend) isDown() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.down
}

var errDown = errors.New("archive tier unavailable")

func (b *flakyBackend) Stat(ctx context.Context, id blob.ID) (blob.Info, error) {
	if b.isDown() {
		return blob.Info{}, errDown
	}
	return b.Backend.Stat(ctx, id)
}

func (b *flakyBackend) NewWriter(ctx context.Context, id blob.ID) (blob.Writer, error) {
	if b.isDown() {
		return nil, errDown
	}
	inner, err := b.Backend.NewWriter(ctx, id)
	if err != nil {
		return nil, err
	}
	return &countingWriter{Writer: inner, backend: b}, nil
}

type countingWriter struct {
	blob.Writer
	backend *flakyBackend
}

func (w *countingWriter) Commit(ctx context.Context) error {
	err := w.Writer.Commit(ctx)
	if err == nil {
		w.backend.mu.Lock()
		w.backend.commits++
		w.backend.mu.Unlock()
	}
	return err
}

func TestDrainCopiesAndDequeues(t *testing.T) {
	f := newFixture(t)
	var ids []core.ContentID
	for n := range 10 {
		ids = append(ids, f.put(t, []byte(fmt.Sprintf("payload %d", n))))
	}
	report, err := f.archiver.DrainOnce(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if report.Results[ResultCopied] != 10 || report.Pending != 0 {
		t.Fatalf("report = %+v", report)
	}
	if n := f.store.ArchiveQueueLen(); n != 0 {
		t.Fatalf("%d entries left", n)
	}
	for n, id := range ids {
		if got := archived(t, f.archive, id); !bytes.Equal(got, []byte(fmt.Sprintf("payload %d", n))) {
			t.Fatalf("archive has %q for payload %d", got, n)
		}
	}
}

func TestDrainSettlesAlreadyArchivedPayloads(t *testing.T) {
	f := newFixture(t)
	data := []byte("deduplicated")
	id := f.put(t, data)
	f.store_(t, f.archive.Backend, id, data)

	report, err := f.archiver.DrainOnce(context.Background())
	if err != nil || report.Results[ResultPresent] != 1 {
		t.Fatalf("report = %+v, err = %v", report, err)
	}
	if f.store.ArchiveQueueLen() != 0 || f.archive.commits != 0 {
		t.Fatalf("queue %d, archive commits %d; want 0 and 0", f.store.ArchiveQueueLen(), f.archive.commits)
	}
}

func TestDrainNeverArchivesBytesThatDoNotMatch(t *testing.T) {
	f := newFixture(t)
	good := []byte("the real payload")
	id := core.ContentID{Hash: sha256.Sum256(good), Length: uint64(len(good))}
	// The primary tier holds damaged bytes of the right length.
	f.store_(t, f.primary, id, bytes.ToUpper(good))
	if err := (Queue{Store: f.store}).Enqueue(context.Background(), id, false); err != nil {
		t.Fatal(err)
	}

	report, err := f.archiver.DrainOnce(context.Background())
	if !errors.Is(err, ErrVerifyFailed) || report.Results[ResultVerifyFailed] != 1 || report.Pending != 1 {
		t.Fatalf("report = %+v, err = %v; want one verify failure", report, err)
	}
	if got := archived(t, f.archive, id); got != nil || f.archive.commits != 0 {
		t.Fatalf("damaged bytes were archived: %q", got)
	}
	if f.store.ArchiveQueueLen() != 1 {
		t.Fatal("the entry of a payload that failed verification was dequeued")
	}
}

func TestDrainKeepsEntriesOfMissingPayloads(t *testing.T) {
	f := newFixture(t)
	id := core.ContentID{Hash: [32]byte{3}, Length: 4}
	if err := (Queue{Store: f.store}).Enqueue(context.Background(), id, false); err != nil {
		t.Fatal(err)
	}
	report, err := f.archiver.DrainOnce(context.Background())
	if !errors.Is(err, ErrMissing) || report.Results[ResultMissing] != 1 || f.store.ArchiveQueueLen() != 1 {
		t.Fatalf("report = %+v, err = %v, queue = %d", report, err, f.store.ArchiveQueueLen())
	}
}

func TestDrainSurvivesAnArchiveOutage(t *testing.T) {
	f := newFixture(t)
	id := f.put(t, []byte("queued during the outage"))
	f.archive.setDown(true)

	report, err := f.archiver.DrainOnce(context.Background())
	if !errors.Is(err, errDown) || report.Results[ResultError] != 1 || f.store.ArchiveQueueLen() != 1 {
		t.Fatalf("report = %+v, err = %v, queue = %d", report, err, f.store.ArchiveQueueLen())
	}
	f.clock.advance(time.Hour)
	f.archive.setDown(false)
	report, err = f.archiver.DrainOnce(context.Background())
	if err != nil || report.Results[ResultCopied] != 1 || f.store.ArchiveQueueLen() != 0 {
		t.Fatalf("after recovery: report = %+v, err = %v", report, err)
	}
	if archived(t, f.archive, id) == nil {
		t.Fatal("payload not archived after recovery")
	}
}

func TestCopyInterruptedMidStreamCommitsNothing(t *testing.T) {
	f := newFixture(t)
	data := bytes.Repeat([]byte("x"), 4096)
	id := f.put(t, data)
	f.primary.SetReadFault(blob.ID{Hash: id.Hash, Length: id.Length}, 1000)

	if _, err := f.archiver.DrainOnce(context.Background()); err == nil {
		t.Fatal("a drain whose read failed mid-stream reported success")
	}
	if got := archived(t, f.archive, id); got != nil || f.archive.commits != 0 {
		t.Fatalf("a partial copy was committed: %d bytes", len(got))
	}
	f.primary.SetReadFault(blob.ID{Hash: id.Hash, Length: id.Length}, -1)
	if _, err := f.archiver.DrainOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := archived(t, f.archive, id); !bytes.Equal(got, data) {
		t.Fatalf("archive has %d bytes after the retry, want %d", len(got), len(data))
	}
}

func TestOnlyTheLeaseHolderDrains(t *testing.T) {
	f := newFixture(t)
	other := f.newArchiver(t, "replica-b")
	f.put(t, []byte("one"))
	if _, err := f.archiver.DrainOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	f.put(t, []byte("two"))
	if _, err := other.DrainOnce(context.Background()); !errors.Is(err, ErrNotHolder) {
		t.Fatalf("second replica drained under a live lease: err = %v", err)
	}
	if f.store.ArchiveQueueLen() != 1 {
		t.Fatal("the non-holder touched the queue")
	}
	// Once the holder stops renewing, the lease moves.
	f.clock.advance(2 * time.Minute)
	report, err := other.DrainOnce(context.Background())
	if err != nil || report.Results[ResultCopied] != 1 {
		t.Fatalf("takeover drain: report = %+v, err = %v", report, err)
	}
	if _, err := f.archiver.DrainOnce(context.Background()); !errors.Is(err, ErrNotHolder) {
		t.Fatalf("the old holder drained after losing the lease: err = %v", err)
	}
}

func TestOldestPendingMetricTracksQueueAge(t *testing.T) {
	f := newFixture(t)
	f.put(t, []byte("old"))
	f.archive.setDown(true)
	f.clock.advance(90 * time.Second)
	_, _ = f.archiver.DrainOnce(context.Background())
	if got := gaugeValue(t, f.archiver.metrics.oldestPending); got != 90 {
		t.Fatalf("oldest pending = %v s, want 90", got)
	}
	if got := gaugeValue(t, f.archiver.metrics.pending); got != 1 {
		t.Fatalf("pending = %v, want 1", got)
	}
}

func TestSyncCopiesEveryPayloadOrFails(t *testing.T) {
	f := newFixture(t)
	a := f.put(t, []byte("history a"))
	b := f.put(t, []byte("history b"))
	sync := Sync(Copier{Source: f.primary, Dest: f.archive}, f.store, f.archiver.Metrics(), 2)
	if err := sync(context.Background(), []core.ContentID{a, b}); err != nil {
		t.Fatal(err)
	}
	if archived(t, f.archive, a) == nil || archived(t, f.archive, b) == nil {
		t.Fatal("sync returned before both payloads were archived")
	}
	// The outbox entries settle as present on the next drain.
	report, err := f.archiver.DrainOnce(context.Background())
	if err != nil || report.Results[ResultPresent] != 2 || f.store.ArchiveQueueLen() != 0 {
		t.Fatalf("drain after sync: report = %+v, err = %v", report, err)
	}

	c := f.put(t, []byte("history c"))
	f.archive.setDown(true)
	if err := sync(context.Background(), []core.ContentID{c}); !errors.Is(err, errDown) {
		t.Fatalf("sync during an outage: err = %v", err)
	}
}

func gaugeValue(t *testing.T, gauge prometheus.Gauge) float64 {
	t.Helper()
	var metric dto.Metric
	if err := gauge.Write(&metric); err != nil {
		t.Fatal(err)
	}
	return metric.GetGauge().GetValue()
}

func TestDrainMarksBeforeDequeuing(t *testing.T) {
	f := newFixture(t)
	id := f.put(t, []byte("marked"))
	if _, err := f.archiver.DrainOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if archived, err := f.store.IsArchived(context.Background(), id); err != nil || !archived {
		t.Fatalf("IsArchived after the drain = %t, %v", archived, err)
	}
}

func TestDedupeOfAnArchivedPayloadIsNotQueuedAgain(t *testing.T) {
	f := newFixture(t)
	id := f.put(t, []byte("refreshed lease"))
	if _, err := f.archiver.DrainOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	queue := Queue{Store: f.store}
	if err := queue.Enqueue(context.Background(), id, true); err != nil {
		t.Fatal(err)
	}
	if n := f.store.ArchiveQueueLen(); n != 0 {
		t.Fatalf("a dedupe put of an archived payload queued %d entries", n)
	}
	// A dedupe put of a payload not yet archived (its first put may have
	// failed before enqueuing) is queued.
	other := core.ContentID{Hash: sha256.Sum256([]byte("not archived")), Length: 12}
	if err := queue.Enqueue(context.Background(), other, true); err != nil {
		t.Fatal(err)
	}
	if n := f.store.ArchiveQueueLen(); n != 1 {
		t.Fatalf("queue = %d, want 1", n)
	}
}

// slowListStore spends perEntry of the clock on every listed entry, like
// the S3 store's one GET per entry, and calls during after each one.
type slowListStore struct {
	*ctlmem.Store
	clock    *clock
	perEntry time.Duration
	during   func()
}

func (s *slowListStore) ListArchiveQueue(ctx context.Context, fn func(core.ContentID, core.ArchiveEntry) error) error {
	return s.Store.ListArchiveQueue(ctx, func(id core.ContentID, entry core.ArchiveEntry) error {
		s.clock.advance(s.perEntry)
		if err := fn(id, entry); err != nil {
			return err
		}
		s.during()
		return nil
	})
}

// TestLeaseIsRenewedWhileListing: listing a large outbox can outlast the
// lease. The holder must keep it, or replicas would keep taking it from
// each other mid-listing and never copy anything.
func TestLeaseIsRenewedWhileListing(t *testing.T) {
	f := newFixture(t)
	const entries = 10
	for n := range entries {
		f.put(t, []byte(fmt.Sprintf("backlog %d", n)))
	}
	other := f.newArchiver(t, "replica-b")
	takeovers := 0
	// 10 entries at 15 s each is 2.5 leases.
	f.archiver.cfg.Store = &slowListStore{Store: f.store, clock: f.clock, perEntry: 15 * time.Second, during: func() {
		if err := other.holdLease(context.Background()); !errors.Is(err, ErrNotHolder) {
			takeovers++
		}
	}}

	report, err := f.archiver.DrainOnce(context.Background())
	if err != nil || report.Results[ResultCopied] != entries {
		t.Fatalf("report = %+v, err = %v; want %d copied", report, err, entries)
	}
	if takeovers != 0 {
		t.Fatalf("another replica took the lease %d times during the listing", takeovers)
	}
}

// TestListingStopsWhenTheLeaseIsLost: a holder that lost the lease anyway
// stops at the next entry and copies nothing.
func TestListingStopsWhenTheLeaseIsLost(t *testing.T) {
	f := newFixture(t)
	for n := range 5 {
		f.put(t, []byte(fmt.Sprintf("backlog %d", n)))
	}
	other := f.newArchiver(t, "replica-b")
	listed := 0
	f.archiver.cfg.Store = &slowListStore{Store: f.store, clock: f.clock, perEntry: time.Second, during: func() {
		listed++
		f.clock.advance(2 * time.Minute)
		if err := other.holdLease(context.Background()); err != nil {
			t.Errorf("takeover of an expired lease: %v", err)
		}
	}}

	if _, err := f.archiver.DrainOnce(context.Background()); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("err = %v, want ErrLeaseLost", err)
	}
	if listed != 1 || f.archive.commits != 0 {
		t.Fatalf("listed %d entries and copied %d after losing the lease", listed, f.archive.commits)
	}
}
