package objects

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/sentioxyz/da-store/da/core"
	"github.com/sentioxyz/da-store/da/ctl/mem"
)

const (
	testLease = uint64(60_000)
	testGrace = 10 * time.Second
)

var testID = core.ContentID{}

type clock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *clock) now() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.t }
func (c *clock) advance(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

func newTest(t *testing.T) (*Recorder, *mem.Store, *clock) {
	t.Helper()
	store := mem.New()
	r, err := NewRecorder(store, testLease, testGrace, prometheus.NewRegistry())
	if err != nil {
		t.Fatal(err)
	}
	c := &clock{t: time.UnixMilli(1_000_000)}
	r.now = c.now
	return r, store, c
}

func u(v uint64) *uint64 { return &v }

func load(t *testing.T, s *mem.Store) (core.ObjectRecord, string) {
	t.Helper()
	rec, ver, ok, err := s.LoadObject(context.Background(), testID)
	if err != nil || !ok {
		t.Fatalf("load: ok=%v err=%v", ok, err)
	}
	return rec, ver
}

func TestRecordFirstPutCharges(t *testing.T) {
	r, s, c := newTest(t)
	got, err := r.Record(context.Background(), testID, u(7))
	if err != nil {
		t.Fatal(err)
	}
	now := c.now().UnixMilli()
	if want := (Charge{true, 7, now}); got != want {
		t.Fatalf("charge = %+v, want %+v", got, want)
	}
	rec, _ := load(t, s)
	if rec.Owner == nil || *rec.Owner != 7 || rec.LastPutMS != now || rec.OwnerSinceMS != now {
		t.Fatalf("record = %+v", rec)
	}
}

func TestRecordDedupeWithinHalfLeaseSkipsWrite(t *testing.T) {
	r, s, c := newTest(t)
	mustRecord(t, r, u(7))
	_, v1 := load(t, s)
	c.advance(time.Duration(testLease/2-1) * time.Millisecond)
	got, err := r.Record(context.Background(), testID, u(7))
	if err != nil || got.Charged {
		t.Fatalf("got %+v err %v", got, err)
	}
	if _, v2 := load(t, s); v1 != v2 {
		t.Fatal("version changed")
	}
}

func TestRecordDedupeAfterHalfLeaseRefreshes(t *testing.T) {
	r, s, c := newTest(t)
	mustRecord(t, r, u(7))
	c.advance(time.Duration(testLease/2) * time.Millisecond)
	got, err := r.Record(context.Background(), testID, u(7))
	if err != nil || got.Charged {
		t.Fatalf("got %+v err %v", got, err)
	}
	rec, _ := load(t, s)
	if rec.LastPutMS != c.now().UnixMilli() || *rec.Owner != 7 {
		t.Fatalf("record = %+v", rec)
	}
}

func TestRecordTransferAfterLeaseExpiry(t *testing.T) {
	r, s, c := newTest(t)
	mustRecord(t, r, u(7))
	c.advance(time.Duration(testLease)*time.Millisecond + testGrace)
	got, err := r.Record(context.Background(), testID, u(9))
	now := c.now().UnixMilli()
	if err != nil || got != (Charge{true, 9, now}) {
		t.Fatalf("got %+v err %v", got, err)
	}
	rec, _ := load(t, s)
	if *rec.Owner != 9 || rec.OwnerSinceMS != now || rec.LastPutMS != now {
		t.Fatalf("record = %+v", rec)
	}
}

func TestRecordSameOwnerAfterExpiryRefreshesOnly(t *testing.T) {
	r, s, c := newTest(t)
	mustRecord(t, r, u(7))
	first, _ := load(t, s)
	c.advance(time.Duration(testLease)*time.Millisecond + testGrace)
	got, err := r.Record(context.Background(), testID, u(7))
	if err != nil || got.Charged {
		t.Fatalf("got %+v err %v", got, err)
	}
	rec, _ := load(t, s)
	if rec.OwnerSinceMS != first.OwnerSinceMS || rec.LastPutMS != c.now().UnixMilli() {
		t.Fatalf("record = %+v", rec)
	}
}

func TestRecordAnonymousDoesNotRefreshOwned(t *testing.T) {
	r, s, c := newTest(t)
	mustRecord(t, r, u(7))
	_, v1 := load(t, s)
	c.advance(time.Duration(testLease) * time.Millisecond)
	got, err := r.Record(context.Background(), testID, nil)
	if err != nil || got.Charged {
		t.Fatalf("got %+v err %v", got, err)
	}
	if _, v2 := load(t, s); v1 != v2 {
		t.Fatal("version changed")
	}
}

func TestRecordAnonymousRefreshesUnowned(t *testing.T) {
	r, s, c := newTest(t)
	mustRecord(t, r, nil)
	c.advance(time.Duration(testLease/2) * time.Millisecond)
	got, err := r.Record(context.Background(), testID, nil)
	if err != nil || got.Charged {
		t.Fatalf("got %+v err %v", got, err)
	}
	rec, _ := load(t, s)
	if rec.Owner != nil || rec.LastPutMS != c.now().UnixMilli() {
		t.Fatalf("record = %+v", rec)
	}
}

func TestRecordAnonymousNeverOwns(t *testing.T) {
	r, s, _ := newTest(t)
	got, err := r.Record(context.Background(), testID, nil)
	if err != nil || got.Charged {
		t.Fatalf("got %+v err %v", got, err)
	}
	if rec, _ := load(t, s); rec.Owner != nil {
		t.Fatalf("owner = %v", *rec.Owner)
	}
}

// barrierStore makes the first two LoadObject calls report the state they saw
// only once both have loaded, so two Records race on the same missing record.
type barrierStore struct {
	*mem.Store
	loads atomic.Int32
	wg    sync.WaitGroup
}

func (b *barrierStore) LoadObject(ctx context.Context, id core.ContentID) (core.ObjectRecord, string, bool, error) {
	rec, ver, ok, err := b.Store.LoadObject(ctx, id)
	if b.loads.Add(1) <= 2 {
		b.wg.Done()
		b.wg.Wait()
	}
	return rec, ver, ok, err
}

func TestRecordCreateRaceChargesOnce(t *testing.T) {
	_, _, c := newTest(t)
	store := &barrierStore{Store: mem.New()}
	store.wg.Add(2)
	r, err := NewRecorder(store, testLease, testGrace, prometheus.NewRegistry())
	if err != nil {
		t.Fatal(err)
	}
	r.now = c.now
	var wg sync.WaitGroup
	charges := make([]Charge, 2)
	for i, w := range []uint64{7, 9} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ch, err := r.Record(context.Background(), testID, u(w))
			if err != nil {
				t.Error(err)
			}
			charges[i] = ch
		}()
	}
	wg.Wait()
	if n := testutil.ToFloat64(r.writes.WithLabelValues("create", "conflict")); n < 1 {
		t.Fatalf("create conflicts = %v, want >= 1", n)
	}
	n := 0
	rec, _ := load(t, store.Store)
	for _, ch := range charges {
		if ch.Charged {
			n++
			if ch.Owner != *rec.Owner {
				t.Fatalf("charged %d, stored owner %d", ch.Owner, *rec.Owner)
			}
		}
	}
	if n != 1 {
		t.Fatalf("charged %d times", n)
	}
}

// scriptStore injects CAS conflicts and errors. On a conflict injected into
// Replace it first applies rival, simulating a concurrent writer.
type scriptStore struct {
	*mem.Store
	createConflicts, replaceConflicts int
	createErr, replaceErr             error
	rival, createRival                func(ctx context.Context, s *mem.Store)
	creates, replaces                 int
}

func (s *scriptStore) CreateObject(ctx context.Context, id core.ContentID, rec core.ObjectRecord) (string, error) {
	s.creates++
	if s.createErr != nil {
		return "", s.createErr
	}
	if s.createConflicts > 0 {
		s.createConflicts--
		if s.createRival != nil {
			s.createRival(ctx, s.Store)
		}
		return "", core.ErrCASConflict
	}
	return s.Store.CreateObject(ctx, id, rec)
}

func (s *scriptStore) ReplaceObject(ctx context.Context, id core.ContentID, rec core.ObjectRecord, ver string) (string, error) {
	s.replaces++
	if s.replaceErr != nil {
		return "", s.replaceErr
	}
	if s.replaceConflicts > 0 {
		s.replaceConflicts--
		if s.rival != nil {
			s.rival(ctx, s.Store)
		}
		return "", core.ErrCASConflict
	}
	return s.Store.ReplaceObject(ctx, id, rec, ver)
}

func newScripted(t *testing.T) (*Recorder, *scriptStore, *clock) {
	t.Helper()
	st := &scriptStore{Store: mem.New()}
	r, err := NewRecorder(st, testLease, testGrace, prometheus.NewRegistry())
	if err != nil {
		t.Fatal(err)
	}
	c := &clock{t: time.UnixMilli(1_000_000)}
	r.now = c.now
	return r, st, c
}

func mustRecord(t *testing.T, r *Recorder, w *uint64) {
	t.Helper()
	if _, err := r.Record(context.Background(), testID, w); err != nil {
		t.Fatal(err)
	}
}

func TestRecordReplaceConflictRedecides(t *testing.T) {
	r, st, c := newScripted(t)
	mustRecord(t, r, u(7))
	c.advance(time.Duration(testLease/2) * time.Millisecond)
	st.replaceConflicts = 1
	// The rival refreshes the record, so after reload the put is within half a
	// lease and must be skipped instead of rewritten.
	st.rival = func(ctx context.Context, s *mem.Store) {
		rec, ver, _, _ := s.LoadObject(ctx, testID)
		rec.LastPutMS = c.now().UnixMilli()
		if _, err := s.ReplaceObject(ctx, testID, rec, ver); err != nil {
			t.Error(err)
		}
	}
	got, err := r.Record(context.Background(), testID, u(7))
	if err != nil || got.Charged {
		t.Fatalf("got %+v err %v", got, err)
	}
	if st.replaces != 1 {
		t.Fatalf("replaces = %d, want 1 (re-decided to skip)", st.replaces)
	}
	if n := testutil.ToFloat64(r.writes.WithLabelValues("refresh", "conflict")); n != 1 {
		t.Fatalf("refresh conflicts = %v", n)
	}
	if n := testutil.ToFloat64(r.writes.WithLabelValues("skip", "ok")); n != 1 {
		t.Fatalf("skips = %v", n)
	}
}

func TestRecordReplaceConflictExhaustion(t *testing.T) {
	r, st, c := newScripted(t)
	mustRecord(t, r, u(7))
	c.advance(time.Duration(testLease/2) * time.Millisecond)
	st.replaceConflicts = 1 << 30
	_, err := r.Record(context.Background(), testID, u(7))
	if !errors.Is(err, core.ErrUnavailable) {
		t.Fatalf("err = %v", err)
	}
	if st.replaces != maxAttempts {
		t.Fatalf("replaces = %d, want %d", st.replaces, maxAttempts)
	}
}

func TestRecordCreateConflictNeverCharges(t *testing.T) {
	r, st, c := newScripted(t)
	st.createConflicts = 1
	// The rival's Create wins the race; our retry must refresh/skip, not charge.
	st.createRival = func(ctx context.Context, s *mem.Store) {
		now := c.now().UnixMilli()
		if _, err := s.CreateObject(ctx, testID, core.ObjectRecord{Owner: u(9), OwnerSinceMS: now, LastPutMS: now}); err != nil {
			t.Error(err)
		}
	}
	got, err := r.Record(context.Background(), testID, u(7))
	if err != nil || got.Charged {
		t.Fatalf("got %+v err %v", got, err)
	}
	if rec, _ := load(t, st.Store); *rec.Owner != 9 {
		t.Fatalf("owner = %d, want 9", *rec.Owner)
	}
	if n := testutil.ToFloat64(r.writes.WithLabelValues("create", "conflict")); n != 1 {
		t.Fatalf("create conflicts = %v", n)
	}
}

func TestRecordTransferConflictChargesOnce(t *testing.T) {
	r, st, c := newScripted(t)
	mustRecord(t, r, u(7))
	c.advance(time.Duration(testLease)*time.Millisecond + testGrace)
	st.replaceConflicts = 1
	// The rival transfers the object to writer 11 first; after reload the
	// lease is fresh, so writer 9 must not take it over or be charged.
	st.rival = func(ctx context.Context, s *mem.Store) {
		rec, ver, _, _ := s.LoadObject(ctx, testID)
		now := c.now().UnixMilli()
		rec.Owner, rec.OwnerSinceMS, rec.LastPutMS = u(11), now, now
		if _, err := s.ReplaceObject(ctx, testID, rec, ver); err != nil {
			t.Error(err)
		}
	}
	got, err := r.Record(context.Background(), testID, u(9))
	if err != nil || got.Charged {
		t.Fatalf("got %+v err %v", got, err)
	}
	if rec, _ := load(t, st.Store); *rec.Owner != 11 {
		t.Fatalf("owner = %d, want 11", *rec.Owner)
	}
	if n := testutil.ToFloat64(r.writes.WithLabelValues("transfer", "conflict")); n != 1 {
		t.Fatalf("transfer conflicts = %v", n)
	}
}

func TestRecordTransferConflictThenRetryChargesOnce(t *testing.T) {
	r, st, c := newScripted(t)
	mustRecord(t, r, u(7))
	c.advance(time.Duration(testLease)*time.Millisecond + testGrace)
	st.replaceConflicts = 1 // no rival: the retry re-decides a transfer and wins
	got, err := r.Record(context.Background(), testID, u(9))
	now := c.now().UnixMilli()
	if err != nil || got != (Charge{true, 9, now}) {
		t.Fatalf("got %+v err %v", got, err)
	}
	if st.replaces != 2 {
		t.Fatalf("replaces = %d", st.replaces)
	}
}

func TestRecordCreateErrorIsUnavailable(t *testing.T) {
	r, st, _ := newScripted(t)
	cause := errors.New("boom")
	st.createErr = cause
	_, err := r.Record(context.Background(), testID, u(7))
	if !errors.Is(err, core.ErrUnavailable) || !errors.Is(err, cause) {
		t.Fatalf("err = %v", err)
	}
	if n := testutil.ToFloat64(r.writes.WithLabelValues("create", "error")); n != 1 {
		t.Fatalf("create errors = %v", n)
	}
}

func TestRecordReplaceErrorIsUnavailable(t *testing.T) {
	r, st, c := newScripted(t)
	mustRecord(t, r, u(7))
	c.advance(time.Duration(testLease) * time.Millisecond)
	st.replaceErr = errors.New("boom")
	if _, err := r.Record(context.Background(), testID, u(7)); !errors.Is(err, core.ErrUnavailable) {
		t.Fatalf("err = %v", err)
	}
}

type failStore struct{ core.ObjectStore }

func (failStore) LoadObject(context.Context, core.ContentID) (core.ObjectRecord, string, bool, error) {
	return core.ObjectRecord{}, "", false, errors.New("boom")
}

func TestRecordStoreErrorIsUnavailable(t *testing.T) {
	r, err := NewRecorder(failStore{}, testLease, testGrace, prometheus.NewRegistry())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Record(context.Background(), testID, u(7)); !errors.Is(err, core.ErrUnavailable) {
		t.Fatalf("err = %v", err)
	}
}

func TestRecordOtherWriterWithinLeaseDoesNotRefresh(t *testing.T) {
	r, s, c := newTest(t)
	mustRecord(t, r, u(7))
	first, v1 := load(t, s)
	// Past half a lease, so the owner itself would refresh; a non-owner must not.
	c.advance(time.Duration(testLease-1) * time.Millisecond)
	got, err := r.Record(context.Background(), testID, u(9))
	if err != nil || got.Charged {
		t.Fatalf("got %+v err %v", got, err)
	}
	rec, v2 := load(t, s)
	if v1 != v2 || *rec.Owner != 7 || rec.LastPutMS != first.LastPutMS || rec.OwnerSinceMS != first.OwnerSinceMS {
		t.Fatalf("record changed: %+v -> %+v", first, rec)
	}
	if n := testutil.ToFloat64(r.writes.WithLabelValues("skip", "ok")); n != 1 {
		t.Fatalf("skips = %v", n)
	}
	if n := testutil.ToFloat64(r.writes.WithLabelValues("refresh", "ok")); n != 0 {
		t.Fatalf("refreshes = %v", n)
	}
}

func TestRecordWriterTakesUnownedImmediately(t *testing.T) {
	r, s, c := newTest(t)
	mustRecord(t, r, nil)
	c.advance(time.Second) // well within the lease
	got, err := r.Record(context.Background(), testID, u(9))
	now := c.now().UnixMilli()
	if err != nil || got != (Charge{true, 9, now}) {
		t.Fatalf("got %+v err %v", got, err)
	}
	rec, _ := load(t, s)
	if rec.Owner == nil || *rec.Owner != 9 || rec.OwnerSinceMS != now || rec.LastPutMS != now {
		t.Fatalf("record = %+v", rec)
	}
	if n := testutil.ToFloat64(r.writes.WithLabelValues("transfer", "ok")); n != 1 {
		t.Fatalf("transfers = %v", n)
	}
	// A second put by the new owner is a plain dedupe: no second charge.
	got, err = r.Record(context.Background(), testID, u(9))
	if err != nil || got.Charged {
		t.Fatalf("second got %+v err %v", got, err)
	}
}
