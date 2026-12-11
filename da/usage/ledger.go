// Package usage keeps the per-writer stored-bytes ledger behind the
// stored-bytes write quota.
//
// A payload is charged once, to the authenticated writer whose upload
// committed it; dedupe hits cost nothing. Each replica counts its own commits
// in memory at once and folds them into the writer's record in the control
// store (core.UsageStore, CAS) every flush. Between flushes a replica sees
// the other replicas' commits only as of its last flush, so the cap can be
// overshot by about one flush interval of the writer's byte rate; a replica
// that dies loses its unflushed delta, so the ledger can under-count by the
// same amount.
//
// With GC on, a sweep periodically overwrites each total with the bytes of
// the writer's live objects. Every commit carries
// its object's owner_since_ms stamp so a flush can merge with a sweep
// exactly: a commit stamped before the record's CutoffMS was already counted
// by the last sweep and is skipped, and one stamped at or after a
// PendingCutoffMS is also added to the record's delta, which the running
// sweep adds on top of its live total. Unstamped commits (object records
// off) always count, so without GC the totals only grow.
package usage

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"strconv"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/sentioxyz/da-store/da/core"
)

const casRetries = 8

// commit is one or more charged payloads sharing an owner_since_ms stamp
// (0: unstamped, object records off).
type commit struct {
	length, objects uint64
	stamp           int64
}

type entry struct {
	// loaded reports that committed holds the durable total as of a load
	// or flush.
	loaded    bool
	committed uint64
	// inflight is the delta a running flush is writing; pending is what
	// arrived since. The byte sums are kept alongside for total.
	inflight, pending           []commit
	inflightBytes, pendingBytes uint64
}

func (e *entry) total() uint64 {
	return addSat(addSat(e.committed, e.inflightBytes), e.pendingBytes)
}

// appendCommits appends to into, merging adjacent commits with one stamp so
// a burst of unstamped commits (or a long control-store outage) stays small.
func appendCommits(into []commit, from ...commit) []commit {
	for _, c := range from {
		if n := len(into); n > 0 && into[n-1].stamp == c.stamp {
			into[n-1].length = addSat(into[n-1].length, c.length)
			into[n-1].objects = addSat(into[n-1].objects, c.objects)
			continue
		}
		into = append(into, c)
	}
	return into
}

// Ledger is one replica's view of every writer's stored bytes.
type Ledger struct {
	store   core.UsageStore
	now     func() time.Time
	backoff func(context.Context, int) error

	mu      sync.Mutex
	entries map[uint64]*entry
	// flushMu serialises flushes, so inflight belongs to one flush.
	flushMu sync.Mutex

	stored *prometheus.GaugeVec
	errors *prometheus.CounterVec
}

// New builds a ledger over store and registers its metrics with registerer
// (nil keeps them unregistered).
func New(store core.UsageStore, registerer prometheus.Registerer) (*Ledger, error) {
	if store == nil {
		return nil, errors.New("usage: nil store")
	}
	ledger := &Ledger{
		store:   store,
		now:     time.Now,
		backoff: jitteredBackoff,
		entries: make(map[uint64]*entry),
		stored: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "da_store_stored_bytes",
			Help: "Payload bytes charged to each writer: live objects as of the last GC sweep plus commits since (lifetime when GC is off), as this replica last saw the ledger plus its own unflushed commits.",
		}, []string{"indexer"}),
		errors: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "da_store_stored_bytes_ledger_errors_total",
			Help: "Stored-bytes ledger operations that failed, by op (load: a put was admitted without the check; flush: the delta is kept for the next flush).",
		}, []string{"op"}),
	}
	if registerer != nil {
		for _, collector := range []prometheus.Collector{ledger.stored, ledger.errors} {
			if err := registerer.Register(collector); err != nil {
				return nil, fmt.Errorf("usage: register metrics: %w", err)
			}
		}
	}
	return ledger, nil
}

func (l *Ledger) entryLocked(indexerID uint64) *entry {
	e := l.entries[indexerID]
	if e == nil {
		e = &entry{}
		l.entries[indexerID] = e
	}
	return e
}

func (l *Ledger) publishLocked(indexerID uint64, e *entry) {
	if e.loaded {
		l.stored.WithLabelValues(strconv.FormatUint(indexerID, 10)).Set(float64(e.total()))
	}
}

// Add charges a payload of length bytes to the writer. ownerSinceMS is the
// owner_since_ms stamped on the object record that made the charge, or 0
// when object records are off; the flush compares it with the GC cutoffs.
// It never blocks on the store.
func (l *Ledger) Add(indexerID, length uint64, ownerSinceMS int64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	e := l.entryLocked(indexerID)
	e.pending = appendCommits(e.pending, commit{length: length, objects: 1, stamp: ownerSinceMS})
	e.pendingBytes = addSat(e.pendingBytes, length)
	l.publishLocked(indexerID, e)
}

// Stored is the writer's stored bytes as this replica sees them. The first
// call for a writer loads its record; a failed load is returned and the
// next call retries.
func (l *Ledger) Stored(ctx context.Context, indexerID uint64) (uint64, error) {
	l.mu.Lock()
	if e := l.entries[indexerID]; e != nil && e.loaded {
		total := e.total()
		l.mu.Unlock()
		return total, nil
	}
	l.mu.Unlock()

	record, _, _, err := l.store.LoadUsage(ctx, indexerID)
	if err != nil {
		l.errors.WithLabelValues("load").Inc()
		return 0, fmt.Errorf("usage: load writer %d: %w", indexerID, err)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	e := l.entryLocked(indexerID)
	if !e.loaded {
		// A flush that finished meanwhile already set a newer total.
		e.committed, e.loaded = record.StoredBytes, true
		l.publishLocked(indexerID, e)
	}
	return e.total(), nil
}

// Flush folds every writer's pending delta into its record and refreshes
// the totals of writers with nothing pending, so this replica sees the
// others' commits. A failed write keeps its delta for the next flush.
func (l *Ledger) Flush(ctx context.Context) error {
	l.flushMu.Lock()
	defer l.flushMu.Unlock()

	l.mu.Lock()
	ids := make([]uint64, 0, len(l.entries))
	for id, e := range l.entries {
		e.inflight, e.inflightBytes = e.pending, e.pendingBytes
		e.pending, e.pendingBytes = nil, 0
		ids = append(ids, id)
	}
	l.mu.Unlock()

	var errs []error
	for _, id := range ids {
		l.mu.Lock()
		e := l.entries[id]
		commits := e.inflight
		l.mu.Unlock()

		var total uint64
		var err error
		if len(commits) > 0 {
			total, err = l.addDurable(ctx, id, commits)
		} else {
			var record core.UsageRecord
			record, _, _, err = l.store.LoadUsage(ctx, id)
			total = record.StoredBytes
		}

		l.mu.Lock()
		if err != nil {
			// Keep the stamps: the next flush re-checks them against the
			// record's cutoffs as they are then.
			e.pending = appendCommits(e.inflight, e.pending...)
			e.pendingBytes = addSat(e.pendingBytes, e.inflightBytes)
		} else {
			// The durable total covers the commits this flush skipped as
			// already counted by a sweep.
			e.committed, e.loaded = total, true
		}
		e.inflight, e.inflightBytes = nil, 0
		l.publishLocked(id, e)
		l.mu.Unlock()
		if err != nil {
			l.errors.WithLabelValues("flush").Inc()
			errs = append(errs, fmt.Errorf("usage: flush writer %d: %w", id, err))
		}
	}
	return errors.Join(errs...)
}

// addDurable folds commits into the writer's record under CAS and returns
// the new total. Every attempt re-applies the commits against the record it
// just loaded, so a sweep that moved the cutoffs meanwhile is honoured.
func (l *Ledger) addDurable(ctx context.Context, indexerID uint64, commits []commit) (uint64, error) {
	for attempt := 0; attempt <= casRetries; attempt++ {
		record, version, exists, err := l.store.LoadUsage(ctx, indexerID)
		if err != nil {
			return 0, err
		}
		record.IndexerID = indexerID
		applyCommits(&record, commits)
		record.UpdatedMS = l.now().UnixMilli()
		if exists {
			_, err = l.store.ReplaceUsage(ctx, record, version)
		} else {
			_, err = l.store.CreateUsage(ctx, record)
		}
		if err == nil {
			return record.StoredBytes, nil
		}
		if !errors.Is(err, core.ErrCASConflict) {
			return 0, err
		}
		if attempt < casRetries {
			if err := l.backoff(ctx, attempt); err != nil {
				return 0, err
			}
		}
	}
	return 0, errors.New("CAS retry limit exceeded")
}

// applyCommits adds commits to record. A stamped commit before CutoffMS is
// skipped: the last sweep already counted it. One at or after
// PendingCutoffMS also goes into the delta the running sweep merges.
// Unstamped commits always count and never go into the delta.
func applyCommits(record *core.UsageRecord, commits []commit) {
	for _, c := range commits {
		if c.stamp != 0 && c.stamp < record.CutoffMS {
			continue
		}
		record.StoredBytes = addSat(record.StoredBytes, c.length)
		record.Objects = addSat(record.Objects, c.objects)
		if c.stamp != 0 && record.PendingCutoffMS != 0 && c.stamp >= record.PendingCutoffMS {
			record.DeltaAfterCutoffBytes = addSat(record.DeltaAfterCutoffBytes, c.length)
			record.DeltaAfterCutoffObjects = addSat(record.DeltaAfterCutoffObjects, c.objects)
		}
	}
}

// Run flushes every interval until ctx ends. The caller flushes once more
// on shutdown.
func (l *Ledger) Run(ctx context.Context, interval time.Duration, onError func(error)) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := l.Flush(ctx); err != nil && ctx.Err() == nil {
				onError(err)
			}
		}
	}
}

func addSat(a, b uint64) uint64 {
	if a > math.MaxUint64-b {
		return math.MaxUint64
	}
	return a + b
}

func jitteredBackoff(ctx context.Context, attempt int) error {
	ceiling := 10 * time.Millisecond << min(attempt, 5)
	timer := time.NewTimer(time.Duration(rand.Int64N(int64(ceiling) + 1)))
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
