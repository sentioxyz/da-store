package archive

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/sentioxyz/da-store/da/core"
)

// ErrNotHolder reports that another replica holds an unexpired archiver
// lease, so this one did not drain.
var ErrNotHolder = errors.New("archive: another replica holds the archiver lease")

// ErrLeaseLost reports that another replica took the lease mid-drain.
var ErrLeaseLost = fmt.Errorf("archive: archiver lease lost mid-drain: %w", ErrNotHolder)

const casRetries = 8

// Config configures an Archiver.
type Config struct {
	Store  core.ArchiveStore
	Copier Copier
	// Holder names this replica in the lease; it must be unique per
	// replica.
	Holder string
	// Lease is how long one acquisition or renewal lasts. A drain renews
	// it every Lease/3.
	Lease time.Duration
	// Interval is the pause between drains.
	Interval time.Duration
	// Concurrency bounds the copies in flight.
	Concurrency int
	// Registerer receives the archive metrics; nil keeps them
	// unregistered.
	Registerer prometheus.Registerer
}

// Archiver drains the archive outbox. At most one replica drains at a
// time, through the archiver lease.
type Archiver struct {
	cfg       Config
	metrics   *Metrics
	now       func() time.Time
	backoff   func(context.Context, int) error
	mu        sync.Mutex // guards renewedAt during a concurrent drain
	renewedAt time.Time
}

// Report is the outcome of one drain.
type Report struct {
	Pending int
	Results map[Result]int
}

// New validates cfg and registers the metrics.
func New(cfg Config) (*Archiver, error) {
	if cfg.Store == nil || cfg.Copier.Source == nil || cfg.Copier.Dest == nil {
		return nil, errors.New("archive: store, primary and archive backends are required")
	}
	if cfg.Holder == "" {
		return nil, errors.New("archive: empty holder")
	}
	if cfg.Lease <= 0 || cfg.Interval <= 0 || cfg.Concurrency <= 0 {
		return nil, errors.New("archive: lease, interval and concurrency must be positive")
	}
	metrics, err := NewMetrics(cfg.Registerer)
	if err != nil {
		return nil, err
	}
	return &Archiver{cfg: cfg, metrics: metrics, now: time.Now, backoff: jitteredBackoff}, nil
}

// Metrics returns the archiver's metrics, so the pin path's synchronous
// copies count in the same series.
func (a *Archiver) Metrics() *Metrics { return a.metrics }

// DrainOnce takes or renews the lease, then copies every queued payload
// and deletes the entries of those confirmed in the archive tier. It
// returns ErrNotHolder, having copied nothing, when another replica holds
// the lease. Entries that fail stay queued for the next drain.
func (a *Archiver) DrainOnce(ctx context.Context) (Report, error) {
	if err := a.holdLease(ctx); err != nil {
		return Report{}, err
	}
	type pending struct {
		id    core.ContentID
		entry core.ArchiveEntry
	}
	var queue []pending
	if err := a.cfg.Store.ListArchiveQueue(ctx, func(id core.ContentID, entry core.ArchiveEntry) error {
		// Listing reads every entry, so a large backlog can outlast the
		// lease before the first copy.
		if err := a.renewLeaseIfDue(ctx); err != nil {
			return err
		}
		queue = append(queue, pending{id: id, entry: entry})
		return nil
	}); err != nil {
		return Report{}, fmt.Errorf("archive: list outbox: %w", err)
	}
	nowMS := a.now().UnixMilli()
	oldest := int64(0)
	for _, item := range queue {
		if item.entry.QueuedMS > 0 && (oldest == 0 || item.entry.QueuedMS < oldest) {
			oldest = item.entry.QueuedMS
		}
	}
	a.metrics.observeQueue(len(queue), oldest, nowMS)

	report := Report{Results: map[Result]int{}}
	var (
		mu       sync.Mutex
		firstErr error
		wait     sync.WaitGroup
	)
	slots := make(chan struct{}, a.cfg.Concurrency)
	for _, item := range queue {
		if err := a.renewLeaseIfDue(ctx); err != nil {
			mu.Lock()
			if firstErr == nil {
				firstErr = err
			}
			mu.Unlock()
			break
		}
		if ctx.Err() != nil {
			break
		}
		slots <- struct{}{}
		wait.Add(1)
		go func() {
			defer wait.Done()
			defer func() { <-slots }()
			result, err := a.copyAndDequeue(ctx, item.id)
			mu.Lock()
			defer mu.Unlock()
			report.Results[result]++
			if err != nil && firstErr == nil {
				firstErr = err
			}
		}()
	}
	wait.Wait()
	remaining := 0
	for _, result := range []Result{ResultVerifyFailed, ResultMissing, ResultError} {
		remaining += report.Results[result]
	}
	remaining += len(queue) - sumResults(report.Results)
	report.Pending = remaining
	a.metrics.pending.Set(float64(remaining))
	if remaining == 0 {
		a.metrics.oldestPending.Set(0)
	}
	if firstErr == nil && ctx.Err() != nil {
		firstErr = ctx.Err()
	}
	return report, firstErr
}

func (a *Archiver) copyAndDequeue(ctx context.Context, id core.ContentID) (Result, error) {
	result, err := a.metrics.copy(ctx, a.cfg.Copier, id)
	if err != nil {
		return result, fmt.Errorf("archive %s: %w", core.MintRef(id), err)
	}
	// The marker goes first: once the entry is gone, a dedupe put must find
	// the marker or it would queue the payload again.
	if err := a.cfg.Store.MarkArchived(ctx, id, core.ArchivedMarker{ArchivedMS: a.now().UnixMilli()}); err != nil {
		return ResultError, fmt.Errorf("archive: mark %s archived: %w", core.MintRef(id), err)
	}
	if err := a.cfg.Store.DeleteArchiveEntry(ctx, id); err != nil {
		// The payload is archived; the entry is retried and settles as
		// present next time.
		return ResultError, fmt.Errorf("archive: delete outbox entry %s: %w", core.MintRef(id), err)
	}
	return result, nil
}

func sumResults(results map[Result]int) int {
	total := 0
	for _, count := range results {
		total += count
	}
	return total
}

// Run drains shortly after start (a jittered 0-Interval delay) and then
// every Interval until ctx ends. Drains skipped because another replica
// holds the lease are not errors; every other failure goes to onError.
func (a *Archiver) Run(ctx context.Context, onError func(error)) {
	drain := func() {
		_, err := a.DrainOnce(ctx)
		if err == nil || ctx.Err() != nil || (errors.Is(err, ErrNotHolder) && !errors.Is(err, ErrLeaseLost)) {
			return
		}
		if onError != nil {
			onError(err)
		}
	}
	first := time.NewTimer(time.Duration(rand.Int64N(int64(a.cfg.Interval) + 1)))
	defer first.Stop()
	select {
	case <-ctx.Done():
		return
	case <-first.C:
		drain()
	}
	ticker := time.NewTicker(a.cfg.Interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			drain()
		}
	}
}

// HoldLease takes or renews the archiver lease for other work that only one
// replica should do, and returns ErrNotHolder when another replica has it.
func (a *Archiver) HoldLease(ctx context.Context) error { return a.holdLease(ctx) }

// holdLease acquires or renews the archiver lease. It returns ErrNotHolder,
// having written nothing, when another holder's lease has not expired.
func (a *Archiver) holdLease(ctx context.Context) error {
	for attempt := 0; ; attempt++ {
		lease, version, exists, err := a.cfg.Store.LoadArchiverLease(ctx)
		if err != nil {
			return fmt.Errorf("archive: load archiver lease: %w", err)
		}
		nowMS := a.now().UnixMilli()
		if exists && lease.Holder != a.cfg.Holder && nowMS < lease.ExpiresMS {
			return ErrNotHolder
		}
		next := core.SweeperLease{Holder: a.cfg.Holder, ExpiresMS: nowMS + a.cfg.Lease.Milliseconds()}
		if exists {
			_, err = a.cfg.Store.ReplaceArchiverLease(ctx, next, version)
		} else {
			_, err = a.cfg.Store.CreateArchiverLease(ctx, next)
		}
		if err == nil {
			a.mu.Lock()
			a.renewedAt = a.now()
			a.mu.Unlock()
			return nil
		}
		if !errors.Is(err, core.ErrCASConflict) {
			return fmt.Errorf("archive: write archiver lease: %w", err)
		}
		if attempt == casRetries {
			return errors.New("archive: write archiver lease: CAS retry limit exceeded")
		}
		if err := a.backoff(ctx, attempt); err != nil {
			return err
		}
	}
}

// renewLeaseIfDue renews the lease when a third of it has passed since the
// last renewal; losing it to another holder is ErrLeaseLost.
func (a *Archiver) renewLeaseIfDue(ctx context.Context) error {
	a.mu.Lock()
	due := a.now().Sub(a.renewedAt) >= a.cfg.Lease/3
	a.mu.Unlock()
	if !due {
		return nil
	}
	err := a.holdLease(ctx)
	if errors.Is(err, ErrNotHolder) {
		return ErrLeaseLost
	}
	return err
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
