// Package gc runs the logical garbage collector of the payload store: a
// periodic sweep that finds which objects are still live (held by an active
// pin, or within their ingest lease plus a grace) and overwrites each
// writer's stored-bytes ledger record with the bytes of its live objects.
// Nothing is ever deleted; collectable objects stay stored and fetchable and
// are simply charged to nobody.
//
// A sweep, under the gc/sweeper lease:
//
//	(a) acquire or renew the lease (renewed again before (c) and (e), and
//	    inside the (b), (d) and (e) loops whenever a third of SweeperLease
//	    has passed since the last renewal, so a long scan keeps it);
//	(b) pick the cutoff K = now and, in on mode, announce it on every usage
//	    record (PendingCutoffMS = K, deltas cleared), so flushes from then on
//	    split commits stamped at or after K into the record's delta;
//	(c) build the held set from the refs of every active pin;
//	(d) scan the object records owned since before K and sum live and
//	    collectable bytes per owner;
//	(e) in on mode, merge: StoredBytes = live + delta, CutoffMS = K, for
//	    every record that still carries PendingCutoffMS == K;
//	(f) publish the metrics.
//
// The flush side of the protocol is in package usage.
package gc

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/sentioxyz/da-store/da/core"
)

// Mode selects what the sweeper does.
type Mode string

const (
	// ModeOff runs no sweep.
	ModeOff Mode = "off"
	// ModeDryRun sweeps and exports metrics but writes no usage record.
	ModeDryRun Mode = "dry_run"
	// ModeOn sweeps and overwrites the ledger.
	ModeOn Mode = "on"
)

// ParseMode parses a --gc flag value.
func ParseMode(value string) (Mode, error) {
	switch mode := Mode(value); mode {
	case ModeOff, ModeDryRun, ModeOn:
		return mode, nil
	}
	return "", fmt.Errorf("gc: unknown mode %q (want off, dry_run or on)", value)
}

// ErrNotHolder reports that another replica holds an unexpired sweeper
// lease. SweepOnce returns it bare, having done nothing, when the lease is
// taken at the start.
var ErrNotHolder = errors.New("gc: sweeper lease held by another replica")

// ErrLeaseLost reports that another replica took the sweeper lease while
// this sweep was running; the sweep stopped and wrote nothing further. It
// wraps ErrNotHolder.
var ErrLeaseLost = fmt.Errorf("gc: sweeper lease lost mid-sweep: %w", ErrNotHolder)

const casRetries = 8

// Config configures a Sweeper.
type Config struct {
	Store core.GCStore
	Mode  Mode
	// Holder identifies this replica in the sweeper lease.
	Holder string
	// LeaseMS is the ingest lease (IngestLeaseMS) and Grace the safety
	// margin on top of it: an object put at last_put_ms is live until
	// last_put_ms + LeaseMS + Grace.
	LeaseMS uint64
	Grace   time.Duration
	// Interval is the time between sweeps in Run.
	Interval time.Duration
	// SweeperLease is how long one acquisition or renewal of the sweeper
	// lease lasts. A sweep renews it every SweeperLease/3 of wall-clock time
	// while it runs, so it only needs to exceed the longest single store
	// call by a margin.
	SweeperLease time.Duration
	// Registerer receives the metrics; nil keeps them unregistered.
	Registerer prometheus.Registerer
}

// Report is the outcome of one sweep.
type Report struct {
	// LiveBytes, CollectableBytes and LiveObjects are per owner, for
	// object records owned since before the cutoff. An owner appears only
	// with a non-zero value.
	LiveBytes, CollectableBytes map[uint64]uint64
	LiveObjects                 map[uint64]uint64
	// HeldRefs is the number of distinct refs held by active pins and
	// Scanned the number of object records listed.
	HeldRefs, Scanned int
	// Wrote reports that the merge ran (on mode).
	Wrote bool
	// Skipped counts owners whose usage record the merge left alone because
	// it no longer carried this sweep's pending cutoff: a newer sweep took
	// over, or a flush created the record after the cutoff was announced.
	// The next sweep recomputes them.
	Skipped int
}

// Sweeper runs sweeps. SweepOnce calls are serialised.
type Sweeper struct {
	cfg     Config
	metrics *metrics
	now     func() time.Time
	backoff func(context.Context, int) error
	// firstDelay is how long Run waits before its first sweep.
	firstDelay func() time.Duration
	// renewedAt is when this sweep last wrote the lease; guarded by mu.
	renewedAt time.Time
	mu        sync.Mutex
}

// New validates cfg and builds a sweeper.
func New(cfg Config) (*Sweeper, error) {
	if cfg.Store == nil {
		return nil, errors.New("gc: nil store")
	}
	if _, err := ParseMode(string(cfg.Mode)); err != nil {
		return nil, err
	}
	if cfg.Holder == "" {
		return nil, errors.New("gc: empty lease holder")
	}
	if cfg.SweeperLease <= 0 {
		return nil, errors.New("gc: sweeper lease must be positive")
	}
	if cfg.Interval <= 0 {
		return nil, errors.New("gc: interval must be positive")
	}
	if cfg.Grace < 0 {
		return nil, errors.New("gc: negative grace")
	}
	m, err := newMetrics(cfg.Registerer)
	if err != nil {
		return nil, err
	}
	return &Sweeper{cfg: cfg, metrics: m, now: time.Now, backoff: jitteredBackoff, firstDelay: jitteredFirstDelay}, nil
}

// SweepOnce runs one sweep. It returns ErrNotHolder, having written
// nothing, when another replica's lease has not expired.
func (s *Sweeper) SweepOnce(ctx context.Context) (Report, error) {
	if s.cfg.Mode == ModeOff {
		return Report{}, errors.New("gc: sweeper is off")
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	start := time.Now()
	report, drift, err := s.sweep(ctx)
	switch {
	case errors.Is(err, ErrNotHolder) && !errors.Is(err, ErrLeaseLost):
		s.metrics.sweeps.WithLabelValues(resultNotHolder).Inc()
		return Report{}, err
	case err != nil:
		s.metrics.duration.Observe(time.Since(start).Seconds())
		s.metrics.sweeps.WithLabelValues(resultError).Inc()
		return report, err
	}
	// (f)
	s.metrics.publish(report, drift)
	s.metrics.skipped.Add(float64(report.Skipped))
	s.metrics.duration.Observe(time.Since(start).Seconds())
	s.metrics.sweeps.WithLabelValues(resultOK).Inc()
	return report, nil
}

func (s *Sweeper) sweep(ctx context.Context) (Report, map[uint64]float64, error) {
	report := Report{
		LiveBytes:        make(map[uint64]uint64),
		CollectableBytes: make(map[uint64]uint64),
		LiveObjects:      make(map[uint64]uint64),
	}
	write := s.cfg.Mode == ModeOn

	// (a)
	if err := s.holdLease(ctx); err != nil {
		return report, nil, err
	}

	// (b)
	k := s.now().UnixMilli()
	var owners []uint64
	if err := s.cfg.Store.ListUsageRecords(ctx, func(record core.UsageRecord) error {
		if err := s.renewLeaseIfDue(ctx); err != nil {
			return err
		}
		owners = append(owners, record.IndexerID)
		return nil
	}); err != nil {
		if errors.Is(err, ErrLeaseLost) {
			return report, nil, err
		}
		return report, nil, fmt.Errorf("gc: list usage records: %w", err)
	}
	if write {
		for _, id := range owners {
			if err := s.renewLeaseIfDue(ctx); err != nil {
				return report, nil, err
			}
			if err := s.announceCutoff(ctx, id, k); err != nil {
				return report, nil, fmt.Errorf("gc: announce cutoff for writer %d: %w", id, err)
			}
		}
	}

	if err := s.renewLease(ctx); err != nil {
		return report, nil, err
	}

	// (c)
	held := make(map[string]struct{})
	if err := s.cfg.Store.ListPinRecords(ctx, func(record core.PinRecord) error {
		// The S3 and GCS walkers load every listed pin, so a large pin set
		// can outlast one lease on its own.
		if err := s.renewLeaseIfDue(ctx); err != nil {
			return err
		}
		if record.State == "active" {
			for _, ref := range record.Refs {
				held[ref] = struct{}{}
			}
		}
		return nil
	}); err != nil {
		if errors.Is(err, ErrLeaseLost) {
			return report, nil, err
		}
		return report, nil, fmt.Errorf("gc: list pin records: %w", err)
	}
	report.HeldRefs = len(held)

	// (d)
	if err := s.cfg.Store.ListObjectRecords(ctx, func(id core.ContentID, record core.ObjectRecord) error {
		if err := s.renewLeaseIfDue(ctx); err != nil {
			return err
		}
		report.Scanned++
		if record.Owner == nil || record.OwnerSinceMS >= k {
			return nil
		}
		owner := *record.Owner
		_, isHeld := held[core.MintRef(id)]
		if isHeld || !core.LeaseExpired(record.LastPutMS, k, s.cfg.LeaseMS, s.cfg.Grace) {
			report.LiveBytes[owner] = addSat(report.LiveBytes[owner], id.Length)
			report.LiveObjects[owner] = addSat(report.LiveObjects[owner], 1)
		} else {
			report.CollectableBytes[owner] = addSat(report.CollectableBytes[owner], id.Length)
		}
		return nil
	}); err != nil {
		if errors.Is(err, ErrLeaseLost) {
			return report, nil, ErrLeaseLost
		}
		return report, nil, fmt.Errorf("gc: list object records: %w", err)
	}

	if err := s.renewLease(ctx); err != nil {
		return report, nil, err
	}

	// (e)
	for id := range report.LiveBytes {
		if !slices.Contains(owners, id) {
			owners = append(owners, id)
		}
	}
	slices.Sort(owners)
	drift := make(map[uint64]float64, len(owners))
	for _, id := range owners {
		if err := s.renewLeaseIfDue(ctx); err != nil {
			return report, nil, err
		}
		var (
			value float64
			ok    bool
			err   error
		)
		if write {
			var skipped bool
			value, ok, skipped, err = s.merge(ctx, id, k, report.LiveBytes[id], report.LiveObjects[id])
			if skipped {
				report.Skipped++
			}
		} else {
			value, ok, err = s.observeDrift(ctx, id, report.LiveBytes[id])
		}
		if err != nil {
			return report, nil, fmt.Errorf("gc: merge writer %d: %w", id, err)
		}
		if ok {
			drift[id] = value
		}
	}
	report.Wrote = write
	return report, drift, nil
}

// announceCutoff sets PendingCutoffMS = k on an existing usage record,
// replacing any value a dead sweep left behind. The deltas are cleared with
// it: they were split against that stale cutoff, and every commit they hold
// that was stamped before k is counted again by this sweep's scan.
func (s *Sweeper) announceCutoff(ctx context.Context, id uint64, k int64) error {
	return s.casUsage(ctx, func() (bool, error) {
		record, version, ok, err := s.cfg.Store.LoadUsage(ctx, id)
		if err != nil || !ok {
			return true, err
		}
		record.PendingCutoffMS = k
		record.DeltaAfterCutoffBytes, record.DeltaAfterCutoffObjects = 0, 0
		record.UpdatedMS = s.now().UnixMilli()
		_, err = s.cfg.Store.ReplaceUsage(ctx, record, version)
		return err == nil, err
	})
}

// merge overwrites the writer's record with its live total plus the delta
// flushed since the cutoff, if the record still carries this sweep's
// cutoff. It returns the drift against the record it replaced (ok reports
// that one was computed) and whether the writer was skipped.
func (s *Sweeper) merge(ctx context.Context, id uint64, k int64, live, liveObjects uint64) (drift float64, ok, skipped bool, err error) {
	err = s.casUsage(ctx, func() (bool, error) {
		record, version, exists, err := s.cfg.Store.LoadUsage(ctx, id)
		if err != nil {
			return true, err
		}
		nowMS := s.now().UnixMilli()
		if !exists {
			if live == 0 && liveObjects == 0 {
				return true, nil
			}
			// No record, so no flush has charged the writer since the
			// cutoff was announced and the live total is the whole charge.
			_, err = s.cfg.Store.CreateUsage(ctx, core.UsageRecord{
				IndexerID: id, StoredBytes: live, Objects: liveObjects, UpdatedMS: nowMS, CutoffMS: k,
			})
			if err == nil {
				drift, ok = float64(live), true
			}
			return err == nil, err
		}
		if record.PendingCutoffMS != k {
			skipped = true
			return true, nil
		}
		drift, ok = ledgerDrift(live, record), true
		record.StoredBytes = addSat(live, record.DeltaAfterCutoffBytes)
		record.Objects = addSat(liveObjects, record.DeltaAfterCutoffObjects)
		record.CutoffMS = k
		record.PendingCutoffMS = 0
		record.DeltaAfterCutoffBytes, record.DeltaAfterCutoffObjects = 0, 0
		record.UpdatedMS = nowMS
		_, err = s.cfg.Store.ReplaceUsage(ctx, record, version)
		if err != nil {
			ok = false
		}
		return err == nil, err
	})
	return drift, ok, skipped, err
}

// observeDrift loads the writer's record for the drift metric only
// (dry_run).
func (s *Sweeper) observeDrift(ctx context.Context, id uint64, live uint64) (float64, bool, error) {
	record, _, exists, err := s.cfg.Store.LoadUsage(ctx, id)
	if err != nil {
		return 0, false, err
	}
	if !exists {
		return float64(live), true, nil
	}
	return ledgerDrift(live, record), true, nil
}

// ledgerDrift is the sweep's live total minus what the record charges for
// objects before the cutoff.
func ledgerDrift(live uint64, record core.UsageRecord) float64 {
	return float64(live) - (float64(record.StoredBytes) - float64(record.DeltaAfterCutoffBytes))
}

// casUsage runs attempt until it reports done or fails with an error other
// than a CAS conflict, backing off between conflicting attempts.
func (s *Sweeper) casUsage(ctx context.Context, attempt func() (done bool, err error)) error {
	for n := 0; n <= casRetries; n++ {
		done, err := attempt()
		if err == nil && done {
			return nil
		}
		if err != nil && !errors.Is(err, core.ErrCASConflict) {
			return err
		}
		if n < casRetries {
			if err := s.backoff(ctx, n); err != nil {
				return err
			}
		}
	}
	return errors.New("CAS retry limit exceeded")
}

// holdLease acquires or renews the sweeper lease. It returns ErrNotHolder,
// having written nothing, when another holder's lease has not expired.
func (s *Sweeper) holdLease(ctx context.Context) error {
	for attempt := 0; ; attempt++ {
		lease, version, exists, err := s.cfg.Store.LoadSweeperLease(ctx)
		if err != nil {
			return fmt.Errorf("gc: load sweeper lease: %w", err)
		}
		nowMS := s.now().UnixMilli()
		if exists && lease.Holder != s.cfg.Holder && nowMS < lease.ExpiresMS {
			return ErrNotHolder
		}
		next := core.SweeperLease{Holder: s.cfg.Holder, ExpiresMS: nowMS + s.cfg.SweeperLease.Milliseconds()}
		if exists {
			_, err = s.cfg.Store.ReplaceSweeperLease(ctx, next, version)
		} else {
			_, err = s.cfg.Store.CreateSweeperLease(ctx, next)
		}
		if err == nil {
			s.renewedAt = s.now()
			return nil
		}
		if !errors.Is(err, core.ErrCASConflict) {
			return fmt.Errorf("gc: write sweeper lease: %w", err)
		}
		if attempt == casRetries {
			return errors.New("gc: write sweeper lease: CAS retry limit exceeded")
		}
		if err := s.backoff(ctx, attempt); err != nil {
			return err
		}
	}
}

// renewLease renews the lease mid-sweep; losing it to another holder is
// ErrLeaseLost.
func (s *Sweeper) renewLease(ctx context.Context) error {
	err := s.holdLease(ctx)
	if errors.Is(err, ErrNotHolder) {
		return ErrLeaseLost
	}
	return err
}

// renewLeaseIfDue renews the lease when a third of SweeperLease has passed
// since the last renewal, so a step longer than the lease cannot let it
// lapse to another replica.
func (s *Sweeper) renewLeaseIfDue(ctx context.Context) error {
	if s.now().Sub(s.renewedAt) < s.cfg.SweeperLease/3 {
		return nil
	}
	return s.renewLease(ctx)
}

// Run sweeps once shortly after start (a jittered 1-2 minutes) and then
// every Interval until ctx ends. Sweeps skipped because another
// replica holds the lease are not errors; every other failure goes to
// onError. In ModeOff it returns at once.
func (s *Sweeper) Run(ctx context.Context, onError func(error)) {
	if s.cfg.Mode == ModeOff {
		return
	}
	runOnce := func() {
		_, err := s.SweepOnce(ctx)
		if err == nil || ctx.Err() != nil || (errors.Is(err, ErrNotHolder) && !errors.Is(err, ErrLeaseLost)) {
			return
		}
		if onError != nil {
			onError(err)
		}
	}
	first := time.NewTimer(s.firstDelay())
	defer first.Stop()
	select {
	case <-ctx.Done():
		return
	case <-first.C:
		runOnce()
	}
	ticker := time.NewTicker(s.cfg.Interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			runOnce()
		}
	}
}

// jitteredFirstDelay is a random delay in [1m, 2m): a replica sweeps soon
// after start even when deploys come more often than Interval, without all
// replicas of a rollout racing for the lease at the same instant.
func jitteredFirstDelay() time.Duration {
	return time.Minute + time.Duration(rand.Int64N(int64(time.Minute)))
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
