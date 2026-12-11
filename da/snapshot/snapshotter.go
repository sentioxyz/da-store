package snapshot

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/sentioxyz/da-store/da/archive"
	"github.com/sentioxyz/da-store/da/core"
)

// Source is the control store a snapshot reads.
type Source interface {
	DumpRecords(ctx context.Context, prefix string, concurrency int, fn func(name string, body []byte) error) error
}

// Lease decides which replica snapshots; *archive.Archiver implements it.
type Lease interface {
	HoldLease(ctx context.Context) error
}

// Config configures a Snapshotter.
type Config struct {
	Source Source
	Bucket *Bucket
	Lease  Lease
	// Interval is the target age of the newest snapshot.
	Interval time.Duration
	// Concurrency bounds the parallel record reads.
	Concurrency int
	// Registerer receives the metrics; nil keeps them unregistered.
	Registerer prometheus.Registerer
}

// Snapshotter writes a snapshot every Interval while this replica holds the
// lease. A snapshot is not a point in time: records are read one by one
// while writes go on.
type Snapshotter struct {
	cfg         Config
	now         func() time.Time
	last        time.Time
	lastSuccess prometheus.Gauge
	records     prometheus.Gauge
	skipped     prometheus.Gauge
	size        prometheus.Gauge
	duration    prometheus.Gauge
	failures    prometheus.Counter
}

// New validates cfg and registers the metrics.
func New(cfg Config) (*Snapshotter, error) {
	if cfg.Source == nil || cfg.Bucket == nil || cfg.Lease == nil {
		return nil, errors.New("snapshot: source, bucket and lease are required")
	}
	if cfg.Interval <= 0 || cfg.Concurrency <= 0 {
		return nil, errors.New("snapshot: interval and concurrency must be positive")
	}
	gauge := func(name, help string) prometheus.Gauge {
		return prometheus.NewGauge(prometheus.GaugeOpts{Name: "da_store_archive_control_snapshot_" + name, Help: help})
	}
	s := &Snapshotter{
		cfg: cfg, now: time.Now,
		lastSuccess: gauge("last_success_timestamp_seconds", "Unix time of the last control snapshot this replica wrote; 0 if none. Only the archiver lease holder writes them, so alert on the maximum over replicas."),
		records:     gauge("records", "Records in the last control snapshot. Control records are never deleted, so a drop means records were lost."),
		skipped:     gauge("skipped_records", "Control objects the last snapshot left out because their name or body is not a valid record."),
		size:        gauge("bytes", "Compressed size of the last control snapshot."),
		duration:    gauge("duration_seconds", "Time the last control snapshot took."),
		failures:    prometheus.NewCounter(prometheus.CounterOpts{Name: "da_store_archive_control_snapshot_failures_total", Help: "Control snapshots that failed."}),
	}
	if cfg.Registerer != nil {
		for _, collector := range []prometheus.Collector{s.lastSuccess, s.records, s.skipped, s.size, s.duration, s.failures} {
			if err := cfg.Registerer.Register(collector); err != nil {
				return nil, err
			}
		}
	}
	return s, nil
}

// Snapshot writes one snapshot now, without looking at the lease.
func (s *Snapshotter) Snapshot(ctx context.Context) (Info, error) {
	started := s.now()
	info, skipped, err := s.write(ctx, started.UnixMilli())
	if err != nil {
		s.failures.Inc()
		return Info{}, err
	}
	s.last = started
	s.lastSuccess.Set(float64(started.UnixMilli()) / 1000)
	s.records.Set(float64(info.Records))
	s.skipped.Set(float64(skipped))
	s.size.Set(float64(info.Size))
	s.duration.Set(s.now().Sub(started).Seconds())
	return info, nil
}

func (s *Snapshotter) write(ctx context.Context, createdMS int64) (Info, int, error) {
	encoder, err := newEncoder(createdMS)
	if err != nil {
		return Info{}, 0, err
	}
	for _, prefix := range core.SnapshotPrefixes() {
		if err := s.cfg.Source.DumpRecords(ctx, prefix, s.cfg.Concurrency, encoder.add); err != nil {
			return Info{}, 0, fmt.Errorf("snapshot: read control records: %w", err)
		}
	}
	file, err := encoder.finish()
	if err != nil {
		return Info{}, 0, fmt.Errorf("snapshot: encode: %w", err)
	}
	info := Info{Name: objectName(createdMS, encoder.records), CreatedMS: createdMS, Records: encoder.records, Size: int64(len(file))}
	return info, encoder.skipped, s.cfg.Bucket.put(ctx, info.Name, file)
}

// tick snapshots if one is due and this replica holds the lease.
func (s *Snapshotter) tick(ctx context.Context) error {
	if !s.last.IsZero() && s.now().Sub(s.last) < s.cfg.Interval {
		return nil
	}
	if err := s.cfg.Lease.HoldLease(ctx); err != nil {
		if errors.Is(err, archive.ErrNotHolder) {
			// After a takeover the first snapshot is due at once.
			s.last = time.Time{}
			return nil
		}
		return fmt.Errorf("snapshot: %w", err)
	}
	_, err := s.Snapshot(ctx)
	return err
}

// Run checks every fifth of Interval whether a snapshot is due, until ctx
// ends, so a failed one is retried and a new lease holder takes over soon.
func (s *Snapshotter) Run(ctx context.Context, onError func(error)) {
	ticker := time.NewTicker(max(s.cfg.Interval/5, time.Millisecond))
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := s.tick(ctx); err != nil && ctx.Err() == nil && onError != nil {
				onError(err)
			}
		}
	}
}
