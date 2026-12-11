package gc

import (
	"fmt"
	"strconv"

	"github.com/prometheus/client_golang/prometheus"
)

const (
	resultOK        = "ok"
	resultError     = "error"
	resultNotHolder = "not_holder"
)

type metrics struct {
	live, collectable, drift *prometheus.GaugeVec
	heldRefs, scanned        prometheus.Gauge
	duration                 prometheus.Histogram
	sweeps                   *prometheus.CounterVec
	skipped                  prometheus.Counter
}

func newMetrics(registerer prometheus.Registerer) (*metrics, error) {
	m := &metrics{
		live: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "da_store_gc_live_bytes",
			Help: "Bytes of each writer's live objects (held by an active pin or within the ingest lease plus grace) as of the last sweep's cutoff.",
		}, []string{"indexer"}),
		collectable: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "da_store_gc_collectable_bytes",
			Help: "Bytes of each writer's objects that were neither held nor leased at the last sweep's cutoff. They stay stored and fetchable but are charged to nobody.",
		}, []string{"indexer"}),
		drift: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "da_store_gc_ledger_drift_bytes",
			Help: "Last sweep's live bytes for each writer minus the ledger's stored bytes (less the post-cutoff delta) just before the merge.",
		}, []string{"indexer"}),
		heldRefs: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "da_store_gc_held_refs",
			Help: "Distinct refs held by active pins at the last sweep.",
		}),
		scanned: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "da_store_gc_objects_scanned",
			Help: "Object records listed by the last sweep.",
		}),
		duration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "da_store_gc_sweep_duration_seconds",
			Help:    "Wall time of sweeps that held the sweeper lease.",
			Buckets: prometheus.ExponentialBuckets(0.1, 4, 10),
		}),
		sweeps: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "da_store_gc_sweeps_total",
			Help: "Sweep attempts by result (ok, error, not_holder: another replica holds the sweeper lease).",
		}, []string{"result"}),
		skipped: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "da_store_gc_owners_skipped_total",
			Help: "Writers whose usage record a sweep left alone at the merge because the record did not carry its cutoff (a newer sweep took over, or a flush created the record during the sweep).",
		}),
	}
	for _, result := range []string{resultOK, resultError, resultNotHolder} {
		m.sweeps.WithLabelValues(result)
	}
	if registerer != nil {
		for _, collector := range []prometheus.Collector{m.live, m.collectable, m.drift, m.heldRefs, m.scanned, m.duration, m.sweeps, m.skipped} {
			if err := registerer.Register(collector); err != nil {
				return nil, fmt.Errorf("gc: register metrics: %w", err)
			}
		}
	}
	return m, nil
}

// publish replaces the per-writer gauges with this sweep's values, so a
// writer that no longer appears keeps no stale series.
func (m *metrics) publish(report Report, drift map[uint64]float64) {
	m.live.Reset()
	m.collectable.Reset()
	m.drift.Reset()
	for id, bytes := range report.LiveBytes {
		m.live.WithLabelValues(label(id)).Set(float64(bytes))
	}
	for id, bytes := range report.CollectableBytes {
		m.collectable.WithLabelValues(label(id)).Set(float64(bytes))
	}
	for id, value := range drift {
		m.drift.WithLabelValues(label(id)).Set(value)
	}
	m.heldRefs.Set(float64(report.HeldRefs))
	m.scanned.Set(float64(report.Scanned))
}

func label(id uint64) string { return strconv.FormatUint(id, 10) }
