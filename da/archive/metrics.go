package archive

import (
	"context"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/sentioxyz/da-store/da/core"
)

// Metrics are the archive tier's Prometheus series (design §5.3).
type Metrics struct {
	pending       prometheus.Gauge
	oldestPending prometheus.Gauge
	copied        *prometheus.CounterVec
	copySeconds   *prometheus.HistogramVec
}

// NewMetrics creates the series and registers them on registerer, unless
// it is nil.
func NewMetrics(registerer prometheus.Registerer) (*Metrics, error) {
	m := &Metrics{
		pending: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "da_store_archive_pending",
			Help: "Archive outbox entries left after the last drain by this replica while it held the archiver lease.",
		}),
		oldestPending: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "da_store_archive_oldest_pending_seconds",
			Help: "Age of the oldest archive outbox entry at the start of the last drain by this replica.",
		}),
		copied: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "da_store_archive_copied_total",
			Help: "Payload archive copies by outcome; path is outbox (the archiver) or sync (an ARCHIVE pin).",
		}, []string{"path", "result"}),
		copySeconds: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "da_store_archive_copy_seconds",
			Help:    "Duration of one payload archive copy, including the archive-tier existence check.",
			Buckets: prometheus.ExponentialBuckets(0.01, 2, 14),
		}, []string{"path"}),
	}
	for _, path := range []string{pathOutbox, pathSync} {
		for _, result := range []Result{ResultCopied, ResultPresent, ResultVerifyFailed, ResultMissing, ResultError} {
			m.copied.WithLabelValues(path, string(result))
		}
	}
	if registerer != nil {
		for _, collector := range []prometheus.Collector{m.pending, m.oldestPending, m.copied, m.copySeconds} {
			if err := registerer.Register(collector); err != nil {
				return nil, err
			}
		}
	}
	return m, nil
}

const (
	pathOutbox = "outbox"
	pathSync   = "sync"
)

func (m *Metrics) copy(ctx context.Context, copier Copier, id core.ContentID) (Result, error) {
	return m.copyOn(ctx, pathOutbox, copier, id)
}

func (m *Metrics) copyOn(ctx context.Context, path string, copier Copier, id core.ContentID) (Result, error) {
	start := time.Now()
	result, err := copier.Copy(ctx, id)
	m.copySeconds.WithLabelValues(path).Observe(time.Since(start).Seconds())
	m.copied.WithLabelValues(path, string(result)).Inc()
	return result, err
}

func (m *Metrics) observeQueue(pending int, oldestMS, nowMS int64) {
	m.pending.Set(float64(pending))
	if oldestMS == 0 || nowMS <= oldestMS {
		m.oldestPending.Set(0)
		return
	}
	m.oldestPending.Set(float64(nowMS-oldestMS) / 1000)
}
