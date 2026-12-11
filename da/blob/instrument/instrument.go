// Package instrument wraps a blob backend with Prometheus latency metrics
// for the object store itself (da_store_blob_op_duration_seconds). It sits
// directly on the storage backend, under the cache, so it measures only the
// requests that reach the object store.
package instrument

import (
	"context"
	"errors"
	"io"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/sentioxyz/da-store/da/blob"
)

// Operation and outcome label values.
const (
	opStat   = "stat"
	opOpen   = "open"
	opRange  = "range"
	opCommit = "commit"

	outcomeOK       = "ok"
	outcomeNotFound = "not_found"
	outcomeExists   = "exists"
	outcomeError    = "error"
)

// Backend records the latency of every backend request. Open and range
// reads are timed to the open (first byte available), not to the end of
// the body, which the consumer controls.
type Backend struct {
	inner    blob.Backend
	duration *prometheus.HistogramVec
}

// New wraps inner and registers its collector with registerer (nil keeps
// the collector unregistered).
func New(inner blob.Backend, registerer prometheus.Registerer) (*Backend, error) {
	return NewNamed(inner, registerer, "da_store_blob_op_duration_seconds", "Latency of payload object-store requests by operation and outcome.")
}

// NewNamed is New with its own histogram name and help, for a second
// object store in the same registry (the archive tier).
func NewNamed(inner blob.Backend, registerer prometheus.Registerer, name, help string) (*Backend, error) {
	duration := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    name,
		Help:    help,
		Buckets: prometheus.ExponentialBuckets(0.001, 2, 15),
	}, []string{"op", "outcome"})
	if registerer != nil {
		if err := registerer.Register(duration); err != nil {
			return nil, err
		}
	}
	return &Backend{inner: inner, duration: duration}, nil
}

func (b *Backend) observe(op, outcome string, started time.Time) {
	b.duration.WithLabelValues(op, outcome).Observe(time.Since(started).Seconds())
}

func (b *Backend) NewWriter(ctx context.Context, id blob.ID) (blob.Writer, error) {
	inner, err := b.inner.NewWriter(ctx, id)
	if err != nil {
		return nil, err
	}
	return &writer{Writer: inner, backend: b}, nil
}

func (b *Backend) NewRangeReader(ctx context.Context, id blob.ID, offset, length int64) (io.ReadCloser, error) {
	started := time.Now()
	reader, err := b.inner.NewRangeReader(ctx, id, offset, length)
	b.observe(opRange, errorOutcome(err), started)
	return reader, err
}

func (b *Backend) Stat(ctx context.Context, id blob.ID) (blob.Info, error) {
	started := time.Now()
	info, err := b.inner.Stat(ctx, id)
	b.observe(opStat, infoOutcome(info, err), started)
	return info, err
}

func (b *Backend) Open(ctx context.Context, id blob.ID, offset, length int64) (io.ReadCloser, blob.Info, error) {
	started := time.Now()
	reader, info, err := blob.Open(ctx, b.inner, id, offset, length)
	b.observe(opOpen, infoOutcome(info, err), started)
	return reader, info, err
}

type writer struct {
	blob.Writer
	backend *Backend
}

func (w *writer) Commit(ctx context.Context) error {
	started := time.Now()
	err := w.Writer.Commit(ctx)
	outcome := errorOutcome(err)
	if errors.Is(err, blob.ErrAlreadyExists) {
		outcome = outcomeExists
	}
	w.backend.observe(opCommit, outcome, started)
	return err
}

func errorOutcome(err error) string {
	if err != nil {
		return outcomeError
	}
	return outcomeOK
}

func infoOutcome(info blob.Info, err error) string {
	switch {
	case err != nil:
		return outcomeError
	case !info.Exists:
		return outcomeNotFound
	default:
		return outcomeOK
	}
}

var (
	_ blob.Backend = (*Backend)(nil)
	_ blob.Opener  = (*Backend)(nil)
)
