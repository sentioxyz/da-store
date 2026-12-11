// Package fallback reads from a primary payload backend and falls through
// to an archive backend on a primary miss (tiered-storage design §5.6).
// Writes go to the primary only. In steady state the primary holds every
// payload; the fall-through exists for the cutover backfill window and for
// disaster recovery.
package fallback

import (
	"context"
	"errors"
	"io"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/sentioxyz/da-store/da/blob"
)

// Backend is a blob.Backend over a primary and an archive backend.
type Backend struct {
	primary  blob.Backend
	archive  blob.Backend
	fallback *prometheus.CounterVec
}

// New wraps primary with a read fall-through to archive. The
// da_store_archive_read_fallback_total series goes to registerer unless it
// is nil.
func New(primary, archive blob.Backend, registerer prometheus.Registerer) (*Backend, error) {
	if primary == nil || archive == nil {
		return nil, errors.New("blob/fallback: nil backend")
	}
	counter := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "da_store_archive_read_fallback_total",
		Help: "Reads that missed the primary tier and went to the archive tier, by operation and outcome (hit, miss, error).",
	}, []string{"op", "result"})
	for _, op := range []string{"stat", "open"} {
		for _, result := range []string{"hit", "miss", "error"} {
			counter.WithLabelValues(op, result)
		}
	}
	if registerer != nil {
		if err := registerer.Register(counter); err != nil {
			return nil, err
		}
	}
	return &Backend{primary: primary, archive: archive, fallback: counter}, nil
}

// NewWriter writes to the primary tier only.
func (b *Backend) NewWriter(ctx context.Context, id blob.ID) (blob.Writer, error) {
	return b.primary.NewWriter(ctx, id)
}

// Stat answers from the primary tier, and from the archive tier when the
// primary does not have the object.
func (b *Backend) Stat(ctx context.Context, id blob.ID) (blob.Info, error) {
	info, err := b.primary.Stat(ctx, id)
	if err != nil || info.Exists {
		return info, err
	}
	info, err = b.archive.Stat(ctx, id)
	b.count("stat", info.Exists, err)
	return info, err
}

// Open opens the range in the primary tier, and in the archive tier when
// the primary does not have the object.
func (b *Backend) Open(ctx context.Context, id blob.ID, offset, length int64) (io.ReadCloser, blob.Info, error) {
	reader, info, err := blob.Open(ctx, b.primary, id, offset, length)
	if err != nil || info.Exists {
		return reader, info, err
	}
	reader, info, err = blob.Open(ctx, b.archive, id, offset, length)
	b.count("open", info.Exists, err)
	return reader, info, err
}

// NewRangeReader reads the range through Open, so a primary miss falls
// through like every other read.
func (b *Backend) NewRangeReader(ctx context.Context, id blob.ID, offset, length int64) (io.ReadCloser, error) {
	reader, info, err := b.Open(ctx, id, offset, length)
	if err != nil {
		return nil, err
	}
	if !info.Exists {
		return nil, errors.New("blob/fallback: object not found in either tier")
	}
	return reader, nil
}

func (b *Backend) count(op string, hit bool, err error) {
	result := "miss"
	switch {
	case err != nil:
		result = "error"
	case hit:
		result = "hit"
	}
	b.fallback.WithLabelValues(op, result).Inc()
}

var (
	_ blob.Backend = (*Backend)(nil)
	_ blob.Opener  = (*Backend)(nil)
)
