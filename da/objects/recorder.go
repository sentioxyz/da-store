// Package objects records payload objects in the control store on the put
// path, so a later sweep knows who owns each object and when it was last put.
// Only the owner (or, for an unowned object, an anonymous put) refreshes a
// record; a different authenticated writer takes an unowned object at once
// and an owned one only after its lease expires.
package objects

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/sentioxyz/da-store/da/core"
)

const maxAttempts = 8

// Charge tells the caller whether to charge storage to an owner. Charged
// means: call Ledger.Add(Owner, length, OwnerSinceMS).
type Charge struct {
	Charged      bool
	Owner        uint64
	OwnerSinceMS int64
}

// Recorder maintains object records on the put path.
type Recorder struct {
	store   core.ObjectStore
	leaseMS uint64
	grace   time.Duration
	now     func() time.Time
	writes  *prometheus.CounterVec
}

// NewRecorder builds a Recorder and registers its metrics.
func NewRecorder(store core.ObjectStore, leaseMS uint64, grace time.Duration, registerer prometheus.Registerer) (*Recorder, error) {
	writes := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "da_store_object_record_writes_total",
		Help: "Object record writes on the put path by operation and result.",
	}, []string{"op", "result"})
	if registerer != nil {
		if err := registerer.Register(writes); err != nil {
			return nil, fmt.Errorf("register object record metrics: %w", err)
		}
	}
	return &Recorder{store: store, leaseMS: leaseMS, grace: grace, now: time.Now, writes: writes}, nil
}

// Record notes a successful put of id by writer (nil when the put carries no
// writer identity). A missing record is created, owned by writer and charged
// to it. A present record is refreshed, transferred (and charged to writer)
// or left untouched as decide describes; a CAS conflict reloads the record
// and decides again. The returned error wraps core.ErrUnavailable.
func (r *Recorder) Record(ctx context.Context, id core.ContentID, writer *uint64) (Charge, error) {
	for attempt := 0; attempt < maxAttempts; attempt++ {
		nowMS := r.now().UnixMilli()
		record, version, ok, err := r.store.LoadObject(ctx, id)
		if err != nil {
			return Charge{}, unavailable("load object record", err)
		}
		if !ok {
			_, err := r.store.CreateObject(ctx, id, core.ObjectRecord{Owner: writer, OwnerSinceMS: nowMS, LastPutMS: nowMS})
			switch {
			case err == nil:
				r.writes.WithLabelValues("create", "ok").Inc()
				if writer == nil {
					return Charge{}, nil
				}
				return Charge{Charged: true, Owner: *writer, OwnerSinceMS: nowMS}, nil
			case errors.Is(err, core.ErrCASConflict):
				r.writes.WithLabelValues("create", "conflict").Inc()
				continue
			default:
				r.writes.WithLabelValues("create", "error").Inc()
				return Charge{}, unavailable("create object record", err)
			}
		}

		op, next, ok := r.decide(record, writer, nowMS)
		if !ok {
			r.writes.WithLabelValues("skip", "ok").Inc()
			return Charge{}, nil
		}
		transfer := op == "transfer"
		if _, err := r.store.ReplaceObject(ctx, id, next, version); err != nil {
			if errors.Is(err, core.ErrCASConflict) {
				r.writes.WithLabelValues(op, "conflict").Inc()
				continue
			}
			r.writes.WithLabelValues(op, "error").Inc()
			return Charge{}, unavailable("replace object record", err)
		}
		r.writes.WithLabelValues(op, "ok").Inc()
		if transfer {
			return Charge{Charged: true, Owner: *writer, OwnerSinceMS: nowMS}, nil
		}
		return Charge{}, nil
	}
	return Charge{}, fmt.Errorf("%w: object record contended after %d attempts", core.ErrUnavailable, maxAttempts)
}

// decide picks the write for a present record. It returns ok=false when the
// put must write nothing:
//   - writer nil, record owned: skip (an anonymous put never keeps someone
//     else's object alive).
//   - writer nil, record unowned: refresh.
//   - writer set, record unowned: transfer now, whatever the lease state.
//   - writer == owner: refresh, skipped within half a lease of the last put.
//   - writer != owner, lease live: skip (a non-owner neither refreshes nor
//     takes over the object, so it cannot keep the owner charged forever).
//   - writer != owner, lease expired: transfer.
func (r *Recorder) decide(record core.ObjectRecord, writer *uint64, nowMS int64) (string, core.ObjectRecord, bool) {
	refresh := core.ObjectRecord{Owner: record.Owner, OwnerSinceMS: record.OwnerSinceMS, LastPutMS: nowMS}
	transfer := core.ObjectRecord{Owner: writer, OwnerSinceMS: nowMS, LastPutMS: nowMS}
	switch {
	case writer == nil && record.Owner != nil:
		return "", core.ObjectRecord{}, false
	case writer != nil && record.Owner == nil:
		return "transfer", transfer, true
	case writer != nil && *record.Owner != *writer:
		if !core.LeaseExpired(record.LastPutMS, nowMS, r.leaseMS, r.grace) {
			return "", core.ObjectRecord{}, false
		}
		return "transfer", transfer, true
	}
	if nowMS-record.LastPutMS < int64(r.leaseMS/2) {
		return "", core.ObjectRecord{}, false
	}
	return "refresh", refresh, true
}

func unavailable(operation string, err error) error {
	return fmt.Errorf("%w: %s: %w", core.ErrUnavailable, operation, err)
}
