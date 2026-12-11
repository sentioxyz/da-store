package sibackupbroker

import (
	"context"
	"fmt"
	"log"
	"strconv"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/prometheus/client_golang/prometheus"
)

// PrefixSizer sums the sizes of the objects under a prefix.
type PrefixSizer interface {
	PrefixBytes(ctx context.Context, prefix string) (uint64, error)
}

// S3PrefixSizer lists a bucket with ListObjectsV2 (SigV4, path style) using
// the parent credential (§14).
type S3PrefixSizer struct {
	Client *s3.Client
	Bucket string
}

// PrefixBytes pages through prefix and sums the object sizes.
func (s S3PrefixSizer) PrefixBytes(ctx context.Context, prefix string) (uint64, error) {
	paginator := s3.NewListObjectsV2Paginator(s.Client, &s3.ListObjectsV2Input{
		Bucket: aws.String(s.Bucket),
		Prefix: aws.String(prefix),
	})
	var total uint64
	for paginator.HasMorePages() {
		page, err := paginator.NextPage(ctx)
		if err != nil {
			return 0, err
		}
		for _, object := range page.Contents {
			if size := aws.ToInt64(object.Size); size > 0 {
				total += uint64(size)
			}
		}
	}
	return total, nil
}

// Quota keeps the stored size of each SI owner's prefix from a periodic
// list and refuses write credentials above the limit (D2 step 4). Before the
// first complete poll the size is unknown and writes are allowed (§14).
type Quota struct {
	limit  uint64
	owners []uint64
	sizer  PrefixSizer
	logger *log.Logger

	mu    sync.RWMutex
	bytes map[uint64]uint64
	known bool

	ownerBytes *prometheus.GaugeVec
	quotaKnown prometheus.Gauge
	pollErrors prometheus.Counter
}

// NewQuota returns a quota of limit bytes per owner over owners' prefixes.
func NewQuota(limit uint64, owners []uint64, sizer PrefixSizer, logger *log.Logger, registerer prometheus.Registerer) (*Quota, error) {
	q := &Quota{
		limit: limit, owners: append([]uint64(nil), owners...), sizer: sizer, logger: logger,
		bytes: map[uint64]uint64{},
		ownerBytes: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "si_backup_broker_owner_bytes",
			Help: "Stored bytes under owner-<id>/ at the last successful poll.",
		}, []string{"indexer_id"}),
		quotaKnown: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "si_backup_broker_quota_known",
			Help: "1 once a quota poll has completed for every owner; 0 while write credentials are minted without a known size.",
		}),
		pollErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "si_backup_broker_quota_poll_errors_total",
			Help: "Owner prefix listings that failed.",
		}),
	}
	limitGauge := prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "si_backup_broker_quota_limit_bytes",
		Help: "Configured stored-bytes limit per owner.",
	})
	limitGauge.Set(float64(limit))
	if registerer != nil {
		for _, collector := range []prometheus.Collector{q.ownerBytes, q.quotaKnown, q.pollErrors, limitGauge} {
			if err := registerer.Register(collector); err != nil {
				return nil, err
			}
		}
	}
	return q, nil
}

// Poll lists every owner prefix once. The quota becomes known after the
// first poll in which every owner listed; a failed owner keeps its previous
// size.
func (q *Quota) Poll(ctx context.Context) error {
	sizes := map[uint64]uint64{}
	var firstErr error
	for _, owner := range q.owners {
		size, err := q.sizer.PrefixBytes(ctx, OwnerPrefix(owner))
		if err != nil {
			q.pollErrors.Inc()
			if firstErr == nil {
				firstErr = fmt.Errorf("list %s: %w", OwnerPrefix(owner), err)
			}
			continue
		}
		sizes[owner] = size
		q.ownerBytes.WithLabelValues(strconv.FormatUint(owner, 10)).Set(float64(size))
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	for owner, size := range sizes {
		q.bytes[owner] = size
	}
	if firstErr == nil && !q.known {
		q.known = true
		q.quotaKnown.Set(1)
	}
	return firstErr
}

// Run polls every interval until ctx ends.
func (q *Quota) Run(ctx context.Context, interval time.Duration) {
	for {
		if err := q.Poll(ctx); err != nil && ctx.Err() == nil && q.logger != nil {
			q.logger.Printf("quota poll: %v", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(interval):
		}
	}
}

// Exceeded reports whether owner's stored size is above the limit; known is
// false before the first complete poll (Exceeded is then false).
func (q *Quota) Exceeded(owner uint64) (exceeded, known bool) {
	q.mu.RLock()
	defer q.mu.RUnlock()
	if !q.known {
		return false, false
	}
	return q.bytes[owner] > q.limit, true
}
