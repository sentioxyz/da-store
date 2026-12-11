package snapshot

import (
	"context"
	"fmt"
	"sync/atomic"

	"github.com/sentioxyz/da-store/da/core"
	"golang.org/x/sync/errgroup"
)

// Target is the control store a restore writes.
type Target interface {
	ListRecordNames(ctx context.Context, prefix string, fn func(name string) error) error
	CreateRecord(ctx context.Context, name string, body []byte) (created bool, err error)
}

// RestoreReport counts a restore's records.
type RestoreReport struct {
	// Missing records were not in the target when the restore began.
	Missing int
	// Kept records were already there and were left alone.
	Kept int
	// Created records were written; 0 in a dry run.
	Created int
}

// Restore creates every record the target lacks. It never overwrites, so it
// can be rerun, and after a partial loss the surviving, newer records win.
// Without apply it only counts.
func Restore(ctx context.Context, target Target, records []Record, concurrency int, apply bool) (RestoreReport, error) {
	existing := map[string]struct{}{}
	for _, prefix := range core.SnapshotPrefixes() {
		if err := target.ListRecordNames(ctx, prefix, func(name string) error {
			existing[name] = struct{}{}
			return nil
		}); err != nil {
			return RestoreReport{}, fmt.Errorf("snapshot: list target records: %w", err)
		}
	}
	var report RestoreReport
	var created atomic.Int64
	group, groupCtx := errgroup.WithContext(ctx)
	group.SetLimit(max(concurrency, 1))
	for _, record := range records {
		if _, ok := existing[record.Name]; ok {
			report.Kept++
			continue
		}
		report.Missing++
		if !apply || groupCtx.Err() != nil {
			continue
		}
		group.Go(func() error {
			ok, err := target.CreateRecord(groupCtx, record.Name, record.Body)
			if err != nil {
				return fmt.Errorf("snapshot: restore %s: %w", record.Name, err)
			}
			if ok {
				created.Add(1)
			}
			return nil
		})
	}
	err := group.Wait()
	report.Created = int(created.Load())
	return report, err
}
