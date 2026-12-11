package archive

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/sentioxyz/da-store/da/core"
)

// Queue is the put path's core.ArchiveQueue over the control store's
// archive outbox.
type Queue struct {
	Store core.ArchiveQueueStore
	Now   func() time.Time // nil means time.Now
}

// Enqueue creates id's outbox entry unless one exists. A dedupe put of a
// payload with an archived marker is not queued again: one read of the
// marker instead of a write and a later archive-tier check.
func (q Queue) Enqueue(ctx context.Context, id core.ContentID, deduplicated bool) error {
	if deduplicated {
		archived, err := q.Store.IsArchived(ctx, id)
		if err != nil {
			return err
		}
		if archived {
			return nil
		}
	}
	now := q.Now
	if now == nil {
		now = time.Now
	}
	return q.Store.EnqueueArchive(ctx, id, core.ArchiveEntry{QueuedMS: now().UnixMilli()})
}

// Sync returns the pin path's core.ArchiveSync: it copies every id to the
// archive tier, at most concurrency at a time, and fails unless all of
// them are confirmed there. Confirmed payloads get their archived marker
// when store is not nil; outbox entries are left for the archiver, which
// settles them on its next drain.
func Sync(copier Copier, store core.ArchiveQueueStore, metrics *Metrics, concurrency int) core.ArchiveSync {
	if concurrency <= 0 {
		concurrency = 1
	}
	return func(ctx context.Context, ids []core.ContentID) error {
		var (
			wait     sync.WaitGroup
			mu       sync.Mutex
			firstErr error
		)
		slots := make(chan struct{}, concurrency)
		for _, id := range ids {
			slots <- struct{}{}
			wait.Add(1)
			go func() {
				defer wait.Done()
				defer func() { <-slots }()
				var err error
				if metrics != nil {
					_, err = metrics.copyOn(ctx, pathSync, copier, id)
				} else {
					_, err = copier.Copy(ctx, id)
				}
				if err == nil && store != nil {
					err = store.MarkArchived(ctx, id, core.ArchivedMarker{ArchivedMS: time.Now().UnixMilli()})
				}
				if err != nil {
					mu.Lock()
					if firstErr == nil {
						firstErr = fmt.Errorf("archive %s: %w", core.MintRef(id), err)
					}
					mu.Unlock()
				}
			}()
		}
		wait.Wait()
		return firstErr
	}
}

var _ core.ArchiveQueue = Queue{}
