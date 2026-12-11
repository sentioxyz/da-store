package archive

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"strings"
	"sync"
	"time"

	"github.com/sentioxyz/da-store/da/blob"
	blobs3 "github.com/sentioxyz/da-store/da/blob/s3"
	"github.com/sentioxyz/da-store/da/core"
	"golang.org/x/sync/errgroup"
)

// Tier is a payload bucket that can be read, written and listed.
type Tier interface {
	blob.Backend
	// All yields every payload in ascending order of ID.String.
	All(ctx context.Context) iter.Seq2[blobs3.Object, error]
}

// ReconcileConfig configures Reconcile.
type ReconcileConfig struct {
	Primary Tier
	Archive Tier
	// Queue, when set, receives an outbox entry for every payload the
	// archive tier lacks.
	Queue core.ArchiveQueueStore
	// Backfill copies every payload the primary tier lacks from the archive
	// tier.
	Backfill    bool
	Concurrency int
	// OnProblem hears about each payload that could not be handled.
	OnProblem func(id blob.ID, err error)
}

// ReconcileReport counts payloads. Queued and Backfilled stay 0 when their
// action is off.
type ReconcileReport struct {
	Both           int
	MissingArchive int
	MissingPrimary int
	Queued         int
	Backfilled     int
	// Problems are payloads with a wrong stored size, or whose action
	// failed.
	Problems int
}

// Reconcile compares the two tiers' payload listings. It restores the two
// things a lost bucket takes with it: the outbox (payloads that still need
// archiving) and the primary tier's payloads. A payload's problem does not
// stop the others; the error then says how many there were.
func Reconcile(ctx context.Context, cfg ReconcileConfig) (ReconcileReport, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	primary := newCursor(cfg.Primary.All(ctx))
	defer primary.stop()
	archive := newCursor(cfg.Archive.All(ctx))
	defer archive.stop()

	var (
		report ReconcileReport
		mu     sync.Mutex
		group  errgroup.Group
	)
	group.SetLimit(max(cfg.Concurrency, 1))
	problem := func(id blob.ID, err error) {
		mu.Lock()
		defer mu.Unlock()
		report.Problems++
		if cfg.OnProblem != nil {
			cfg.OnProblem(id, err)
		}
	}
	act := func(id blob.ID, done *int, action func() error) {
		group.Go(func() error {
			if err := action(); err != nil {
				problem(id, err)
				return nil
			}
			mu.Lock()
			*done++
			mu.Unlock()
			return nil
		})
	}
	wrongSize := func(tier string, object blobs3.Object) bool {
		if object.Size >= 0 && uint64(object.Size) == object.ID.Length {
			return false
		}
		problem(object.ID, fmt.Errorf("%s object has %d bytes", tier, object.Size))
		return true
	}
	backfill := Copier{Source: cfg.Archive, Dest: cfg.Primary}

	var listErr error
	primary.next()
	archive.next()
	for primary.ok || archive.ok {
		if listErr = errors.Join(primary.err, archive.err, ctx.Err()); listErr != nil {
			break
		}
		order := 0
		switch {
		case !archive.ok:
			order = -1
		case !primary.ok:
			order = 1
		default:
			order = strings.Compare(primary.key, archive.key)
		}
		switch {
		case order == 0:
			report.Both++
			wrongSize("primary", primary.object)
			wrongSize("archive", archive.object)
			primary.next()
			archive.next()
		case order < 0:
			object := primary.object
			report.MissingArchive++
			if !wrongSize("primary", object) && cfg.Queue != nil {
				act(object.ID, &report.Queued, func() error {
					return cfg.Queue.EnqueueArchive(ctx, core.ContentID{Hash: object.ID.Hash, Length: object.ID.Length}, core.ArchiveEntry{QueuedMS: time.Now().UnixMilli()})
				})
			}
			primary.next()
		default:
			object := archive.object
			report.MissingPrimary++
			if !wrongSize("archive", object) && cfg.Backfill {
				act(object.ID, &report.Backfilled, func() error {
					_, err := backfill.Copy(ctx, core.ContentID{Hash: object.ID.Hash, Length: object.ID.Length})
					return err
				})
			}
			archive.next()
		}
	}
	_ = group.Wait()
	if listErr != nil {
		return report, fmt.Errorf("archive: reconcile stopped early: %w", listErr)
	}
	if report.Problems > 0 {
		return report, fmt.Errorf("archive: reconcile found %d problem payloads", report.Problems)
	}
	return report, nil
}

// cursor walks one tier's listing and checks its order, which the merge
// depends on.
type cursor struct {
	pull   func() (blobs3.Object, error, bool)
	stop   func()
	object blobs3.Object
	key    string
	ok     bool
	err    error
}

func newCursor(objects iter.Seq2[blobs3.Object, error]) *cursor {
	c := &cursor{}
	c.pull, c.stop = iter.Pull2(objects)
	return c
}

func (c *cursor) next() {
	previous := c.key
	c.object, c.err, c.ok = c.pull()
	if !c.ok || c.err != nil {
		return
	}
	c.key = c.object.ID.String()
	if c.key <= previous {
		c.err = fmt.Errorf("listing is not sorted: %s after %s", c.key, previous)
	}
}
