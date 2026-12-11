package archive_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/sentioxyz/da-store/da/archive"
	"github.com/sentioxyz/da-store/da/blob"
	blobs3 "github.com/sentioxyz/da-store/da/blob/s3"
	"github.com/sentioxyz/da-store/da/core"
	ctlmem "github.com/sentioxyz/da-store/da/ctl/mem"
	"github.com/sentioxyz/da-store/da/internal/s3test"
)

type pair struct {
	env              *s3test.Env
	primary, archive *blobs3.Backend
	queue            *ctlmem.Store
}

func newPair(t *testing.T) *pair {
	t.Helper()
	p := &pair{env: s3test.NewFakeEnv(t, false), queue: ctlmem.New()}
	var err error
	if p.primary, err = blobs3.New(p.env.Client, "primary"); err != nil {
		t.Fatal(err)
	}
	if p.archive, err = blobs3.New(p.env.Client, "archive"); err != nil {
		t.Fatal(err)
	}
	return p
}

// put stores body under the id of data, which differ for a damaged object.
func (p *pair) put(t *testing.T, bucket string, data, body []byte) blob.ID {
	t.Helper()
	id := blob.ID{Hash: sha256.Sum256(data), Length: uint64(len(data))}
	p.putKey(t, bucket, blobs3.ObjectName(id), body)
	return id
}

func (p *pair) putKey(t *testing.T, bucket, key string, body []byte) {
	t.Helper()
	if _, err := p.env.Client.PutObject(context.Background(), &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), Body: bytes.NewReader(body)}); err != nil {
		t.Fatal(err)
	}
}

func (p *pair) config() archive.ReconcileConfig {
	return archive.ReconcileConfig{Primary: p.primary, Archive: p.archive, Queue: p.queue, Backfill: true, Concurrency: 8}
}

func TestReconcileBothWaysAcrossPages(t *testing.T) {
	ctx := context.Background()
	p := newPair(t)
	// 1500 in both, 1100 only in the primary, 1200 only in the archive: each
	// side needs three list pages, interleaved by hash.
	for n := range 3800 {
		data := []byte(fmt.Sprintf("payload %d", n))
		if n < 2600 {
			p.put(t, "primary", data, data)
		}
		if n < 1500 || n >= 2600 {
			p.put(t, "archive", data, data)
		}
	}
	p.putKey(t, "primary", "p/not-a-payload", []byte("junk"))

	dry := p.config()
	dry.Queue, dry.Backfill = nil, false
	want := archive.ReconcileReport{Both: 1500, MissingArchive: 1100, MissingPrimary: 1200}
	puts := p.env.Fake.Puts()
	if report, err := archive.Reconcile(ctx, dry); err != nil || report != want {
		t.Fatalf("dry run = %+v, %v; want %+v", report, err, want)
	}
	if p.env.Fake.Puts() != puts || p.queue.ArchiveQueueLen() != 0 {
		t.Fatal("a dry run wrote something")
	}
	want.Queued, want.Backfilled = 1100, 1200
	if report, err := archive.Reconcile(ctx, p.config()); err != nil || report != want {
		t.Fatalf("reconcile = %+v, %v; want %+v", report, err, want)
	}
	if n := p.queue.ArchiveQueueLen(); n != 1100 {
		t.Fatalf("outbox has %d entries", n)
	}
	want = archive.ReconcileReport{Both: 2700, MissingArchive: 1100, Queued: 1100}
	if report, err := archive.Reconcile(ctx, p.config()); err != nil || report != want {
		t.Fatalf("second reconcile = %+v, %v; want %+v", report, err, want)
	}
}

func TestReconcileReportsDamageAndGoesOn(t *testing.T) {
	p := newPair(t)
	short := p.put(t, "primary", []byte("wrong size"), []byte("x"))
	damaged := p.put(t, "archive", []byte("abcdef"), []byte("ABCDEF"))
	good := p.put(t, "archive", []byte("good"), []byte("good"))
	var mu sync.Mutex
	problems := map[blob.ID]error{}
	cfg := p.config()
	cfg.OnProblem = func(id blob.ID, err error) {
		mu.Lock()
		defer mu.Unlock()
		problems[id] = err
	}
	report, err := archive.Reconcile(context.Background(), cfg)
	if err == nil || report.Problems != 2 || report.Backfilled != 1 || report.Queued != 0 {
		t.Fatalf("report = %+v, %v", report, err)
	}
	if problems[short] == nil || !errors.Is(problems[damaged], archive.ErrVerifyFailed) {
		t.Fatalf("problems = %v", problems)
	}
	if !p.env.Fake.Has("primary", blobs3.ObjectName(good)) || p.env.Fake.Has("primary", blobs3.ObjectName(damaged)) {
		t.Fatal("backfill copied the damaged payload or missed the good one")
	}
}

type failingQueue struct{ core.ArchiveQueueStore }

func (failingQueue) EnqueueArchive(context.Context, core.ContentID, core.ArchiveEntry) error {
	return errors.New("control store down")
}

func TestReconcileFailsWhenItCannotQueue(t *testing.T) {
	p := newPair(t)
	p.put(t, "primary", []byte("a"), []byte("a"))
	cfg := p.config()
	cfg.Queue = failingQueue{}
	if report, err := archive.Reconcile(context.Background(), cfg); err == nil || report.Queued != 0 || report.Problems != 1 {
		t.Fatalf("report = %+v, %v", report, err)
	}
}

func TestReconcileStopsOnAListingError(t *testing.T) {
	p := newPair(t)
	p.put(t, "primary", []byte("a"), []byte("a"))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	// Without this, a failed archive listing would look like an empty one.
	report, err := archive.Reconcile(ctx, p.config())
	if err == nil || !strings.Contains(err.Error(), "stopped early") || report.Queued != 0 {
		t.Fatalf("report = %+v, %v", report, err)
	}
}
