package snapshot

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/sentioxyz/da-store/da/archive"
	ctls3 "github.com/sentioxyz/da-store/da/ctl/s3"
	"github.com/sentioxyz/da-store/da/internal/s3test"
)

type fixture struct {
	env    *s3test.Env
	store  *ctls3.Store
	prefix string
	bucket *Bucket
	lease  *fakeLease
	snap   *Snapshotter
	now    time.Time
}

type fakeLease struct{ err error }

func (l *fakeLease) HoldLease(context.Context) error { return l.err }

func newFixture(t *testing.T) *fixture {
	t.Helper()
	f := &fixture{env: s3test.NewFakeEnv(t, false), prefix: s3test.Prefix(t), lease: &fakeLease{}, now: time.UnixMilli(1_700_000_000_000)}
	f.store = f.newStore(t, f.prefix)
	var err error
	if f.bucket, err = NewBucket(f.env.Client, "archive-control", ""); err != nil {
		t.Fatal(err)
	}
	if f.snap, err = New(Config{Source: f.store, Bucket: f.bucket, Lease: f.lease, Interval: 5 * time.Minute, Concurrency: 4}); err != nil {
		t.Fatal(err)
	}
	f.snap.now = func() time.Time { return f.now }
	return f
}

func (f *fixture) newStore(t *testing.T, prefix string) *ctls3.Store {
	t.Helper()
	store, err := ctls3.New(f.env.Client, f.env.ControlBucket, ctls3.WithKeyPrefix(prefix))
	if err != nil {
		t.Fatal(err)
	}
	return store
}

func (f *fixture) putRaw(t *testing.T, name, body string) {
	t.Helper()
	if _, err := f.env.Client.PutObject(context.Background(), &s3.PutObjectInput{
		Bucket: aws.String(f.env.ControlBucket), Key: aws.String(f.prefix + name), Body: strings.NewReader(body),
	}); err != nil {
		t.Fatal(err)
	}
}

func (f *fixture) decode(t *testing.T, name string) []Record {
	t.Helper()
	file, err := f.bucket.Read(context.Background(), name)
	if err != nil {
		t.Fatal(err)
	}
	_, records, err := Decode(file)
	if err != nil {
		t.Fatal(err)
	}
	return records
}

func usageName(n int) string { return fmt.Sprintf("usage/%d", n) }

func dump(t *testing.T, store *ctls3.Store) map[string]string {
	t.Helper()
	got := map[string]string{}
	if err := store.DumpRecords(context.Background(), "", 4, func(name string, body []byte) error {
		got[name] = string(body)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return got
}

func TestSnapshotRestoresRecordsAsStored(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	object := "obj/" + strings.Repeat("ab", 32) + ":7"
	// A field this version does not know, and a number beyond float64.
	f.putRaw(t, object, `{"owner":3,"last_put_ms":9,"future_field":{"n":18446744073709551615}}`)
	// More than one list page.
	for n := range 1001 {
		f.putRaw(t, usageName(n), fmt.Sprintf(`{"indexer_id":%d,"stored_bytes":1}`, n))
	}
	// Left out: rebuilt records, a junk name and a damaged body.
	f.putRaw(t, "gc/sweeper", `{"holder":"x"}`)
	f.putRaw(t, "arc/lease", `{"holder":"x"}`)
	f.putRaw(t, "arcq/"+strings.Repeat("ab", 32)+":7", `{"queued_ms":1}`)
	f.putRaw(t, "usage/junk", `{}`)
	f.putRaw(t, "usage/5000", `{"indexer_id":`)

	info, err := f.snap.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if info.Records != 1002 || info.Name != "snap/1700000000000-1002.jsonl.gz" {
		t.Fatalf("info = %+v", info)
	}
	records := f.decode(t, info.Name)

	target := f.newStore(t, s3test.Prefix(t))
	report, err := Restore(ctx, target, records, 8, false)
	if err != nil || report != (RestoreReport{Missing: 1002}) || len(dump(t, target)) != 0 {
		t.Fatalf("dry run = %+v, %v; %d records written", report, err, len(dump(t, target)))
	}
	if report, err = Restore(ctx, target, records, 8, true); err != nil || report != (RestoreReport{Missing: 1002, Created: 1002}) {
		t.Fatalf("restore = %+v, %v", report, err)
	}
	want := dump(t, f.store)
	got := dump(t, target)
	if len(got) != 1002 {
		t.Fatalf("restored %d records", len(got))
	}
	for name, body := range got {
		if body != want[name] {
			t.Fatalf("%s restored as %s, was %s", name, body, want[name])
		}
	}
	if report, err = Restore(ctx, target, records, 8, true); err != nil || report != (RestoreReport{Kept: 1002}) {
		t.Fatalf("second restore = %+v, %v; want a no-op", report, err)
	}
}

func TestRestoreKeepsSurvivingRecords(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	f.putRaw(t, usageName(1), `{"indexer_id":1,"stored_bytes":10}`)
	f.putRaw(t, usageName(2), `{"indexer_id":2,"stored_bytes":10}`)
	info, err := f.snap.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	target := f.newStore(t, s3test.Prefix(t))
	newer := `{"indexer_id":1,"stored_bytes":99}`
	if created, err := target.CreateRecord(ctx, usageName(1), []byte(newer)); err != nil || !created {
		t.Fatalf("seed = %t, %v", created, err)
	}
	report, err := Restore(ctx, target, f.decode(t, info.Name), 1, true)
	if err != nil || report != (RestoreReport{Missing: 1, Kept: 1, Created: 1}) {
		t.Fatalf("restore = %+v, %v", report, err)
	}
	if got := dump(t, target)[usageName(1)]; got != newer {
		t.Fatalf("surviving record overwritten with %s", got)
	}
}

func TestDecodeRefusesDamagedFiles(t *testing.T) {
	encode := func(lines ...string) []byte {
		var out bytes.Buffer
		zip := gzip.NewWriter(&out)
		_, _ = io.WriteString(zip, strings.Join(lines, "\n")+"\n")
		_ = zip.Close()
		return out.Bytes()
	}
	encoder, err := newEncoder(5)
	if err != nil {
		t.Fatal(err)
	}
	for n := range 50 {
		if err := encoder.add(usageName(n), []byte(`{"a":1}`)); err != nil {
			t.Fatal(err)
		}
	}
	file, err := encoder.finish()
	if err != nil {
		t.Fatal(err)
	}
	if created, records, err := Decode(file); err != nil || created != 5 || len(records) != 50 {
		t.Fatalf("intact file: %d, %d records, %v", created, len(records), err)
	}
	zip, _ := gzip.NewReader(bytes.NewReader(file))
	plain, _ := io.ReadAll(zip)
	lines := strings.Split(strings.TrimSuffix(string(plain), "\n"), "\n")
	head, end := lines[0], lines[len(lines)-1]
	flipped := bytes.Clone(file)
	flipped[len(flipped)/2] ^= 1
	changed := append([]string(nil), lines...)
	changed[3] = strings.Replace(changed[3], `"a":1`, `"a":2`, 1)
	for name, damaged := range map[string][]byte{
		"empty":           nil,
		"truncated gzip":  file[:len(file)-20],
		"flipped bit":     flipped,
		"no trailer":      encode(lines[:len(lines)-1]...),
		"line dropped":    encode(append(append([]string{}, lines[:5]...), lines[6:]...)...),
		"record changed":  encode(changed...),
		"data after end":  encode(append(append([]string{}, lines...), lines[1])...),
		"unknown format":  encode(`{"format":"other/v1"}`, end),
		"foreign name":    encode(head, `{"name":"arc/lease","body":{}}`, end),
		"duplicate":       encode(head, lines[1], lines[1], end),
		"null body":       encode(head, `{"name":"usage/1","body":null}`, end),
		"not JSON inside": encode(head, "garbage", end),
	} {
		if _, records, err := Decode(damaged); !errors.Is(err, ErrInvalid) || records != nil {
			t.Errorf("%s: %d records, err = %v; want ErrInvalid", name, len(records), err)
		}
	}
}

func TestLatestRefusesASnapshotTakenAfterALoss(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	if _, err := f.bucket.Latest(ctx); err == nil {
		t.Fatal("Latest of an empty bucket succeeded")
	}
	f.putRaw(t, usageName(1), `{}`)
	f.putRaw(t, usageName(2), `{}`)
	full, err := f.snap.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := f.bucket.Latest(ctx); err != nil || got != full {
		t.Fatalf("Latest = %+v, %v; want %+v", got, err, full)
	}
	// The control bucket is emptied while da-store keeps snapshotting.
	f.snap.cfg.Source = f.newStore(t, s3test.Prefix(t))
	f.now = f.now.Add(5 * time.Minute)
	if _, err := f.snap.Snapshot(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := f.bucket.Latest(ctx); err == nil || !strings.Contains(err.Error(), full.Name) {
		t.Fatalf("Latest after the loss: err = %v; want a refusal naming %s", err, full.Name)
	}
}

func TestOnlyTheLeaseHolderSnapshotsOnSchedule(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t)
	count := func() int {
		infos, err := f.bucket.List(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return len(infos)
	}
	step := func(name string, advance time.Duration, want int) {
		t.Helper()
		f.now = f.now.Add(advance)
		if err := f.snap.tick(ctx); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if got := count(); got != want {
			t.Fatalf("%s: %d snapshots, want %d", name, got, want)
		}
	}
	f.lease.err = archive.ErrNotHolder
	step("not the holder", time.Minute, 0)
	f.lease.err = nil
	step("takeover", time.Minute, 1)
	step("not due", time.Minute, 1)
	step("due", 4*time.Minute, 2)

	// A failed snapshot is retried at the next tick, not after Interval.
	source := f.snap.cfg.Source
	f.snap.cfg.Source = failingSource{}
	f.now = f.now.Add(5 * time.Minute)
	if err := f.snap.tick(ctx); !errors.Is(err, errSource) {
		t.Fatalf("err = %v", err)
	}
	f.snap.cfg.Source = source
	step("retry", time.Minute, 3)
}

var errSource = errors.New("control store down")

type failingSource struct{}

func (failingSource) DumpRecords(context.Context, string, int, func(string, []byte) error) error {
	return errSource
}
