package fallback

import (
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"sync/atomic"
	"testing"

	"github.com/sentioxyz/da-store/da/blob"
	blobmem "github.com/sentioxyz/da-store/da/blob/mem"
)

type countingBackend struct {
	blob.Backend
	calls atomic.Int64
}

func (b *countingBackend) Stat(ctx context.Context, id blob.ID) (blob.Info, error) {
	b.calls.Add(1)
	return b.Backend.Stat(ctx, id)
}

func (b *countingBackend) NewRangeReader(ctx context.Context, id blob.ID, offset, length int64) (io.ReadCloser, error) {
	b.calls.Add(1)
	return b.Backend.NewRangeReader(ctx, id, offset, length)
}

func (b *countingBackend) NewWriter(ctx context.Context, id blob.ID) (blob.Writer, error) {
	b.calls.Add(1)
	return b.Backend.NewWriter(ctx, id)
}

func store(t *testing.T, backend blob.Backend, data []byte) blob.ID {
	t.Helper()
	id := blob.ID{Hash: sha256.Sum256(data), Length: uint64(len(data))}
	writer, err := backend.NewWriter(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := writer.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := writer.Commit(context.Background()); err != nil {
		t.Fatal(err)
	}
	return id
}

func read(t *testing.T, backend blob.Backend, id blob.ID) string {
	t.Helper()
	reader, err := backend.NewRangeReader(context.Background(), id, 0, -1)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	data, err := io.ReadAll(reader)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

func TestPrimaryHitNeverTouchesTheArchive(t *testing.T) {
	primary := blobmem.New()
	archive := &countingBackend{Backend: blobmem.New()}
	backend, err := New(primary, archive, nil)
	if err != nil {
		t.Fatal(err)
	}
	id := store(t, primary, []byte("hot"))
	if info, err := backend.Stat(context.Background(), id); err != nil || !info.Exists {
		t.Fatalf("Stat = %+v, %v", info, err)
	}
	if got := read(t, backend, id); got != "hot" {
		t.Fatalf("read %q", got)
	}
	if n := archive.calls.Load(); n != 0 {
		t.Fatalf("archive called %d times on primary hits", n)
	}
}

func TestPrimaryMissFallsThrough(t *testing.T) {
	primary := blobmem.New()
	archive := blobmem.New()
	backend, err := New(primary, archive, nil)
	if err != nil {
		t.Fatal(err)
	}
	id := store(t, archive, []byte("cold"))
	if info, err := backend.Stat(context.Background(), id); err != nil || !info.Exists || info.Size != 4 {
		t.Fatalf("Stat = %+v, %v", info, err)
	}
	if got := read(t, backend, id); got != "cold" {
		t.Fatalf("read %q", got)
	}
	missing := blob.ID{Hash: [32]byte{1}, Length: 1}
	if info, err := backend.Stat(context.Background(), missing); err != nil || info.Exists {
		t.Fatalf("Stat of an object in neither tier = %+v, %v", info, err)
	}
	if _, err := backend.NewRangeReader(context.Background(), missing, 0, -1); err == nil {
		t.Fatal("reading an object in neither tier succeeded")
	}
}

func TestWritesGoToThePrimaryOnly(t *testing.T) {
	primary := blobmem.New()
	archive := &countingBackend{Backend: blobmem.New()}
	backend, err := New(primary, archive, nil)
	if err != nil {
		t.Fatal(err)
	}
	id := store(t, backend, []byte("new"))
	if info, _ := primary.Stat(context.Background(), id); !info.Exists {
		t.Fatal("write did not reach the primary")
	}
	if n := archive.calls.Load(); n != 0 {
		t.Fatalf("archive called %d times by a write", n)
	}
}

type failingBackend struct{ blob.Backend }

var errPrimary = errors.New("primary down")

func (failingBackend) Stat(context.Context, blob.ID) (blob.Info, error) {
	return blob.Info{}, errPrimary
}

func TestPrimaryErrorsDoNotFallThrough(t *testing.T) {
	archive := &countingBackend{Backend: blobmem.New()}
	backend, err := New(failingBackend{blobmem.New()}, archive, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := backend.Stat(context.Background(), blob.ID{Length: 1}); !errors.Is(err, errPrimary) {
		t.Fatalf("Stat err = %v, want the primary's error", err)
	}
	if n := archive.calls.Load(); n != 0 {
		t.Fatal("a primary error fell through to the archive")
	}
}
