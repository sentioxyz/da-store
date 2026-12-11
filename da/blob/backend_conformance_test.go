package blob_test

import (
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/fsouza/fake-gcs-server/fakestorage"
	"github.com/sentioxyz/da-store/da/blob"
	fsblob "github.com/sentioxyz/da-store/da/blob/fs"
	gcsblob "github.com/sentioxyz/da-store/da/blob/gcs"
	memblob "github.com/sentioxyz/da-store/da/blob/mem"
	s3blob "github.com/sentioxyz/da-store/da/blob/s3"
	"github.com/sentioxyz/da-store/da/internal/s3test"
)

func TestBackendConformance(t *testing.T) {
	tests := map[string]func(*testing.T) blob.Backend{
		"mem": func(*testing.T) blob.Backend { return memblob.New() },
		"fs": func(t *testing.T) blob.Backend {
			backend, err := fsblob.New(t.TempDir())
			if err != nil {
				t.Fatalf("fs.New() error = %v", err)
			}
			return backend
		},
		"gcs": func(t *testing.T) blob.Backend {
			server, err := fakestorage.NewServerWithOptions(fakestorage.Options{NoListener: true})
			if err != nil {
				t.Fatalf("fake GCS: %v", err)
			}
			t.Cleanup(server.Stop)
			const bucket = "payload"
			server.CreateBucket(bucket)
			client := server.Client()
			t.Cleanup(func() { _ = client.Close() })
			backend, err := gcsblob.New(client, bucket)
			if err != nil {
				t.Fatalf("gcs.New() error = %v", err)
			}
			return backend
		},
		"s3-fake":        func(t *testing.T) blob.Backend { return newS3Backend(t, s3test.NewFakeEnv(t, false)) },
		"s3-fake-locked": func(t *testing.T) blob.Backend { return newS3Backend(t, s3test.NewFakeEnv(t, true)) },
		"s3-real":        func(t *testing.T) blob.Backend { return newS3Backend(t, s3test.Real(t)) },
	}

	for name, newBackend := range tests {
		t.Run(name, func(t *testing.T) {
			t.Run("commit controls visibility", func(t *testing.T) {
				testCommitControlsVisibility(t, newBackend(t))
			})
			t.Run("abort leaves no object", func(t *testing.T) {
				testAbortLeavesNoObject(t, newBackend(t))
			})
			t.Run("range reads", func(t *testing.T) {
				testRangeReads(t, newBackend(t))
			})
			t.Run("concurrent create converges", func(t *testing.T) {
				testConcurrentCreateConverges(t, newBackend(t))
			})
			t.Run("open reports size in one call", func(t *testing.T) {
				testOpen(t, newBackend(t))
			})
		})
	}
}

func testCommitControlsVisibility(t *testing.T, backend blob.Backend) {
	t.Helper()
	ctx := context.Background()
	payload := []byte("not-visible-before-commit")
	id := blob.ID{Hash: sha256.Sum256(payload), Length: uint64(len(payload))}

	w, err := backend.NewWriter(ctx, id)
	if err != nil {
		t.Fatalf("NewWriter() error = %v", err)
	}
	if _, err := w.Write(payload); err != nil {
		t.Fatalf("Write() error = %v", err)
	}
	info, err := backend.Stat(ctx, id)
	if err != nil {
		t.Fatalf("Stat() before commit error = %v", err)
	}
	if info.Exists {
		t.Fatal("object became visible before Commit")
	}

	if err := w.Commit(ctx); err != nil {
		t.Fatalf("Commit() error = %v", err)
	}
	info, err = backend.Stat(ctx, id)
	if err != nil {
		t.Fatalf("Stat() after commit error = %v", err)
	}
	if !info.Exists || info.Size != int64(len(payload)) {
		t.Fatalf("Stat() after commit = %+v", info)
	}
}

func testAbortLeavesNoObject(t *testing.T, backend blob.Backend) {
	t.Helper()
	ctx := context.Background()
	payload := []byte("aborted")
	id := blob.ID{Hash: sha256.Sum256(payload), Length: uint64(len(payload))}
	w, err := backend.NewWriter(ctx, id)
	if err != nil {
		t.Fatalf("NewWriter() error = %v", err)
	}
	if _, err := w.Write(payload); err != nil {
		t.Fatalf("Write() error = %v", err)
	}
	w.Abort()
	info, err := backend.Stat(ctx, id)
	if err != nil {
		t.Fatalf("Stat() error = %v", err)
	}
	if info.Exists {
		t.Fatal("aborted object is visible")
	}
}

func testRangeReads(t *testing.T, backend blob.Backend) {
	t.Helper()
	ctx := context.Background()
	payload := []byte("0123456789")
	id := blob.ID{Hash: sha256.Sum256(payload), Length: uint64(len(payload))}
	w, err := backend.NewWriter(ctx, id)
	if err != nil {
		t.Fatalf("NewWriter() error = %v", err)
	}
	if _, err := w.Write(payload); err != nil {
		t.Fatalf("Write() error = %v", err)
	}
	if err := w.Commit(ctx); err != nil {
		t.Fatalf("Commit() error = %v", err)
	}

	for name, tc := range map[string]struct {
		offset int64
		length int64
		want   string
	}{
		"bounded": {offset: 3, length: 4, want: "3456"},
		"to EOF":  {offset: 7, length: -1, want: "789"},
	} {
		t.Run(name, func(t *testing.T) {
			r, err := backend.NewRangeReader(ctx, id, tc.offset, tc.length)
			if err != nil {
				t.Fatalf("NewRangeReader() error = %v", err)
			}
			defer r.Close()
			got, err := io.ReadAll(r)
			if err != nil {
				t.Fatalf("ReadAll() error = %v", err)
			}
			if string(got) != tc.want {
				t.Fatalf("range bytes = %q, want %q", got, tc.want)
			}
		})
	}
}

func testConcurrentCreateConverges(t *testing.T, backend blob.Backend) {
	t.Helper()
	ctx := context.Background()
	payload := []byte("same immutable payload")
	id := blob.ID{Hash: sha256.Sum256(payload), Length: uint64(len(payload))}

	const writers = 8
	start := make(chan struct{})
	var successes atomic.Int32
	errCh := make(chan error, writers)
	var wg sync.WaitGroup
	for range writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			w, err := backend.NewWriter(ctx, id)
			if err != nil {
				errCh <- err
				return
			}
			if _, err := w.Write(payload); err != nil {
				errCh <- err
				return
			}
			<-start
			err = w.Commit(ctx)
			switch {
			case err == nil:
				successes.Add(1)
			case errors.Is(err, blob.ErrAlreadyExists):
			default:
				errCh <- err
			}
		}()
	}
	close(start)
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Errorf("concurrent writer error = %v", err)
	}
	if got := successes.Load(); got != 1 {
		t.Fatalf("successful commits = %d, want 1", got)
	}
}

// testOpen checks blob.Open, which production backends serve with one
// round trip (blob.Opener) and the others with Stat + NewRangeReader.
func testOpen(t *testing.T, backend blob.Backend) {
	t.Helper()
	ctx := context.Background()
	payload := []byte("0123456789")
	id := blob.ID{Hash: sha256.Sum256(payload), Length: uint64(len(payload))}

	reader, info, err := blob.Open(ctx, backend, id, 0, -1)
	if err != nil || reader != nil || info.Exists {
		t.Fatalf("Open(missing) = reader %v, %+v, %v; want nil reader, absent, nil error", reader != nil, info, err)
	}

	w, err := backend.NewWriter(ctx, id)
	if err != nil {
		t.Fatalf("NewWriter() error = %v", err)
	}
	if _, err := w.Write(payload); err != nil {
		t.Fatalf("Write() error = %v", err)
	}
	if err := w.Commit(ctx); err != nil {
		t.Fatalf("Commit() error = %v", err)
	}

	for name, tc := range map[string]struct {
		offset int64
		length int64
		want   string
	}{
		"whole":         {offset: 0, length: -1, want: "0123456789"},
		"whole bounded": {offset: 0, length: 10, want: "0123456789"},
		"bounded":       {offset: 3, length: 4, want: "3456"},
		"to EOF":        {offset: 7, length: -1, want: "789"},
	} {
		t.Run(name, func(t *testing.T) {
			reader, info, err := blob.Open(ctx, backend, id, tc.offset, tc.length)
			if err != nil {
				t.Fatalf("Open() error = %v", err)
			}
			defer reader.Close()
			if !info.Exists || info.Size != int64(len(payload)) {
				t.Fatalf("Open() info = %+v, want exists with size %d", info, len(payload))
			}
			got, err := io.ReadAll(reader)
			if err != nil {
				t.Fatalf("ReadAll() error = %v", err)
			}
			if string(got) != tc.want {
				t.Fatalf("range bytes = %q, want %q", got, tc.want)
			}
		})
	}
}

// newS3Backend isolates each case under a fresh key prefix: objects in a
// locked bucket can never be removed.
func newS3Backend(t *testing.T, env *s3test.Env) blob.Backend {
	t.Helper()
	backend, err := s3blob.New(env.Client, env.PayloadBucket, s3blob.WithKeyPrefix(s3test.Prefix(t)))
	if err != nil {
		t.Fatalf("s3.New() error = %v", err)
	}
	return backend
}
