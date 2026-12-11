package s3_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"io"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/sentioxyz/da-store/da/blob"
	blobs3 "github.com/sentioxyz/da-store/da/blob/s3"
	"github.com/sentioxyz/da-store/da/internal/s3test"
	"github.com/sentioxyz/da-store/da/s3client"
)

// environments runs fn against the in-process fake (unlocked and locked)
// and, when configured, a real endpoint.
func environments(t *testing.T, fn func(t *testing.T, env *s3test.Env)) {
	t.Run("fake", func(t *testing.T) { fn(t, s3test.NewFakeEnv(t, false)) })
	t.Run("fake-locked", func(t *testing.T) { fn(t, s3test.NewFakeEnv(t, true)) })
	t.Run("real", func(t *testing.T) { fn(t, s3test.Real(t)) })
}

func newBackend(t *testing.T, env *s3test.Env, prefix string) *blobs3.Backend {
	t.Helper()
	backend, err := blobs3.New(env.Client, env.PayloadBucket, blobs3.WithKeyPrefix(prefix))
	if err != nil {
		t.Fatal(err)
	}
	return backend
}

func randomPayload(t *testing.T, size int) ([]byte, blob.ID) {
	t.Helper()
	payload := make([]byte, size)
	if _, err := rand.Read(payload); err != nil {
		t.Fatal(err)
	}
	return payload, blob.ID{Hash: sha256.Sum256(payload), Length: uint64(size)}
}

func assertAbsent(t *testing.T, backend blob.Backend, id blob.ID) {
	t.Helper()
	info, err := backend.Stat(context.Background(), id)
	if err != nil || info.Exists {
		t.Fatalf("Stat = %+v, %v; want absent", info, err)
	}
}

func put(t *testing.T, backend blob.Backend, id blob.ID, payload []byte) error {
	t.Helper()
	ctx := context.Background()
	writer, err := backend.NewWriter(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := writer.Write(payload); err != nil {
		writer.Abort()
		t.Fatalf("Write: %v", err)
	}
	return writer.Commit(ctx)
}

// TestAbortAfterFullLengthLeavesNoObject is the D3 invariant: the server
// must not commit an object whose every declared byte the caller wrote but
// did not Commit.
func TestAbortAfterFullLengthLeavesNoObject(t *testing.T) {
	environments(t, func(t *testing.T, env *s3test.Env) {
		prefix := s3test.Prefix(t)
		backend := newBackend(t, env, prefix)
		payload, id := randomPayload(t, 96<<10)
		writer, err := backend.NewWriter(context.Background(), id)
		if err != nil {
			t.Fatal(err)
		}
		for chunk := range slices.Chunk(payload, 16<<10) {
			if _, err := writer.Write(chunk); err != nil {
				t.Fatalf("Write: %v", err)
			}
		}
		key := prefix + blobs3.ObjectName(id)
		if env.Fake != nil {
			want := int64(len(payload) - 1)
			deadline := time.Now().Add(5 * time.Second)
			for env.Fake.InFlight(env.PayloadBucket, key) != want {
				if env.Fake.Has(env.PayloadBucket, key) {
					t.Fatal("object committed before Commit")
				}
				if time.Now().After(deadline) {
					t.Fatalf("server received %d bytes, want %d in flight", env.Fake.InFlight(env.PayloadBucket, key), want)
				}
				time.Sleep(5 * time.Millisecond)
			}
			time.Sleep(50 * time.Millisecond)
			if env.Fake.Has(env.PayloadBucket, key) {
				t.Fatal("object committed before Commit")
			}
		} else {
			time.Sleep(500 * time.Millisecond)
		}
		writer.Abort()
		assertAbsent(t, backend, id)
	})
}

func TestAbortMidwayLeavesNoObject(t *testing.T) {
	environments(t, func(t *testing.T, env *s3test.Env) {
		backend := newBackend(t, env, s3test.Prefix(t))
		payload, id := randomPayload(t, 64<<10)
		writer, err := backend.NewWriter(context.Background(), id)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := writer.Write(payload[:len(payload)/2]); err != nil {
			t.Fatal(err)
		}
		writer.Abort()
		assertAbsent(t, backend, id)
	})
}

func TestWritePastDeclaredLengthIsRejected(t *testing.T) {
	environments(t, func(t *testing.T, env *s3test.Env) {
		backend := newBackend(t, env, s3test.Prefix(t))
		payload, _ := randomPayload(t, 8)
		id := blob.ID{Hash: sha256.Sum256(payload[:4]), Length: 4}
		writer, err := backend.NewWriter(context.Background(), id)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := writer.Write(payload); err == nil {
			t.Fatal("Write past declared length succeeded")
		}
		writer.Abort()
		assertAbsent(t, backend, id)
	})
}

func TestShortCommitFailsAndLeavesNoObject(t *testing.T) {
	environments(t, func(t *testing.T, env *s3test.Env) {
		backend := newBackend(t, env, s3test.Prefix(t))
		payload, id := randomPayload(t, 32)
		writer, err := backend.NewWriter(context.Background(), id)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := writer.Write(payload[:31]); err != nil {
			t.Fatal(err)
		}
		if err := writer.Commit(context.Background()); err == nil || errors.Is(err, blob.ErrAlreadyExists) {
			t.Fatalf("short Commit = %v, want a failure", err)
		}
		assertAbsent(t, backend, id)
	})
}

func TestZeroLengthPayload(t *testing.T) {
	environments(t, func(t *testing.T, env *s3test.Env) {
		backend := newBackend(t, env, s3test.Prefix(t))
		id := blob.ID{Hash: sha256.Sum256(nil), Length: 0}

		aborted, err := backend.NewWriter(context.Background(), id)
		if err != nil {
			t.Fatal(err)
		}
		aborted.Abort()
		assertAbsent(t, backend, id)

		if err := put(t, backend, id, nil); err != nil {
			t.Fatalf("Commit: %v", err)
		}
		info, err := backend.Stat(context.Background(), id)
		if err != nil || !info.Exists || info.Size != 0 {
			t.Fatalf("Stat = %+v, %v", info, err)
		}
		reader, err := backend.NewRangeReader(context.Background(), id, 0, -1)
		if err != nil {
			t.Fatal(err)
		}
		data, err := io.ReadAll(reader)
		_ = reader.Close()
		if err != nil || len(data) != 0 {
			t.Fatalf("read = %q, %v", data, err)
		}
		if err := put(t, backend, id, nil); !errors.Is(err, blob.ErrAlreadyExists) {
			t.Fatalf("replayed Commit = %v, want ErrAlreadyExists", err)
		}
	})
}

// TestReplayIsAlreadyExists covers both collision answers: 412 on an
// unlocked bucket and the Bucket Lock's 409 on a locked one.
func TestReplayIsAlreadyExists(t *testing.T) {
	environments(t, func(t *testing.T, env *s3test.Env) {
		backend := newBackend(t, env, s3test.Prefix(t))
		payload, id := randomPayload(t, 3<<20)
		if err := put(t, backend, id, payload); err != nil {
			t.Fatalf("first Commit: %v", err)
		}
		if err := put(t, backend, id, payload); !errors.Is(err, blob.ErrAlreadyExists) {
			t.Fatalf("replayed Commit = %v, want ErrAlreadyExists", err)
		}
		reader, err := backend.NewRangeReader(context.Background(), id, 1<<20, 10)
		if err != nil {
			t.Fatal(err)
		}
		data, err := io.ReadAll(reader)
		_ = reader.Close()
		if err != nil || !bytes.Equal(data, payload[1<<20:1<<20+10]) {
			t.Fatalf("range read = %x, %v", data, err)
		}
	})
}

func TestConcurrentCreateHasOneWinner(t *testing.T) {
	environments(t, func(t *testing.T, env *s3test.Env) {
		backend := newBackend(t, env, s3test.Prefix(t))
		payload, id := randomPayload(t, 256<<10)
		const writers = 4
		results := make([]error, writers)
		var wait sync.WaitGroup
		for index := range writers {
			wait.Go(func() { results[index] = put(t, backend, id, payload) })
		}
		wait.Wait()
		winners := 0
		for _, err := range results {
			switch {
			case err == nil:
				winners++
			case !errors.Is(err, blob.ErrAlreadyExists):
				t.Fatalf("Commit = %v", err)
			}
		}
		if winners != 1 {
			t.Fatalf("winners = %d, want 1 (results %v)", winners, results)
		}
	})
}

func TestLockedPayloadRefusesDelete(t *testing.T) {
	environments(t, func(t *testing.T, env *s3test.Env) {
		if !env.Locked {
			t.Skip("payload bucket is not locked")
		}
		prefix := s3test.Prefix(t)
		backend := newBackend(t, env, prefix)
		payload, id := randomPayload(t, 64)
		if err := put(t, backend, id, payload); err != nil {
			t.Fatal(err)
		}
		_, err := env.Client.DeleteObject(context.Background(), &s3.DeleteObjectInput{
			Bucket: aws.String(env.PayloadBucket), Key: aws.String(prefix + blobs3.ObjectName(id)),
		})
		if !s3client.IsLocked(err) {
			t.Fatalf("DeleteObject = %v, want ObjectLockedByBucketPolicy", err)
		}
		if info, err := backend.Stat(context.Background(), id); err != nil || !info.Exists {
			t.Fatalf("Stat after refused delete = %+v, %v", info, err)
		}
	})
}
