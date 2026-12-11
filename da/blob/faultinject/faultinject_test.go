package faultinject

import (
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"testing"

	"github.com/sentioxyz/da-store/da/blob"
	"github.com/sentioxyz/da-store/da/blob/mem"
)

func TestReadFaultAndStatMissingRepair(t *testing.T) {
	ctx := context.Background()
	inner := mem.New()
	payload := []byte("0123456789")
	id := blob.ID{Hash: sha256.Sum256(payload), Length: uint64(len(payload))}
	seed, err := inner.NewWriter(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := seed.Write(payload); err != nil {
		t.Fatal(err)
	}
	if err := seed.Commit(ctx); err != nil {
		t.Fatal(err)
	}

	backend := New(inner, Config{ReadFaultAfter: map[blob.ID]int64{id: 4}})
	reader, err := backend.NewRangeReader(ctx, id, 0, int64(len(payload)))
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(reader)
	reader.Close()
	if !errors.Is(err, ErrInjectedRead) || string(got) != "0123" {
		t.Fatalf("fault read = %q, %v", got, err)
	}

	backend.SetStatMissing(id, true)
	if info, err := backend.Stat(ctx, id); err != nil || info.Exists {
		t.Fatalf("injected Stat = %+v, %v", info, err)
	}
	repair, err := backend.NewWriter(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repair.Write(payload); err != nil {
		t.Fatal(err)
	}
	if err := repair.Commit(ctx); !errors.Is(err, blob.ErrAlreadyExists) {
		t.Fatalf("repair Commit = %v, want existing immutable object", err)
	}
	if info, err := backend.Stat(ctx, id); err != nil || !info.Exists {
		t.Fatalf("repaired Stat = %+v, %v", info, err)
	}
}
