package instrument

import (
	"context"
	"crypto/sha256"
	"errors"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/sentioxyz/da-store/da/blob"
	"github.com/sentioxyz/da-store/da/blob/mem"
)

func TestRecordsOperationOutcomes(t *testing.T) {
	registry := prometheus.NewRegistry()
	backend, err := New(mem.New(), registry)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	payload := []byte("measured")
	id := blob.ID{Hash: sha256.Sum256(payload), Length: uint64(len(payload))}

	if _, err := backend.Stat(ctx, id); err != nil {
		t.Fatal(err)
	}
	for attempt := range 2 {
		w, err := backend.NewWriter(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = w.Write(payload)
		err = w.Commit(ctx)
		if attempt == 1 && !errors.Is(err, blob.ErrAlreadyExists) {
			t.Fatalf("second Commit = %v, want ErrAlreadyExists", err)
		}
	}
	reader, _, err := backend.Open(ctx, id, 0, -1)
	if err != nil {
		t.Fatal(err)
	}
	reader.Close()

	for _, labels := range [][2]string{{opStat, outcomeNotFound}, {opCommit, outcomeOK}, {opCommit, outcomeExists}, {opOpen, outcomeOK}} {
		count := testutil.CollectAndCount(backend.duration.WithLabelValues(labels[0], labels[1]).(prometheus.Histogram))
		if count != 1 {
			t.Errorf("series %v count = %d, want 1", labels, count)
		}
	}
	if got := testutil.CollectAndCount(registry, "da_store_blob_op_duration_seconds"); got != 4 {
		t.Fatalf("registered series = %d, want 4", got)
	}
}

func TestIDRoundTrip(t *testing.T) {
	id := blob.ID{Hash: sha256.Sum256([]byte("x")), Length: 1}
	parsed, err := blob.ParseID(id.String())
	if err != nil || parsed != id {
		t.Fatalf("ParseID(%q) = %+v, %v", id.String(), parsed, err)
	}
	for _, bad := range []string{"", "00-1", id.String() + "0x", "Z" + id.String()[1:], id.String()[:64] + "-01"} {
		if _, err := blob.ParseID(bad); err == nil {
			t.Errorf("ParseID(%q) accepted", bad)
		}
	}
}
