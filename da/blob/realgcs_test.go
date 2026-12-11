package blob_test

import (
	"testing"

	gcsblob "github.com/sentioxyz/da-store/da/blob/gcs"
	"github.com/sentioxyz/da-store/da/internal/gcstest"
)

// TestRealGCSBackend runs the backend conformance cases against a real
// bucket. Skipped unless DA_REAL_GCS_PROJECT is set.
func TestRealGCSBackend(t *testing.T) {
	env := gcstest.New(t)
	backend, err := gcsblob.New(env.Client, env.TempBucket(t, "payload"))
	if err != nil {
		t.Fatalf("gcs.New() error = %v", err)
	}
	t.Run("commit controls visibility", func(t *testing.T) {
		testCommitControlsVisibility(t, backend)
	})
	t.Run("abort leaves no object", func(t *testing.T) {
		testAbortLeavesNoObject(t, backend)
	})
	t.Run("range reads", func(t *testing.T) {
		testRangeReads(t, backend)
	})
	t.Run("concurrent create converges", func(t *testing.T) {
		testConcurrentCreateConverges(t, backend)
	})
}
