package conformance

import (
	"testing"
	"time"

	"github.com/sentioxyz/da-store/da/blob/cache"
	"github.com/sentioxyz/da-store/da/blob/mem"
)

// TestCachedBackend runs the black-box suite with the read cache in front of
// the backend: the cache must not change any contract outcome. Fault cases
// are left out on purpose, since a cached object hides backend faults.
func TestCachedBackend(t *testing.T) {
	backend, err := cache.New(mem.New(), cache.Config{MaxBytes: 1 << 10, MaxObjectBytes: 128, FillTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	connection, cleanup := startServer(t, backend, nil)
	defer cleanup()
	Run(t, connection)
}
