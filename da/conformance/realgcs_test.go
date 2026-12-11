package conformance

import (
	"testing"

	"github.com/sentioxyz/da-store/da/blob/faultinject"
	blobgcs "github.com/sentioxyz/da-store/da/blob/gcs"
	ctlgcs "github.com/sentioxyz/da-store/da/ctl/gcs"
	"github.com/sentioxyz/da-store/da/internal/gcstest"
)

// TestRealGCSConformance runs the full black-box suite against real
// buckets. Skipped unless DA_REAL_GCS_PROJECT is set.
func TestRealGCSConformance(t *testing.T) {
	env := gcstest.New(t)
	backend, err := blobgcs.New(env.Client, env.TempBucket(t, "payload"))
	if err != nil {
		t.Fatal(err)
	}
	pins, err := ctlgcs.New(env.Client, env.TempBucket(t, "control"))
	if err != nil {
		t.Fatal(err)
	}
	faults := faultinject.New(backend, faultinject.Config{})
	connection, cleanup := startServer(t, faults, pins)
	defer cleanup()
	Run(t, connection)
	RunFaultCases(t, connection, faults)
}

// TestRealGCSMultiReplica runs the cross-replica convergence suite against
// real buckets. Skipped unless DA_REAL_GCS_PROJECT is set.
func TestRealGCSMultiReplica(t *testing.T) {
	env := gcstest.New(t)
	connections, pins := startSharedServersWith(t, env.Client,
		env.TempBucket(t, "payload"), env.TempBucket(t, "control"))
	runMultiReplica(t, connections, pins)
}
