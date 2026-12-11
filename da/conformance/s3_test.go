package conformance

import (
	"testing"

	"github.com/sentioxyz/da-store/da/blob"
	"github.com/sentioxyz/da-store/da/blob/faultinject"
	blobs3 "github.com/sentioxyz/da-store/da/blob/s3"
	"github.com/sentioxyz/da-store/da/core"
	ctls3 "github.com/sentioxyz/da-store/da/ctl/s3"
	"github.com/sentioxyz/da-store/da/internal/s3test"
)

// s3Environments runs fn against the in-process fake (unlocked and locked)
// and, when DA_S3_TEST_ENDPOINT is set, a real endpoint (MinIO or R2).
func s3Environments(t *testing.T, fn func(t *testing.T, env *s3test.Env)) {
	t.Run("fake", func(t *testing.T) { fn(t, s3test.NewFakeEnv(t, false)) })
	t.Run("fake-locked", func(t *testing.T) { fn(t, s3test.NewFakeEnv(t, true)) })
	t.Run("real", func(t *testing.T) { fn(t, s3test.Real(t)) })
}

// s3Factories returns backend and pin-store constructors sharing one fresh
// key prefix, so replicas of one test see the same objects and no two
// tests do.
func s3Factories(env *s3test.Env, prefix string) (func(*testing.T) blob.Backend, func(*testing.T) core.PinStore) {
	newBackend := func(t *testing.T) blob.Backend {
		backend, err := blobs3.New(env.Client, env.PayloadBucket, blobs3.WithKeyPrefix(prefix))
		if err != nil {
			t.Fatal(err)
		}
		return backend
	}
	newPins := func(t *testing.T) core.PinStore {
		pins, err := ctls3.New(env.Client, env.ControlBucket, ctls3.WithKeyPrefix(prefix))
		if err != nil {
			t.Fatal(err)
		}
		return pins
	}
	return newBackend, newPins
}

func TestS3Backend(t *testing.T) {
	s3Environments(t, func(t *testing.T, env *s3test.Env) {
		newBackend, newPins := s3Factories(env, s3test.Prefix(t))
		faults := faultinject.New(newBackend(t), faultinject.Config{})
		connection, cleanup := startServer(t, faults, newPins(t))
		defer cleanup()
		Run(t, connection)
		RunFaultCases(t, connection, faults)
	})
}

func TestS3MultiReplica(t *testing.T) {
	s3Environments(t, func(t *testing.T, env *s3test.Env) {
		newBackend, newPins := s3Factories(env, s3test.Prefix(t))
		connections, pins := startSharedServers(t, newBackend, newPins)
		runMultiReplica(t, connections, pins)
	})
}
