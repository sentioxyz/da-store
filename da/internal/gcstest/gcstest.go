// Package gcstest provisions temporary real-GCS buckets for integration
// tests gated on the DA_REAL_GCS_PROJECT environment variable.
package gcstest

import (
	"context"
	"fmt"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"cloud.google.com/go/storage"
	"google.golang.org/api/iterator"
)

const (
	// ProjectEnv names the GCP project temporary buckets are created in.
	// Tests calling New skip when it is unset.
	ProjectEnv = "DA_REAL_GCS_PROJECT"
	// LocationEnv overrides the bucket location (default ASIA-NORTHEAST1).
	LocationEnv = "DA_REAL_GCS_LOCATION"

	defaultLocation = "ASIA-NORTHEAST1"
)

var bucketSequence atomic.Uint64

// Env binds a real GCS client to the configured project and location.
type Env struct {
	Client   *storage.Client
	Project  string
	Location string
}

// New skips t unless ProjectEnv is set, then returns an Env whose client
// authenticates via Application Default Credentials.
func New(t *testing.T) *Env {
	t.Helper()
	project := os.Getenv(ProjectEnv)
	if project == "" {
		t.Skipf("set %s to run real-GCS tests", ProjectEnv)
	}
	location := os.Getenv(LocationEnv)
	if location == "" {
		location = defaultLocation
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	client, err := storage.NewClient(ctx)
	if err != nil {
		t.Fatalf("gcstest: new client: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return &Env{Client: client, Project: project, Location: location}
}

// TempBucket creates a uniquely named bucket with production-like settings
// (UBLA on, public access prevention enforced) and registers cleanup that
// deletes every object and then the bucket itself.
func (e *Env) TempBucket(t *testing.T, suffix string) string {
	t.Helper()
	name := fmt.Sprintf("da-store-test-%d-%d-%d-%s",
		time.Now().Unix(), os.Getpid(), bucketSequence.Add(1), suffix)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	bucket := e.Client.Bucket(name)
	err := bucket.Create(ctx, e.Project, &storage.BucketAttrs{
		Location:                 e.Location,
		UniformBucketLevelAccess: storage.UniformBucketLevelAccess{Enabled: true},
		PublicAccessPrevention:   storage.PublicAccessPreventionEnforced,
	})
	if err != nil {
		t.Fatalf("gcstest: create bucket %s: %v", name, err)
	}
	t.Cleanup(func() { destroyBucket(t, bucket, name) })
	return name
}

func destroyBucket(t *testing.T, bucket *storage.BucketHandle, name string) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	objects := bucket.Objects(ctx, nil)
	for {
		attrs, err := objects.Next()
		if err == iterator.Done {
			break
		}
		if err != nil {
			t.Errorf("gcstest: list bucket %s for cleanup: %v (bucket leaked)", name, err)
			return
		}
		if err := bucket.Object(attrs.Name).Delete(ctx); err != nil {
			t.Errorf("gcstest: delete object %s/%s: %v", name, attrs.Name, err)
		}
	}
	if err := bucket.Delete(ctx); err != nil {
		t.Errorf("gcstest: delete bucket %s: %v (bucket leaked)", name, err)
	}
}
