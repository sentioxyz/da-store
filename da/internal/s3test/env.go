package s3test

import (
	"crypto/rand"
	"encoding/hex"
	"os"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/sentioxyz/da-store/da/s3client"
)

// Environment variables selecting a real S3 endpoint. Tests calling Real
// skip when EndpointEnv is unset.
const (
	EndpointEnv        = "DA_S3_TEST_ENDPOINT"
	RegionEnv          = "DA_S3_TEST_REGION" // default s3client.DefaultRegion
	AccessKeyIDEnv     = "DA_S3_TEST_ACCESS_KEY_ID"
	SecretAccessKeyEnv = "DA_S3_TEST_SECRET_ACCESS_KEY"
	PayloadBucketEnv   = "DA_S3_TEST_PAYLOAD_BUCKET"
	ControlBucketEnv   = "DA_S3_TEST_CONTROL_BUCKET"
	// LockedEnv=1 declares that the payload bucket carries an indefinite
	// R2 Bucket Lock, enabling the lock cases.
	LockedEnv = "DA_S3_TEST_LOCKED"
)

// Env is one S3 endpoint with a payload and a control bucket. Objects are
// never deleted (the payload bucket may be locked), so every test isolates
// itself under a fresh key prefix.
type Env struct {
	Client        *s3.Client
	PayloadBucket string
	ControlBucket string
	// Locked reports an indefinite Bucket Lock on PayloadBucket.
	Locked bool
	// Fake is set for an in-process environment.
	Fake *Fake
}

// Real returns the endpoint named by the environment, skipping t when
// EndpointEnv is unset.
func Real(t testing.TB) *Env {
	t.Helper()
	endpoint := os.Getenv(EndpointEnv)
	if endpoint == "" {
		t.Skipf("%s not set", EndpointEnv)
	}
	env := &Env{
		PayloadBucket: os.Getenv(PayloadBucketEnv),
		ControlBucket: os.Getenv(ControlBucketEnv),
		Locked:        os.Getenv(LockedEnv) == "1",
	}
	if env.PayloadBucket == "" || env.ControlBucket == "" {
		t.Fatalf("%s and %s must be set with %s", PayloadBucketEnv, ControlBucketEnv, EndpointEnv)
	}
	client, err := s3client.New(s3client.Config{
		Endpoint:        endpoint,
		Region:          os.Getenv(RegionEnv),
		AccessKeyID:     os.Getenv(AccessKeyIDEnv),
		SecretAccessKey: os.Getenv(SecretAccessKeyEnv),
		AllowHTTP:       true,
	})
	if err != nil {
		t.Fatalf("s3client.New: %v", err)
	}
	env.Client = client
	return env
}

// NewFakeEnv returns an in-process environment; locked puts a Bucket Lock
// on its payload bucket.
func NewFakeEnv(t testing.TB, locked bool) *Env {
	t.Helper()
	fake := NewFake(t)
	env := &Env{Client: fake.Client(t), PayloadBucket: "payload", ControlBucket: "control", Locked: locked, Fake: fake}
	if locked {
		fake.Lock(env.PayloadBucket)
	}
	return env
}

// Prefix returns a fresh key prefix of the form t/<random>/.
func Prefix(t testing.TB) string {
	t.Helper()
	var random [8]byte
	if _, err := rand.Read(random[:]); err != nil {
		t.Fatal(err)
	}
	return "t/" + hex.EncodeToString(random[:]) + "/"
}
