package main

import (
	"context"
	"io"
	"log"
	"strings"
	"testing"
	"time"
)

func archiveTestConfig() config {
	cfg := defaultConfig()
	cfg.StorageBackend = backendS3
	cfg.S3Endpoint = "http://127.0.0.1:9000"
	cfg.S3AccessKeyID, cfg.S3SecretAccessKey = "k", "s"
	cfg.PayloadBucket, cfg.ControlBucket = "payload", "control"
	cfg.Archive = archiveOn
	cfg.ArchiveS3Endpoint = "https://account.r2.cloudflarestorage.com"
	cfg.ArchiveAccessKeyID, cfg.ArchiveSecretKey = "ak", "as"
	cfg.ArchivePayloadBucket = "payload"
	cfg.ArchiveControlBucket = "control"
	return cfg
}

func TestArchiveConfigValidation(t *testing.T) {
	if err := archiveTestConfig().validate(); err != nil {
		t.Fatalf("valid archive config rejected: %v", err)
	}
	tests := []struct {
		name   string
		mutate func(*config)
		want   string
	}{
		{"unknown mode", func(c *config) { c.Archive = "yes" }, "--archive must be"},
		{"fallback without archive", func(c *config) { c.Archive = archiveOff; c.ArchiveReadFallback = true }, "--archive-read-fallback needs --archive=on"},
		{"gcs backend", func(c *config) { c.StorageBackend = backendGCS }, "needs --storage-backend=s3"},
		{"no archive bucket", func(c *config) { c.ArchivePayloadBucket = "" }, "--archive-payload-bucket"},
		{"same bucket and endpoint", func(c *config) { c.ArchiveS3Endpoint = c.S3Endpoint }, "must not be the primary payload bucket"},
		{"no archive control bucket", func(c *config) { c.ArchiveControlBucket = "" }, "--archive-control-bucket"},
		{"snapshots in the locked bucket", func(c *config) { c.ArchiveControlBucket = c.ArchivePayloadBucket }, "must be different buckets"},
		{"snapshots in the primary control bucket", func(c *config) { c.ArchiveS3Endpoint = c.S3Endpoint; c.ArchivePayloadBucket = "other" }, "must not be the primary control bucket"},
		{"zero snapshot interval", func(c *config) { c.ArchiveSnapshotEvery = 0 }, "--archive-control-snapshot-interval"},
		{"no archive credentials", func(c *config) { c.ArchiveSecretKey = "" }, "archive tier"},
		{"plaintext archive", func(c *config) { c.ArchiveS3Endpoint = "http://r2.example" }, "archive tier"},
		{"zero concurrency", func(c *config) { c.ArchiveConcurrency = 0 }, "--archive-concurrency"},
		{"short lease", func(c *config) { c.ArchiveLease = time.Millisecond }, "--archive-lease"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			cfg := archiveTestConfig()
			test.mutate(&cfg)
			err := cfg.validate()
			if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("validate() = %v, want an error containing %q", err, test.want)
			}
		})
	}
}

func TestS3AllowHTTPAcceptsAClusterEndpoint(t *testing.T) {
	cfg := archiveTestConfig()
	cfg.Archive = archiveOff
	cfg.S3Endpoint = "http://rustfs-svc.rustfs:9000"
	if err := cfg.validate(); err == nil {
		t.Fatal("a non-loopback plaintext endpoint was accepted without --s3-allow-http")
	}
	cfg.S3AllowHTTP = true
	if err := cfg.validate(); err != nil {
		t.Fatalf("--s3-allow-http endpoint rejected: %v", err)
	}
}

func TestArchiveConfigFromEnvironmentAndFlags(t *testing.T) {
	env := map[string]string{
		"DA_STORE_ARCHIVE":                      "on",
		"DA_STORE_ARCHIVE_S3_ENDPOINT":          "https://env.example",
		"DA_STORE_ARCHIVE_S3_ACCESS_KEY_ID":     "env-key",
		"DA_STORE_ARCHIVE_S3_SECRET_ACCESS_KEY": "env-secret",
		"DA_STORE_ARCHIVE_PAYLOAD_BUCKET":       "env-bucket",
		"DA_STORE_ARCHIVE_READ_FALLBACK":        "true",
		"DA_STORE_ARCHIVE_CONCURRENCY":          "3",
		"DA_STORE_S3_ALLOW_HTTP":                "true",

		"DA_STORE_ARCHIVE_CONTROL_BUCKET":            "env-control",
		"DA_STORE_ARCHIVE_CONTROL_SNAPSHOT_INTERVAL": "90s",
	}
	lookup := func(name string) (string, bool) { value, ok := env[name]; return value, ok }
	cfg, err := parseConfig([]string{"--archive-payload-bucket=flag-bucket", "--archive-interval=2s"}, lookup, nil)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Archive != archiveOn || cfg.ArchiveS3Endpoint != "https://env.example" || cfg.ArchiveAccessKeyID != "env-key" ||
		cfg.ArchiveSecretKey != "env-secret" || cfg.ArchivePayloadBucket != "flag-bucket" || !cfg.ArchiveReadFallback ||
		cfg.ArchiveConcurrency != 3 || cfg.ArchiveInterval != 2*time.Second || !cfg.S3AllowHTTP ||
		cfg.ArchiveControlBucket != "env-control" || cfg.ArchiveSnapshotEvery != 90*time.Second {
		t.Fatalf("archive config = %+v, S3AllowHTTP %t", cfg.archiveConfig, cfg.S3AllowHTTP)
	}
}

// TestStartWithArchiveOn starts and stops the two-plane server with the
// archive tier and read fallback on, so the wiring (second S3 client,
// archiver, metric names in one registry) is exercised. Nothing is
// listening on either endpoint; startup makes no object-store request.
func TestStartWithArchiveOn(t *testing.T) {
	cfg := archiveTestConfig()
	cfg.ArchiveReadFallback = true
	cfg.ArchiveInterval = time.Hour
	cfg.DataListenAddr, cfg.ControlListenAddr = "127.0.0.1:0", "127.0.0.1:0"
	cfg.MetricsListenAddr = "127.0.0.1:0"
	running, err := start(context.Background(), cfg, log.New(io.Discard, "", 0))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := running.Shutdown(ctx); err != nil {
		t.Fatalf("shutdown: %v", err)
	}
}
