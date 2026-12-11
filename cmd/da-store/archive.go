package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/sentioxyz/da-store/da/archive"
	"github.com/sentioxyz/da-store/da/blob"
	"github.com/sentioxyz/da-store/da/blob/fallback"
	"github.com/sentioxyz/da-store/da/blob/instrument"
	blobs3 "github.com/sentioxyz/da-store/da/blob/s3"
	"github.com/sentioxyz/da-store/da/core"
	"github.com/sentioxyz/da-store/da/s3client"
	"github.com/sentioxyz/da-store/da/snapshot"
)

// Archive tier modes selectable with --archive.
const (
	archiveOff = "off"
	archiveOn  = "on"
)

// archiveConfig is the archive tier (tiered-storage design §5): the
// storage backend becomes the primary tier, and every payload is copied to
// an S3 archive bucket (R2) by the archiver.
type archiveConfig struct {
	Archive              string
	ArchiveS3Endpoint    string
	ArchiveS3Region      string
	ArchiveAccessKeyID   string
	ArchiveSecretKey     string
	ArchivePayloadBucket string
	// ArchiveControlBucket receives the control snapshots (snap/).
	ArchiveControlBucket string
	ArchiveSnapshotEvery time.Duration
	ArchiveReadFallback  bool
	ArchiveConcurrency   int
	ArchiveInterval      time.Duration
	ArchiveLease         time.Duration
}

func defaultArchiveConfig() archiveConfig {
	return archiveConfig{
		Archive:            archiveOff,
		ArchiveS3Region:    s3client.DefaultRegion,
		ArchiveConcurrency: 8,
		ArchiveInterval:    5 * time.Second,
		ArchiveLease:       time.Minute,

		ArchiveSnapshotEvery: 5 * time.Minute,
	}
}

func registerArchiveFlags(flags *flag.FlagSet, cfg *archiveConfig) {
	flags.StringVar(&cfg.Archive, "archive", cfg.Archive, "archive tier: off (default) or on; on makes the s3 storage backend the primary tier, queues every put for archive and copies it to --archive-payload-bucket, and archives ARCHIVE pins before they are acknowledged (env DA_STORE_ARCHIVE)")
	flags.StringVar(&cfg.ArchiveS3Endpoint, "archive-s3-endpoint", cfg.ArchiveS3Endpoint, "archive tier S3 endpoint URL, e.g. https://<account_id>.r2.cloudflarestorage.com (env DA_STORE_ARCHIVE_S3_ENDPOINT); credentials come only from DA_STORE_ARCHIVE_S3_ACCESS_KEY_ID and DA_STORE_ARCHIVE_S3_SECRET_ACCESS_KEY")
	flags.StringVar(&cfg.ArchiveS3Region, "archive-s3-region", cfg.ArchiveS3Region, "archive tier SigV4 signing region, auto for R2 (env DA_STORE_ARCHIVE_S3_REGION)")
	flags.StringVar(&cfg.ArchivePayloadBucket, "archive-payload-bucket", cfg.ArchivePayloadBucket, "archive tier payload bucket; must not be the primary payload bucket on the same endpoint (env DA_STORE_ARCHIVE_PAYLOAD_BUCKET)")
	flags.StringVar(&cfg.ArchiveControlBucket, "archive-control-bucket", cfg.ArchiveControlBucket, "archive tier bucket for control-store snapshots (snap/); required with --archive=on; must not be the archive payload bucket, whose Bucket Lock would keep every snapshot (env DA_STORE_ARCHIVE_CONTROL_BUCKET)")
	flags.DurationVar(&cfg.ArchiveSnapshotEvery, "archive-control-snapshot-interval", cfg.ArchiveSnapshotEvery, "time between control-store snapshots; losing the primary tier loses the control records written since the last one (env DA_STORE_ARCHIVE_CONTROL_SNAPSHOT_INTERVAL)")
	flags.BoolVar(&cfg.ArchiveReadFallback, "archive-read-fallback", cfg.ArchiveReadFallback, "serve fetch, stat and the pin path's existence checks from the archive tier when the primary tier misses; puts never fall back (env DA_STORE_ARCHIVE_READ_FALLBACK)")
	flags.IntVar(&cfg.ArchiveConcurrency, "archive-concurrency", cfg.ArchiveConcurrency, "payload copies in flight in one archiver drain or one ARCHIVE pin (env DA_STORE_ARCHIVE_CONCURRENCY)")
	flags.DurationVar(&cfg.ArchiveInterval, "archive-interval", cfg.ArchiveInterval, "pause between archiver drains of the outbox (env DA_STORE_ARCHIVE_INTERVAL)")
	flags.DurationVar(&cfg.ArchiveLease, "archive-lease", cfg.ArchiveLease, "how long one acquisition or renewal of the archiver lease lasts; a drain renews it every third of this (env DA_STORE_ARCHIVE_LEASE)")
}

func applyArchiveEnvironment(cfg *archiveConfig, lookupEnv func(string) (string, bool)) error {
	setStringFromEnv(&cfg.Archive, lookupEnv, "DA_STORE_ARCHIVE")
	setStringFromEnv(&cfg.ArchiveS3Endpoint, lookupEnv, "DA_STORE_ARCHIVE_S3_ENDPOINT")
	setStringFromEnv(&cfg.ArchiveS3Region, lookupEnv, "DA_STORE_ARCHIVE_S3_REGION")
	setStringFromEnv(&cfg.ArchiveAccessKeyID, lookupEnv, "DA_STORE_ARCHIVE_S3_ACCESS_KEY_ID")
	setStringFromEnv(&cfg.ArchiveSecretKey, lookupEnv, "DA_STORE_ARCHIVE_S3_SECRET_ACCESS_KEY")
	setStringFromEnv(&cfg.ArchivePayloadBucket, lookupEnv, "DA_STORE_ARCHIVE_PAYLOAD_BUCKET")
	setStringFromEnv(&cfg.ArchiveControlBucket, lookupEnv, "DA_STORE_ARCHIVE_CONTROL_BUCKET")
	if err := setDurationFromEnv(&cfg.ArchiveSnapshotEvery, lookupEnv, "DA_STORE_ARCHIVE_CONTROL_SNAPSHOT_INTERVAL"); err != nil {
		return err
	}
	if err := setBoolFromEnv(&cfg.ArchiveReadFallback, lookupEnv, "DA_STORE_ARCHIVE_READ_FALLBACK"); err != nil {
		return err
	}
	if err := setIntFromEnv(&cfg.ArchiveConcurrency, lookupEnv, "DA_STORE_ARCHIVE_CONCURRENCY"); err != nil {
		return err
	}
	if err := setDurationFromEnv(&cfg.ArchiveInterval, lookupEnv, "DA_STORE_ARCHIVE_INTERVAL"); err != nil {
		return err
	}
	return setDurationFromEnv(&cfg.ArchiveLease, lookupEnv, "DA_STORE_ARCHIVE_LEASE")
}

// archiveS3Config is the archive tier's S3 client configuration. Like the
// primary's, plaintext is accepted only for a loopback endpoint.
func (cfg config) archiveS3Config() s3client.Config {
	return s3client.Config{
		Endpoint:        cfg.ArchiveS3Endpoint,
		Region:          cfg.ArchiveS3Region,
		AccessKeyID:     cfg.ArchiveAccessKeyID,
		SecretAccessKey: cfg.ArchiveSecretKey,
		AllowHTTP:       isLoopbackURL(cfg.ArchiveS3Endpoint),
	}
}

func (cfg config) validateArchive() error {
	switch cfg.Archive {
	case archiveOff:
		if cfg.ArchiveReadFallback {
			return errors.New("--archive-read-fallback needs --archive=on")
		}
		return nil
	case archiveOn:
	default:
		return fmt.Errorf("--archive must be %s or %s (got %q)", archiveOff, archiveOn, cfg.Archive)
	}
	if cfg.Dev || cfg.StorageBackend != backendS3 {
		return errors.New("--archive=on needs --storage-backend=s3 outside dev mode (the archive outbox lives in the s3 control store)")
	}
	if strings.TrimSpace(cfg.ArchivePayloadBucket) == "" {
		return errors.New("--archive=on needs --archive-payload-bucket")
	}
	if cfg.ArchiveS3Endpoint == cfg.S3Endpoint && cfg.ArchivePayloadBucket == cfg.PayloadBucket {
		return errors.New("the archive payload bucket must not be the primary payload bucket")
	}
	if strings.TrimSpace(cfg.ArchiveControlBucket) == "" {
		return errors.New("--archive=on needs --archive-control-bucket")
	}
	if cfg.ArchiveControlBucket == cfg.ArchivePayloadBucket {
		return errors.New("the archive control and payload buckets must be different buckets")
	}
	if cfg.ArchiveS3Endpoint == cfg.S3Endpoint && cfg.ArchiveControlBucket == cfg.ControlBucket {
		return errors.New("the archive control bucket must not be the primary control bucket")
	}
	if cfg.ArchiveSnapshotEvery < time.Second {
		return errors.New("--archive-control-snapshot-interval must be at least 1s")
	}
	if err := cfg.archiveS3Config().Validate(); err != nil {
		return fmt.Errorf("archive tier: %w", err)
	}
	if cfg.ArchiveConcurrency <= 0 {
		return errors.New("--archive-concurrency must be positive")
	}
	if cfg.ArchiveInterval <= 0 || cfg.ArchiveLease < time.Second {
		return errors.New("--archive-interval must be positive and --archive-lease at least 1s")
	}
	return nil
}

// archiveWiring is what the archive tier adds to the service; the zero
// value (archive off) adds nothing.
type archiveWiring struct {
	readBackend blob.Backend
	queue       core.ArchiveQueue
	sync        core.ArchiveSync
	run         func(context.Context)
}

// buildArchive opens the archive tier. primary is the raw primary payload
// backend (copies bypass the read cache) and read the service's read path,
// which a read fallback wraps.
func buildArchive(cfg config, primary, read blob.Backend, control core.PinStore, registry *prometheus.Registry, logger *log.Logger) (archiveWiring, error) {
	if cfg.Archive != archiveOn {
		return archiveWiring{}, nil
	}
	store, ok := control.(interface {
		core.ArchiveStore
		snapshot.Source
	})
	if !ok {
		return archiveWiring{}, errors.New("archive: the control store has no archive outbox or snapshots")
	}
	client, err := s3client.New(cfg.archiveS3Config())
	if err != nil {
		return archiveWiring{}, fmt.Errorf("archive: create S3 client: %w", err)
	}
	rawArchive, err := blobs3.New(client, cfg.ArchivePayloadBucket)
	if err != nil {
		return archiveWiring{}, err
	}
	archiveBackend, err := instrument.NewNamed(rawArchive, registry, "da_store_archive_blob_op_duration_seconds", "Latency of archive-tier object-store requests by operation and outcome.")
	if err != nil {
		return archiveWiring{}, err
	}
	holder, err := os.Hostname()
	if err != nil {
		return archiveWiring{}, fmt.Errorf("archive: derive the archiver lease holder from the hostname: %w", err)
	}
	copier := archive.Copier{Source: primary, Dest: archiveBackend}
	archiver, err := archive.New(archive.Config{
		Store:       store,
		Copier:      copier,
		Holder:      holder,
		Lease:       cfg.ArchiveLease,
		Interval:    cfg.ArchiveInterval,
		Concurrency: cfg.ArchiveConcurrency,
		Registerer:  registry,
	})
	if err != nil {
		return archiveWiring{}, err
	}
	snapshots, err := snapshot.NewBucket(client, cfg.ArchiveControlBucket, "")
	if err != nil {
		return archiveWiring{}, err
	}
	snapshotter, err := snapshot.New(snapshot.Config{
		Source:      store,
		Bucket:      snapshots,
		Lease:       archiver,
		Interval:    cfg.ArchiveSnapshotEvery,
		Concurrency: 2 * cfg.ArchiveConcurrency,
		Registerer:  registry,
	})
	if err != nil {
		return archiveWiring{}, err
	}
	wiring := archiveWiring{
		queue: archive.Queue{Store: store},
		sync:  archive.Sync(copier, store, archiver.Metrics(), cfg.ArchiveConcurrency),
		run: func(ctx context.Context) {
			// Apart from the copies, so an outbox backlog does not delay it.
			go snapshotter.Run(ctx, func(err error) { logger.Printf("control snapshot: %v", err) })
			archiver.Run(ctx, func(err error) { logger.Printf("archiver: %v", err) })
		},
	}
	if cfg.ArchiveReadFallback {
		wiring.readBackend, err = fallback.New(read, archiveBackend, registry)
		if err != nil {
			return archiveWiring{}, err
		}
	}
	logger.Printf("archive tier on: bucket %s at %s, read fallback %t", cfg.ArchivePayloadBucket, cfg.ArchiveS3Endpoint, cfg.ArchiveReadFallback)
	return wiring, nil
}
