// da-ctl is the operator tool for da-store's tiered storage: it lists and
// restores control-store snapshots and reconciles the payload buckets. It
// reads the same DA_STORE_* variables as da-store, and changes nothing
// unless given --apply.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/sentioxyz/da-store/da/archive"
	"github.com/sentioxyz/da-store/da/blob"
	blobs3 "github.com/sentioxyz/da-store/da/blob/s3"
	ctls3 "github.com/sentioxyz/da-store/da/ctl/s3"
	"github.com/sentioxyz/da-store/da/s3client"
	"github.com/sentioxyz/da-store/da/snapshot"
)

const usage = `usage: da-ctl <command> [flags]

  list-snapshots       list the control-store snapshots in the archive tier
  restore-control      create the control records a snapshot has and the
                       primary control bucket lacks; stop da-store first
  reconcile-payloads   compare the payload buckets: queue what the archive tier
                       lacks, copy back what the primary tier lacks

Commands that write only report what they would do unless given --apply.
Run "da-ctl <command> -h" for flags. Credentials come only from
DA_STORE_S3_ACCESS_KEY_ID, DA_STORE_S3_SECRET_ACCESS_KEY and their
DA_STORE_ARCHIVE_S3_* counterparts.
`

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	err := run(ctx, os.Args[1:], os.Getenv, os.Stdout, os.Stderr)
	if err != nil && !errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, "da-ctl:", err)
		stop()
		os.Exit(1)
	}
}

// tier is one S3 endpoint with its two buckets.
type tier struct {
	endpoint, region, keyID, secret string
	payload, control                string
	allowHTTP                       bool
}

func (t *tier) bind(flags *flag.FlagSet, getenv func(string) string, flagPrefix, envPrefix, what string) {
	region := getenv(envPrefix + "S3_REGION")
	if region == "" {
		region = s3client.DefaultRegion
	}
	flags.StringVar(&t.endpoint, flagPrefix+"s3-endpoint", getenv(envPrefix+"S3_ENDPOINT"), what+" S3 endpoint (env "+envPrefix+"S3_ENDPOINT)")
	flags.StringVar(&t.region, flagPrefix+"s3-region", region, what+" signing region (env "+envPrefix+"S3_REGION)")
	flags.StringVar(&t.payload, flagPrefix+"payload-bucket", getenv(envPrefix+"PAYLOAD_BUCKET"), what+" payload bucket (env "+envPrefix+"PAYLOAD_BUCKET)")
	flags.StringVar(&t.control, flagPrefix+"control-bucket", getenv(envPrefix+"CONTROL_BUCKET"), what+" control bucket (env "+envPrefix+"CONTROL_BUCKET)")
	t.keyID, t.secret = getenv(envPrefix+"S3_ACCESS_KEY_ID"), getenv(envPrefix+"S3_SECRET_ACCESS_KEY")
}

func (t *tier) config() s3client.Config {
	return s3client.Config{Endpoint: t.endpoint, Region: t.region, AccessKeyID: t.keyID, SecretAccessKey: t.secret, AllowHTTP: t.allowHTTP || loopback(t.endpoint)}
}

func loopback(raw string) bool {
	parsed, err := url.Parse(raw)
	if err != nil {
		return false
	}
	ip := net.ParseIP(parsed.Hostname())
	return parsed.Hostname() == "localhost" || (ip != nil && ip.IsLoopback())
}

func (t *tier) controlStore() (*ctls3.Store, error) {
	client, err := s3client.New(t.config())
	if err != nil {
		return nil, err
	}
	return ctls3.New(client, t.control)
}

func (t *tier) payloads() (*blobs3.Backend, error) {
	client, err := s3client.New(t.config())
	if err != nil {
		return nil, err
	}
	return blobs3.New(client, t.payload)
}

func (t *tier) snapshots() (*snapshot.Bucket, error) {
	client, err := s3client.New(t.config())
	if err != nil {
		return nil, fmt.Errorf("archive tier: %w", err)
	}
	return snapshot.NewBucket(client, t.control, "")
}

func run(ctx context.Context, args []string, getenv func(string) string, stdout, stderr io.Writer) error {
	if len(args) == 0 || args[0] == "-h" || args[0] == "--help" || args[0] == "help" {
		fmt.Fprint(stderr, usage)
		return flag.ErrHelp
	}
	var primary, archiveTier tier
	flags := flag.NewFlagSet("da-ctl "+args[0], flag.ContinueOnError)
	flags.SetOutput(stderr)
	archiveTier.bind(flags, getenv, "archive-", "DA_STORE_ARCHIVE_", "archive tier")
	if args[0] == "list-snapshots" {
		if err := parse(flags, args[1:]); err != nil {
			return err
		}
		return listSnapshots(ctx, archiveTier, stdout)
	}
	primary.bind(flags, getenv, "", "DA_STORE_", "primary tier")
	flags.BoolVar(&primary.allowHTTP, "s3-allow-http", getenv("DA_STORE_S3_ALLOW_HTTP") == "true", "accept a plaintext primary endpoint that is not loopback (env DA_STORE_S3_ALLOW_HTTP)")
	apply := flags.Bool("apply", false, "write; without it the command only reports")
	concurrency := flags.Int("concurrency", 16, "parallel requests")
	switch args[0] {
	case "restore-control":
		from := flags.String("from", "", "snapshot name (snap/...), or latest")
		if err := parse(flags, args[1:]); err != nil {
			return err
		}
		return restoreControl(ctx, primary, archiveTier, *from, *concurrency, *apply, stdout)
	case "reconcile-payloads":
		only := flags.String("only", "", "queue (only queue what the archive tier lacks) or backfill (only copy what the primary tier lacks); empty does both")
		if err := parse(flags, args[1:]); err != nil {
			return err
		}
		if *only != "" && *only != "queue" && *only != "backfill" {
			return fmt.Errorf("--only must be queue or backfill (got %q)", *only)
		}
		return reconcilePayloads(ctx, primary, archiveTier, *only, *concurrency, *apply, stdout, stderr)
	}
	fmt.Fprint(stderr, usage)
	return fmt.Errorf("unknown command %q", args[0])
}

func parse(flags *flag.FlagSet, args []string) error {
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return fmt.Errorf("unexpected argument %q", flags.Arg(0))
	}
	return nil
}

func listSnapshots(ctx context.Context, archiveTier tier, stdout io.Writer) error {
	bucket, err := archiveTier.snapshots()
	if err != nil {
		return err
	}
	infos, err := bucket.List(ctx)
	if err != nil {
		return err
	}
	for _, info := range infos {
		fmt.Fprintf(stdout, "%s  %s  %d records  %d bytes\n", info.Name, info.Created().Format(time.RFC3339), info.Records, info.Size)
	}
	fmt.Fprintf(stdout, "%d snapshots\n", len(infos))
	return nil
}

func restoreControl(ctx context.Context, primary, archiveTier tier, from string, concurrency int, apply bool, stdout io.Writer) error {
	if from == "" {
		return errors.New("restore-control needs --from (a snapshot name, or latest)")
	}
	bucket, err := archiveTier.snapshots()
	if err != nil {
		return err
	}
	if from == "latest" {
		info, err := bucket.Latest(ctx)
		if err != nil {
			return err
		}
		from = info.Name
	}
	store, err := primary.controlStore()
	if err != nil {
		return fmt.Errorf("primary tier: %w", err)
	}
	file, err := bucket.Read(ctx, from)
	if err != nil {
		return err
	}
	createdMS, records, err := snapshot.Decode(file)
	if err != nil {
		return fmt.Errorf("%s: %w", from, err)
	}
	fmt.Fprintf(stdout, "snapshot %s: taken %s, %d records, intact\n", from, time.UnixMilli(createdMS).UTC().Format(time.RFC3339), len(records))
	report, err := snapshot.Restore(ctx, store, records, concurrency, apply)
	fmt.Fprintf(stdout, "control bucket %s: %d records missing, %d already there and kept, %d created\n", primary.control, report.Missing, report.Kept, report.Created)
	if err != nil {
		return err
	}
	if !apply {
		fmt.Fprintln(stdout, "dry run: nothing written; rerun with --apply")
		return nil
	}
	fmt.Fprintln(stdout, "next: reconcile-payloads, start da-store, then SIGUSR1 to the Arbiter leader so it re-asserts its holds")
	return nil
}

func reconcilePayloads(ctx context.Context, primary, archiveTier tier, only string, concurrency int, apply bool, stdout, stderr io.Writer) error {
	if primary.endpoint == archiveTier.endpoint && primary.payload == archiveTier.payload {
		return errors.New("the primary and archive payload buckets are the same bucket")
	}
	primaryPayloads, err := primary.payloads()
	if err != nil {
		return fmt.Errorf("primary tier: %w", err)
	}
	archivePayloads, err := archiveTier.payloads()
	if err != nil {
		return fmt.Errorf("archive tier: %w", err)
	}
	cfg := archive.ReconcileConfig{
		Primary: primaryPayloads, Archive: archivePayloads, Concurrency: concurrency,
		OnProblem: func(id blob.ID, err error) { fmt.Fprintf(stderr, "payload %s: %v\n", id, err) },
	}
	if apply && only != "backfill" {
		store, err := primary.controlStore()
		if err != nil {
			return fmt.Errorf("primary tier: %w", err)
		}
		cfg.Queue = store
	}
	cfg.Backfill = apply && only != "queue"
	report, err := archive.Reconcile(ctx, cfg)
	fmt.Fprintf(stdout, "in both tiers: %d\nmissing from the archive tier: %d, queued %d\nmissing from the primary tier: %d, copied back %d\nproblems: %d\n",
		report.Both, report.MissingArchive, report.Queued, report.MissingPrimary, report.Backfilled, report.Problems)
	if err == nil && !apply {
		fmt.Fprintln(stdout, "dry run: nothing written; rerun with --apply")
	}
	return err
}
