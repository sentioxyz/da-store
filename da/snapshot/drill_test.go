package snapshot_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"maps"
	"net"
	"testing"
	"time"

	pb "github.com/sentioxyz/arbiter-proto/gen/pb"
	"github.com/sentioxyz/da-store/da/archive"
	blobs3 "github.com/sentioxyz/da-store/da/blob/s3"
	"github.com/sentioxyz/da-store/da/core"
	ctls3 "github.com/sentioxyz/da-store/da/ctl/s3"
	"github.com/sentioxyz/da-store/da/internal/s3test"
	"github.com/sentioxyz/da-store/da/objects"
	storegrpc "github.com/sentioxyz/da-store/da/server"
	"github.com/sentioxyz/da-store/da/snapshot"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

// tiers is one deployment: a primary tier and the archive tier, each under
// its own key prefix. Losing a bucket is modelled by a fresh prefix.
type tiers struct {
	payload        *blobs3.Backend
	control        *ctls3.Store
	archivePayload *blobs3.Backend
	snapshots      *snapshot.Bucket
	archiver       *archive.Archiver
	snapshotter    *snapshot.Snapshotter
	store          pb.PayloadStoreClient
	lifecycle      pb.PayloadLifecycleClient
}

func start(t *testing.T, env *s3test.Env, payloadPrefix, controlPrefix, archivePrefix string) *tiers {
	t.Helper()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	d := &tiers{}
	var err error
	d.payload, err = blobs3.New(env.Client, env.PayloadBucket, blobs3.WithKeyPrefix(payloadPrefix))
	must(err)
	d.control, err = ctls3.New(env.Client, env.ControlBucket, ctls3.WithKeyPrefix(controlPrefix))
	must(err)
	d.archivePayload, err = blobs3.New(env.Client, env.PayloadBucket, blobs3.WithKeyPrefix(archivePrefix))
	must(err)
	d.snapshots, err = snapshot.NewBucket(env.Client, env.ControlBucket, archivePrefix)
	must(err)
	copier := archive.Copier{Source: d.payload, Dest: d.archivePayload}
	d.archiver, err = archive.New(archive.Config{Store: d.control, Copier: copier, Holder: "drill", Lease: time.Minute, Interval: time.Hour, Concurrency: 4})
	must(err)
	d.snapshotter, err = snapshot.New(snapshot.Config{Source: d.control, Bucket: d.snapshots, Lease: d.archiver, Interval: time.Hour, Concurrency: 4})
	must(err)
	recorder, err := objects.NewRecorder(d.control, 60_000, time.Hour, nil)
	must(err)
	server, err := storegrpc.New(d.payload, storegrpc.Config{
		Limits:        core.Limits{MaxInlineBytes: 4096, MaxChunkBytes: 1024, MaxBatchRefs: 16, MaxPayloadBytes: 4096, IngestLeaseMS: 60_000},
		PinStore:      d.control,
		ObjectRecords: recorder,
		ArchiveQueue:  archive.Queue{Store: d.control},
		ArchiveSync:   archive.Sync(copier, d.control, nil, 4),
	})
	must(err)
	listener := bufconn.Listen(1 << 20)
	grpcServer := grpc.NewServer()
	server.Register(grpcServer)
	go func() { _ = grpcServer.Serve(listener) }()
	t.Cleanup(grpcServer.Stop)
	connection, err := grpc.NewClient("passthrough:///bufconn", grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }))
	must(err)
	t.Cleanup(func() { _ = connection.Close() })
	d.store, d.lifecycle = pb.NewPayloadStoreClient(connection), pb.NewPayloadLifecycleClient(connection)
	return d
}

func (d *tiers) put(t *testing.T) (string, []byte) {
	t.Helper()
	payload := make([]byte, 600)
	_, _ = rand.Read(payload)
	digest := sha256.Sum256(payload)
	result, err := d.store.PutPayloadInline(context.Background(), &pb.PutPayloadInlineRequest{
		Header: &pb.PutPayloadHeader{PayloadHash: "0x" + hex.EncodeToString(digest[:]), PayloadLength: uint64(len(payload))}, Payload: payload,
	})
	if err != nil || result.GetCode() != pb.PutCode_PUT_CODE_OK {
		t.Fatalf("put = %+v, %v", result, err)
	}
	return result.GetPayloadRef(), payload
}

func (d *tiers) pin(t *testing.T, purpose pb.PinPurpose, scope string, refs ...string) *pb.PinKey {
	t.Helper()
	key := &pb.PinKey{HolderId: "arbiter", Purpose: purpose, ScopeKey: scope}
	result, err := d.lifecycle.PinPayloads(context.Background(), &pb.PinPayloadsRequest{Key: key, PayloadRefs: refs})
	if err != nil {
		t.Fatal(err)
	}
	for _, one := range result.GetResults() {
		if one.GetCode() != pb.PinCode_PIN_CODE_OK {
			t.Fatalf("pin %s = %+v", scope, one)
		}
	}
	return key
}

func (d *tiers) fetch(t *testing.T, ref string) []byte {
	t.Helper()
	stream, err := d.store.FetchPayloads(context.Background(), &pb.FetchPayloadsRequest{Specs: []*pb.FetchSpec{{PayloadRef: ref}}})
	if err != nil {
		t.Fatal(err)
	}
	var data bytes.Buffer
	for {
		frame, err := stream.Recv()
		if err == io.EOF {
			return data.Bytes()
		}
		if err != nil {
			t.Fatal(err)
		}
		data.Write(frame.GetData().GetChunk())
		if end := frame.GetEnd(); end != nil && end.GetCode() != pb.FetchCode_FETCH_CODE_OK {
			t.Fatalf("fetch %s = %+v", ref, end)
		}
	}
}

// records is every pin, object and usage record, by name.
func (d *tiers) records(t *testing.T) map[string]string {
	t.Helper()
	got := map[string]string{}
	for _, prefix := range core.SnapshotPrefixes() {
		if err := d.control.DumpRecords(context.Background(), prefix, 4, func(name string, body []byte) error {
			got[name] = string(body)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	return got
}

func (d *tiers) restoreLatest(t *testing.T) {
	t.Helper()
	ctx := context.Background()
	info, err := d.snapshots.Latest(ctx)
	if err != nil {
		t.Fatal(err)
	}
	file, err := d.snapshots.Read(ctx, info.Name)
	if err != nil {
		t.Fatal(err)
	}
	_, records, err := snapshot.Decode(file)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := snapshot.Restore(ctx, d.control, records, 4, true); err != nil {
		t.Fatal(err)
	}
}

func (d *tiers) reconcile(t *testing.T) archive.ReconcileReport {
	t.Helper()
	report, err := archive.Reconcile(context.Background(), archive.ReconcileConfig{
		Primary: d.payload, Archive: d.archivePayload, Queue: d.control, Backfill: true, Concurrency: 4,
	})
	if err != nil {
		t.Fatalf("reconcile = %+v, %v", report, err)
	}
	return report
}

func environments(t *testing.T, fn func(t *testing.T, env *s3test.Env)) {
	t.Run("fake", func(t *testing.T) { fn(t, s3test.NewFakeEnv(t, false)) })
	t.Run("real", func(t *testing.T) { fn(t, s3test.Real(t)) })
}

// TestDrillPrimaryTierLost rebuilds a primary tier from the archive tier
// alone (tiered-storage design §6, P2 exit criterion).
func TestDrillPrimaryTierLost(t *testing.T) {
	environments(t, func(t *testing.T, env *s3test.Env) {
		ctx := context.Background()
		archivePrefix := s3test.Prefix(t)
		before := start(t, env, s3test.Prefix(t), s3test.Prefix(t), archivePrefix)
		payloads := map[string][]byte{}
		var refs []string
		for range 6 {
			ref, payload := before.put(t)
			payloads[ref] = payload
			refs = append(refs, ref)
		}
		before.pin(t, pb.PinPurpose_PIN_PURPOSE_SEQUENCED, "1", refs[0])
		before.pin(t, pb.PinPurpose_PIN_PURPOSE_AUDIT, "7", refs[1], refs[2])
		before.pin(t, pb.PinPurpose_PIN_PURPOSE_ARCHIVE, "history", refs[3])
		released := before.pin(t, pb.PinPurpose_PIN_PURPOSE_REPLAY, "7", refs[1])
		if _, err := before.lifecycle.ReleasePins(ctx, &pb.ReleasePinsRequest{Key: released}); err != nil {
			t.Fatal(err)
		}
		if _, err := before.archiver.DrainOnce(ctx); err != nil {
			t.Fatal(err)
		}
		if _, err := before.snapshotter.Snapshot(ctx); err != nil {
			t.Fatal(err)
		}
		want := before.records(t)
		if len(want) != 10 { // 4 pins and 6 object records
			t.Fatalf("%d control records before the loss, want 10", len(want))
		}

		after := start(t, env, s3test.Prefix(t), s3test.Prefix(t), archivePrefix)
		after.restoreLatest(t)
		if report := after.reconcile(t); report.Backfilled != 6 || report.Queued != 0 {
			t.Fatalf("reconcile = %+v, want 6 copied back", report)
		}
		if got := after.records(t); !maps.Equal(got, want) {
			t.Fatalf("control records after the restore:\n%v\nwant:\n%v", got, want)
		}
		for ref, payload := range payloads {
			if !bytes.Equal(after.fetch(t, ref), payload) {
				t.Fatalf("%s differs after the rebuild", ref)
			}
		}
		// The rebuilt tier takes writes: an existing hold grows, and a new
		// payload is archived.
		after.pin(t, pb.PinPurpose_PIN_PURPOSE_AUDIT, "7", refs[4])
		after.put(t)
		if report, err := after.archiver.DrainOnce(ctx); err != nil || report.Results[archive.ResultCopied] != 1 {
			t.Fatalf("drain after the rebuild = %+v, %v", report, err)
		}
	})
}

// TestDrillControlBucketLost loses the control bucket, and the outbox with
// it, while an acknowledged payload is still waiting for archive.
func TestDrillControlBucketLost(t *testing.T) {
	environments(t, func(t *testing.T, env *s3test.Env) {
		ctx := context.Background()
		payloadPrefix, archivePrefix := s3test.Prefix(t), s3test.Prefix(t)
		before := start(t, env, payloadPrefix, s3test.Prefix(t), archivePrefix)
		archived, _ := before.put(t)
		before.pin(t, pb.PinPurpose_PIN_PURPOSE_AUDIT, "1", archived)
		if _, err := before.archiver.DrainOnce(ctx); err != nil {
			t.Fatal(err)
		}
		if _, err := before.snapshotter.Snapshot(ctx); err != nil {
			t.Fatal(err)
		}
		want := before.records(t)
		waiting, _ := before.put(t)

		after := start(t, env, payloadPrefix, s3test.Prefix(t), archivePrefix)
		after.restoreLatest(t)
		if got := after.records(t); !maps.Equal(got, want) {
			t.Fatalf("control records after the restore = %v, want %v", got, want)
		}
		if report := after.reconcile(t); report.Both != 1 || report.Queued != 1 || report.Backfilled != 0 {
			t.Fatalf("reconcile = %+v, want the waiting payload queued", report)
		}
		if report, err := after.archiver.DrainOnce(ctx); err != nil || report.Results[archive.ResultCopied] != 1 {
			t.Fatalf("drain = %+v, %v", report, err)
		}
		id, _ := core.ParseRef(waiting)
		if ok, err := after.control.IsArchived(ctx, id); err != nil || !ok {
			t.Fatalf("the waiting payload was not archived: %t, %v", ok, err)
		}
	})
}
