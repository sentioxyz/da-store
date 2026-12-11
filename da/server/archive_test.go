package server_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/prometheus/client_golang/prometheus"
	pb "github.com/sentioxyz/arbiter-proto/gen/pb"
	"github.com/sentioxyz/da-store/da/archive"
	"github.com/sentioxyz/da-store/da/blob"
	"github.com/sentioxyz/da-store/da/blob/fallback"
	blobs3 "github.com/sentioxyz/da-store/da/blob/s3"
	"github.com/sentioxyz/da-store/da/core"
	ctls3 "github.com/sentioxyz/da-store/da/ctl/s3"
	"github.com/sentioxyz/da-store/da/internal/s3test"
	storegrpc "github.com/sentioxyz/da-store/da/server"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

// TestArchiveTierEndToEnd runs the store with the primary tier and the
// archive tier on two in-process S3 fakes (the archive bucket
// locked, as on R2): a put is queued and archived, an ARCHIVE pin waits for
// the archive tier, and a payload only in the archive tier is fetched
// through the read fallback.
func TestArchiveTierEndToEnd(t *testing.T) {
	primary := s3test.NewFake(t)
	archiveFake := s3test.NewFake(t)
	archiveFake.Lock("archive-payload")
	primaryPayload, err := blobs3.New(primary.Client(t), "payload")
	if err != nil {
		t.Fatal(err)
	}
	control, err := ctls3.New(primary.Client(t), "control")
	if err != nil {
		t.Fatal(err)
	}
	archivePayload, err := blobs3.New(archiveFake.Client(t), "archive-payload")
	if err != nil {
		t.Fatal(err)
	}
	registry := prometheus.NewRegistry()
	copier := archive.Copier{Source: primaryPayload, Dest: archivePayload}
	archiver, err := archive.New(archive.Config{
		Store: control, Copier: copier, Holder: "replica-a",
		Lease: time.Minute, Interval: 50 * time.Millisecond, Concurrency: 4, Registerer: registry,
	})
	if err != nil {
		t.Fatal(err)
	}
	read, err := fallback.New(primaryPayload, archivePayload, registry)
	if err != nil {
		t.Fatal(err)
	}
	config := testConfig()
	config.Limits.MaxInlineBytes, config.Limits.MaxPayloadBytes = 4096, 4096
	config.PinStore = control
	config.ReadBackend = read
	config.ArchiveQueue = archive.Queue{Store: control}
	config.ArchiveSync = archive.Sync(copier, control, archiver.Metrics(), 4)
	config.Registerer = registry
	store, err := storegrpc.New(primaryPayload, config)
	if err != nil {
		t.Fatal(err)
	}
	runCtx, stop := context.WithCancel(context.Background())
	t.Cleanup(stop)
	go archiver.Run(runCtx, func(err error) { t.Logf("archiver: %v", err) })

	listener := bufconn.Listen(1 << 20)
	grpcServer := grpc.NewServer()
	store.Register(grpcServer)
	go func() { _ = grpcServer.Serve(listener) }()
	t.Cleanup(grpcServer.Stop)
	connection, err := grpc.NewClient("passthrough:///bufconn",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = connection.Close() })
	client := pb.NewPayloadStoreClient(connection)
	lifecycle := pb.NewPayloadLifecycleClient(connection)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	put := func(payload []byte) (string, blob.ID) {
		digest := sha256.Sum256(payload)
		header := &pb.PutPayloadHeader{PayloadHash: "0x" + hex.EncodeToString(digest[:]), PayloadLength: uint64(len(payload))}
		result, err := client.PutPayloadInline(ctx, &pb.PutPayloadInlineRequest{Header: header, Payload: payload})
		if err != nil || result.GetCode() != pb.PutCode_PUT_CODE_OK {
			t.Fatalf("put = %+v, %v", result, err)
		}
		return result.GetPayloadRef(), blob.ID{Hash: digest, Length: uint64(len(payload))}
	}
	random := func(n int) []byte {
		data := make([]byte, n)
		_, _ = rand.Read(data)
		return data
	}

	// A put is queued in the primary control bucket and drained into the
	// archive bucket.
	_, id := put(random(2048))
	contentID := core.ContentID{Hash: id.Hash, Length: id.Length}
	deadline := time.Now().Add(10 * time.Second)
	for !archiveFake.Has("archive-payload", blobs3.ObjectName(id)) || primary.Has("control", core.ArchiveEntryName(contentID)) {
		if time.Now().After(deadline) {
			t.Fatalf("not archived in time: archived %t, entry left %t",
				archiveFake.Has("archive-payload", blobs3.ObjectName(id)), primary.Has("control", core.ArchiveEntryName(contentID)))
		}
		time.Sleep(20 * time.Millisecond)
	}

	// An ARCHIVE pin returns only once its payload is in the archive tier,
	// whatever the archiver has done.
	ref, archiveID := put(random(512))
	key := &pb.PinKey{HolderId: "arbiter", Purpose: pb.PinPurpose_PIN_PURPOSE_ARCHIVE, ScopeKey: "prune-1"}
	pinned, err := lifecycle.PinPayloads(ctx, &pb.PinPayloadsRequest{Key: key, PayloadRefs: []string{ref}})
	if err != nil || pinned.GetResults()[0].GetCode() != pb.PinCode_PIN_CODE_OK {
		t.Fatalf("archive pin = %+v, %v", pinned, err)
	}
	if !archiveFake.Has("archive-payload", blobs3.ObjectName(archiveID)) {
		t.Fatal("ARCHIVE pin acknowledged before its payload was in the archive tier")
	}

	// A payload only in the archive tier is still fetchable.
	cold := random(300)
	coldDigest := sha256.Sum256(cold)
	coldID := blob.ID{Hash: coldDigest, Length: uint64(len(cold))}
	if _, err := archiveFake.Client(t).PutObject(ctx, &s3.PutObjectInput{
		Bucket: aws.String("archive-payload"), Key: aws.String(blobs3.ObjectName(coldID)), Body: bytes.NewReader(cold),
	}); err != nil {
		t.Fatal(err)
	}
	coldRef := core.MintRef(core.ContentID{Hash: coldDigest, Length: uint64(len(cold))})
	fetch, err := client.FetchPayloads(ctx, &pb.FetchPayloadsRequest{Specs: []*pb.FetchSpec{{PayloadRef: coldRef}}})
	if err != nil {
		t.Fatal(err)
	}
	var fetched bytes.Buffer
	var end *pb.FetchEnd
	for {
		frame, err := fetch.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if data := frame.GetData(); data != nil {
			fetched.Write(data.GetChunk())
		}
		if frame.GetEnd() != nil {
			end = frame.GetEnd()
		}
	}
	if end == nil || end.GetCode() != pb.FetchCode_FETCH_CODE_OK || !bytes.Equal(fetched.Bytes(), cold) {
		t.Fatalf("fallback fetch end = %+v, %d bytes", end, fetched.Len())
	}
	if primary.Has("payload", blobs3.ObjectName(coldID)) {
		t.Fatal("a fallback read wrote to the primary tier")
	}
}
