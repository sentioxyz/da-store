package conformance

import (
	"context"
	"slices"
	"sync"
	"testing"

	"cloud.google.com/go/storage"
	"github.com/fsouza/fake-gcs-server/fakestorage"
	pb "github.com/sentioxyz/arbiter-proto/gen/pb"
	"github.com/sentioxyz/da-store/da/blob"
	blobgcs "github.com/sentioxyz/da-store/da/blob/gcs"
	"github.com/sentioxyz/da-store/da/core"
	ctlgcs "github.com/sentioxyz/da-store/da/ctl/gcs"
	"google.golang.org/grpc"
)

func TestMultiReplicaGCS(t *testing.T) {
	clients, pins := startSharedGCSServers(t)
	runMultiReplica(t, clients, pins)
}

func runMultiReplica(t *testing.T, clients [2]*grpc.ClientConn, pins core.PinStore) {
	stores := []pb.PayloadStoreClient{
		pb.NewPayloadStoreClient(clients[0]),
		pb.NewPayloadStoreClient(clients[1]),
	}
	lifecycles := []pb.PayloadLifecycleClient{
		pb.NewPayloadLifecycleClient(clients[0]),
		pb.NewPayloadLifecycleClient(clients[1]),
	}

	t.Run("ConcurrentFirstPutsConvergeAcrossReplicas", func(t *testing.T) {
		payload := []byte("cross-replica concurrent first put")
		const callers = 8
		start := make(chan struct{})
		results := make([]*pb.PutPayloadResult, callers)
		errs := make([]error, callers)
		var wait sync.WaitGroup
		for index := range callers {
			wait.Add(1)
			go func(index int) {
				defer wait.Done()
				<-start
				results[index], errs[index] = stores[index%len(stores)].PutPayloadInline(context.Background(), &pb.PutPayloadInlineRequest{
					Header: headerFor(payload), Payload: payload,
				})
			}(index)
		}
		close(start)
		wait.Wait()
		var ref string
		for index, result := range results {
			if errs[index] != nil || result.GetCode() != pb.PutCode_PUT_CODE_OK || result.GetPayloadRef() == "" {
				t.Fatalf("caller %d = %+v, %v", index, result, errs[index])
			}
			if ref == "" {
				ref = result.GetPayloadRef()
			} else if result.GetPayloadRef() != ref {
				t.Fatalf("caller %d ref = %q, want %q", index, result.GetPayloadRef(), ref)
			}
		}
	})

	t.Run("ConcurrentPinUnionAcrossReplicas", func(t *testing.T) {
		refs := []string{
			putInline(t, stores[0], []byte("multi-replica pin left")).GetPayloadRef(),
			putInline(t, stores[1], []byte("multi-replica pin right")).GetPayloadRef(),
		}
		slices.Sort(refs)
		key := &pb.PinKey{HolderId: "arbiter", Purpose: pb.PinPurpose_PIN_PURPOSE_REPLAY, ScopeKey: "multi-union"}
		start := make(chan struct{})
		errs := make([]error, 2)
		results := make([]*pb.PinPayloadsResult, 2)
		var wait sync.WaitGroup
		for index := range 2 {
			wait.Add(1)
			go func(index int) {
				defer wait.Done()
				<-start
				results[index], errs[index] = lifecycles[index].PinPayloads(context.Background(), &pb.PinPayloadsRequest{
					Key: key, PayloadRefs: []string{refs[index]},
				})
			}(index)
		}
		close(start)
		wait.Wait()
		for index, result := range results {
			if errs[index] != nil || len(result.GetResults()) != 1 || result.GetResults()[0].GetCode() != pb.PinCode_PIN_CODE_OK {
				t.Fatalf("pin caller %d = %+v, %v", index, result, errs[index])
			}
		}
		record := loadPinRecord(t, pins, key)
		if record.Epoch != 1 || record.State != "active" || !slices.Equal(record.Refs, refs) {
			t.Fatalf("union record = %+v, want refs %v", record, refs)
		}
	})

	t.Run("ConcurrentReleaseRePinEpochIsLinearizable", func(t *testing.T) {
		refs := []string{
			putInline(t, stores[0], []byte("epoch original")).GetPayloadRef(),
			putInline(t, stores[1], []byte("epoch concurrent repin")).GetPayloadRef(),
			putInline(t, stores[0], []byte("epoch final repin")).GetPayloadRef(),
		}
		key := &pb.PinKey{HolderId: "arbiter", Purpose: pb.PinPurpose_PIN_PURPOSE_AUDIT, ScopeKey: "epoch-race"}
		if result, err := lifecycles[0].PinPayloads(context.Background(), &pb.PinPayloadsRequest{Key: key, PayloadRefs: []string{refs[0]}}); err != nil || result.GetResults()[0].GetCode() != pb.PinCode_PIN_CODE_OK {
			t.Fatalf("seed pin = %+v, %v", result, err)
		}

		start := make(chan struct{})
		var releaseResult *pb.ReleasePinsResult
		var pinResult *pb.PinPayloadsResult
		var releaseErr, pinErr error
		var wait sync.WaitGroup
		wait.Add(2)
		go func() {
			defer wait.Done()
			<-start
			releaseResult, releaseErr = lifecycles[0].ReleasePins(context.Background(), &pb.ReleasePinsRequest{Key: key})
		}()
		go func() {
			defer wait.Done()
			<-start
			pinResult, pinErr = lifecycles[1].PinPayloads(context.Background(), &pb.PinPayloadsRequest{Key: key, PayloadRefs: []string{refs[1]}})
		}()
		close(start)
		wait.Wait()
		if releaseErr != nil || releaseResult.GetCode() != pb.ReleaseCode_RELEASE_CODE_OK {
			t.Fatalf("concurrent release = %+v, %v", releaseResult, releaseErr)
		}
		if pinErr != nil || pinResult.GetResults()[0].GetCode() != pb.PinCode_PIN_CODE_OK {
			t.Fatalf("concurrent pin = %+v, %v", pinResult, pinErr)
		}

		interleaved := loadPinRecord(t, pins, key)
		switch {
		case interleaved.State == "active" && interleaved.Epoch == 2:
			if !slices.Contains(interleaved.Refs, refs[1]) {
				t.Fatalf("epoch-2 active record lost re-pin: %+v", interleaved)
			}
		case interleaved.State == "released" && interleaved.Epoch == 1:
			if !slices.Contains(interleaved.Refs, refs[0]) || !slices.Contains(interleaved.Refs, refs[1]) {
				t.Fatalf("release-after-union record lost refs: %+v", interleaved)
			}
		default:
			t.Fatalf("non-linearizable release/re-pin state: %+v", interleaved)
		}

		if result, err := lifecycles[1].PinPayloads(context.Background(), &pb.PinPayloadsRequest{Key: key, PayloadRefs: []string{refs[2]}}); err != nil || result.GetResults()[0].GetCode() != pb.PinCode_PIN_CODE_OK {
			t.Fatalf("final re-pin = %+v, %v", result, err)
		}
		final := loadPinRecord(t, pins, key)
		if final.State != "active" || final.Epoch != 2 || !slices.Contains(final.Refs, refs[2]) {
			t.Fatalf("final epoch record = %+v", final)
		}
		if interleaved.State == "active" && !slices.Contains(final.Refs, refs[1]) {
			t.Fatalf("epoch-2 union lost concurrent ref: before=%+v after=%+v", interleaved, final)
		}
	})
}

func startSharedGCSServers(t *testing.T) ([2]*grpc.ClientConn, core.PinStore) {
	t.Helper()
	fake, err := fakestorage.NewServerWithOptions(fakestorage.Options{NoListener: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(fake.Stop)
	const payloadBucket = "multi-payload"
	const controlBucket = "multi-control"
	fake.CreateBucket(payloadBucket)
	fake.CreateBucket(controlBucket)
	client := fake.Client()
	t.Cleanup(func() { _ = client.Close() })
	return startSharedServersWith(t, client, payloadBucket, controlBucket)
}

// startSharedServersWith starts two replica servers sharing the same
// payload and control buckets over the provided client (fake or real GCS).
func startSharedServersWith(t *testing.T, client *storage.Client, payloadBucket, controlBucket string) ([2]*grpc.ClientConn, core.PinStore) {
	t.Helper()
	return startSharedServers(t,
		func(t *testing.T) blob.Backend {
			backend, err := blobgcs.New(client, payloadBucket)
			if err != nil {
				t.Fatal(err)
			}
			return backend
		},
		func(t *testing.T) core.PinStore {
			pins, err := ctlgcs.New(client, controlBucket)
			if err != nil {
				t.Fatal(err)
			}
			return pins
		})
}

// startSharedServers starts two replica servers, each with its own backend
// and pin store from the factories, which must share the same storage. The
// returned pin store reads that storage for assertions.
func startSharedServers(t *testing.T, newBackend func(*testing.T) blob.Backend, newPins func(*testing.T) core.PinStore) ([2]*grpc.ClientConn, core.PinStore) {
	t.Helper()
	var connections [2]*grpc.ClientConn
	for index := range connections {
		connection, cleanup := startServer(t, newBackend(t), newPins(t))
		connections[index] = connection
		t.Cleanup(cleanup)
	}
	return connections, newPins(t)
}

func loadPinRecord(t *testing.T, pins core.PinStore, key *pb.PinKey) core.PinRecord {
	t.Helper()
	record, _, ok, err := pins.Load(context.Background(), core.PinKey{
		HolderID: key.GetHolderId(), Purpose: key.GetPurpose(), ScopeKey: key.GetScopeKey(),
	})
	if err != nil || !ok {
		t.Fatalf("Load pin = %+v, ok %t, err %v", record, ok, err)
	}
	return record
}
