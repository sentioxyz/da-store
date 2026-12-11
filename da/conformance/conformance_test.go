package conformance

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/fsouza/fake-gcs-server/fakestorage"
	pb "github.com/sentioxyz/arbiter-proto/gen/pb"
	"github.com/sentioxyz/da-store/da/blob"
	"github.com/sentioxyz/da-store/da/blob/faultinject"
	"github.com/sentioxyz/da-store/da/blob/fs"
	blobgcs "github.com/sentioxyz/da-store/da/blob/gcs"
	"github.com/sentioxyz/da-store/da/blob/mem"
	"github.com/sentioxyz/da-store/da/core"
	ctlgcs "github.com/sentioxyz/da-store/da/ctl/gcs"
	storegrpc "github.com/sentioxyz/da-store/da/server"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/reflect/protoreflect"
)

var suiteLimits = core.Limits{
	MaxInlineBytes:  64,
	MaxChunkBytes:   16,
	MaxBatchRefs:    16,
	MaxPayloadBytes: 256,
	IngestLeaseMS:   60_000,
}

func TestMemBackend(t *testing.T) {
	runBackend(t, mem.New())
}

func TestFSBackend(t *testing.T) {
	backend, err := fs.New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	runBackend(t, backend)
}

func TestGCSBackend(t *testing.T) {
	fake, err := fakestorage.NewServerWithOptions(fakestorage.Options{NoListener: true})
	if err != nil {
		t.Fatal(err)
	}
	defer fake.Stop()
	const payloadBucket = "payload"
	const controlBucket = "control"
	fake.CreateBucket(payloadBucket)
	fake.CreateBucket(controlBucket)
	client := fake.Client()
	defer client.Close()
	backend, err := blobgcs.New(client, payloadBucket)
	if err != nil {
		t.Fatal(err)
	}
	pins, err := ctlgcs.New(client, controlBucket)
	if err != nil {
		t.Fatal(err)
	}
	faults := faultinject.New(backend, faultinject.Config{})
	connection, cleanup := startServer(t, faults, pins)
	defer cleanup()
	Run(t, connection)
	RunFaultCases(t, connection, faults)
}

func runBackend(t *testing.T, backend blob.Backend) {
	faults := faultinject.New(backend, faultinject.Config{})
	connection, cleanup := startServer(t, faults, nil)
	defer cleanup()
	Run(t, connection)
	RunFaultCases(t, connection, faults)
}

// Run executes the complete stage-2 black-box suite against a live gRPC
// connection. Backend-specific tests supply only the server behind conn.
func Run(t *testing.T, connection *grpc.ClientConn) {
	client := pb.NewPayloadStoreClient(connection)
	lifecycle := pb.NewPayloadLifecycleClient(connection)
	limits, err := client.GetStoreLimits(context.Background(), &pb.GetStoreLimitsRequest{})
	if err != nil {
		t.Fatalf("GetStoreLimits: %v", err)
	}
	if limits.GetMaxInlineBytes() != suiteLimits.MaxInlineBytes ||
		limits.GetMaxChunkBytes() != suiteLimits.MaxChunkBytes ||
		limits.GetMaxBatchRefs() != suiteLimits.MaxBatchRefs ||
		limits.GetMaxPayloadBytes() != suiteLimits.MaxPayloadBytes ||
		limits.GetIngestLeaseMs() != suiteLimits.IngestLeaseMS {
		t.Fatalf("GetStoreLimits = %+v, want %+v", limits, suiteLimits)
	}

	t.Run("Put_Inline_Stream_Roundtrip", func(t *testing.T) {
		inlinePayload := []byte("conformance inline roundtrip")
		inline := putInline(t, client, inlinePayload)
		assertSuccessfulPut(t, inline, false)
		if got := fetchOne(t, client, inline.GetPayloadRef(), nil); !bytes.Equal(got, inlinePayload) {
			t.Fatalf("inline fetch = %q, want %q", got, inlinePayload)
		}
		inlineRange := fetchOne(t, client, inline.GetPayloadRef(), &pb.PayloadRange{Offset: 3, Length: 9})
		if want := inlinePayload[3:12]; !bytes.Equal(inlineRange, want) {
			t.Fatalf("inline range = %q, want %q", inlineRange, want)
		}

		streamPayload := patternedBytes("stream-roundtrip", 117)
		streamed := putStream(t, client, headerFor(streamPayload), chunks(streamPayload, int(suiteLimits.MaxChunkBytes)))
		assertSuccessfulPut(t, streamed, false)
		if got := fetchOne(t, client, streamed.GetPayloadRef(), nil); !bytes.Equal(got, streamPayload) {
			t.Fatalf("stream fetch length = %d, want %d", len(got), len(streamPayload))
		}
		streamRange := fetchOne(t, client, streamed.GetPayloadRef(), &pb.PayloadRange{Offset: 19, Length: 41})
		if want := streamPayload[19:60]; !bytes.Equal(streamRange, want) {
			t.Fatalf("stream range mismatch")
		}
	})

	t.Run("Put_Idempotent_RePut", func(t *testing.T) {
		payload := []byte("idempotent re-put")
		first := putInline(t, client, payload)
		second := putInline(t, client, payload)
		assertSuccessfulPut(t, first, false)
		assertSuccessfulPut(t, second, true)
		if first.GetPayloadRef() != second.GetPayloadRef() {
			t.Fatalf("refs differ: %q != %q", first.GetPayloadRef(), second.GetPayloadRef())
		}
	})

	t.Run("Put_ConcurrentFirstPuts_Converge", func(t *testing.T) {
		payload := []byte("eight callers race one immutable content identity")
		const callers = 8
		start := make(chan struct{})
		results := make([]*pb.PutPayloadResult, callers)
		errors := make([]error, callers)
		var wait sync.WaitGroup
		for index := 0; index < callers; index++ {
			wait.Add(1)
			go func(index int) {
				defer wait.Done()
				<-start
				results[index], errors[index] = client.PutPayloadInline(context.Background(), &pb.PutPayloadInlineRequest{
					Header:  headerFor(payload),
					Payload: payload,
				})
			}(index)
		}
		close(start)
		wait.Wait()
		var ref string
		firstWriters := 0
		for index := range results {
			if errors[index] != nil {
				t.Fatalf("caller %d: %v", index, errors[index])
			}
			assertSuccessfulPut(t, results[index], results[index].GetDeduplicated())
			if !results[index].GetDeduplicated() {
				firstWriters++
			}
			if ref == "" {
				ref = results[index].GetPayloadRef()
			} else if results[index].GetPayloadRef() != ref {
				t.Fatalf("caller %d ref = %q, want %q", index, results[index].GetPayloadRef(), ref)
			}
		}
		if firstWriters != 1 {
			t.Fatalf("non-deduplicated winners = %d, want 1", firstWriters)
		}
		if got := fetchOne(t, client, ref, nil); !bytes.Equal(got, payload) {
			t.Fatalf("converged bytes = %q, want %q", got, payload)
		}
	})

	t.Run("Put_CorruptDuplicate_DrainVerify", func(t *testing.T) {
		payload := []byte("valid object survives a corrupt duplicate stream")
		seed := putInline(t, client, payload)
		corrupt := bytes.Clone(payload)
		corrupt[len(corrupt)-1] ^= 0xff
		result := putStream(t, client, headerFor(payload), chunks(corrupt, 7))
		if result.GetCode() != pb.PutCode_PUT_CODE_COMMITMENT_MISMATCH {
			t.Fatalf("corrupt duplicate code = %v, want COMMITMENT_MISMATCH", result.GetCode())
		}
		if got := fetchOne(t, client, seed.GetPayloadRef(), nil); !bytes.Equal(got, payload) {
			t.Fatalf("stored object changed: got %x, want %x", got, payload)
		}
	})

	t.Run("Put_Malformed", func(t *testing.T) {
		payload := []byte("malformed-case")
		header := headerFor(payload)
		tests := []struct {
			name string
			run  func(t *testing.T) *pb.PutPayloadResult
		}{
			{name: "bad hash", run: func(t *testing.T) *pb.PutPayloadResult {
				result, err := client.PutPayloadInline(context.Background(), &pb.PutPayloadInlineRequest{
					Header: &pb.PutPayloadHeader{PayloadHash: "0xBAD", PayloadLength: uint64(len(payload))}, Payload: payload,
				})
				if err != nil {
					t.Fatal(err)
				}
				return result
			}},
			{name: "zero length", run: func(t *testing.T) *pb.PutPayloadResult {
				zero := headerFor(nil)
				result, err := client.PutPayloadInline(context.Background(), &pb.PutPayloadInlineRequest{Header: zero})
				if err != nil {
					t.Fatal(err)
				}
				return result
			}},
			{name: "chunk before header", run: func(t *testing.T) *pb.PutPayloadResult {
				return putRawFrames(t, client, []*pb.PutPayloadFrame{chunkFrame(payload)})
			}},
			{name: "duplicate header", run: func(t *testing.T) *pb.PutPayloadResult {
				return putRawFrames(t, client, []*pb.PutPayloadFrame{headerFrame(header), headerFrame(header)})
			}},
			{name: "empty chunk", run: func(t *testing.T) *pb.PutPayloadResult {
				return putRawFrames(t, client, []*pb.PutPayloadFrame{headerFrame(header), chunkFrame(nil)})
			}},
			{name: "oversize chunk", run: func(t *testing.T) *pb.PutPayloadResult {
				large := bytes.Repeat([]byte("x"), int(suiteLimits.MaxChunkBytes)+1)
				return putRawFrames(t, client, []*pb.PutPayloadFrame{headerFrame(headerFor(large)), chunkFrame(large)})
			}},
		}
		for _, test := range tests {
			t.Run(test.name, func(t *testing.T) {
				result := test.run(t)
				if result.GetCode() != pb.PutCode_PUT_CODE_MALFORMED {
					t.Fatalf("code = %v, want MALFORMED", result.GetCode())
				}
				assertFailedPutHasNoRef(t, result)
			})
		}
	})

	t.Run("Put_TooLarge_InlineLimitExceeded", func(t *testing.T) {
		validHash := headerFor([]byte("x")).GetPayloadHash()
		tooLarge, err := client.PutPayloadInline(context.Background(), &pb.PutPayloadInlineRequest{
			Header: &pb.PutPayloadHeader{PayloadHash: validHash, PayloadLength: suiteLimits.MaxPayloadBytes + 1},
		})
		if err != nil {
			t.Fatal(err)
		}
		if tooLarge.GetCode() != pb.PutCode_PUT_CODE_TOO_LARGE {
			t.Fatalf("too-large code = %v, want TOO_LARGE", tooLarge.GetCode())
		}
		assertFailedPutHasNoRef(t, tooLarge)

		payload := patternedBytes("inline-limit", int(suiteLimits.MaxInlineBytes)+1)
		inlineLimit, err := client.PutPayloadInline(context.Background(), &pb.PutPayloadInlineRequest{
			Header: headerFor(payload), Payload: payload,
		})
		if err != nil {
			t.Fatal(err)
		}
		if inlineLimit.GetCode() != pb.PutCode_PUT_CODE_INLINE_LIMIT_EXCEEDED {
			t.Fatalf("inline-limit code = %v, want INLINE_LIMIT_EXCEEDED", inlineLimit.GetCode())
		}
		assertFailedPutHasNoRef(t, inlineLimit)
	})

	t.Run("Put_LengthOverflow_EarlyMismatch", func(t *testing.T) {
		payload := []byte("abc")
		result := putStream(t, client, headerFor(payload), [][]byte{[]byte("abcd")})
		if result.GetCode() != pb.PutCode_PUT_CODE_COMMITMENT_MISMATCH {
			t.Fatalf("overflow code = %v, want COMMITMENT_MISMATCH", result.GetCode())
		}
		assertFailedPutHasNoRef(t, result)
		after := putInline(t, client, payload)
		assertSuccessfulPut(t, after, false)
	})

	t.Run("Fetch_MultiSpec_Interleaved", func(t *testing.T) {
		const count = 8
		payloads := make([][]byte, count)
		specs := make([]*pb.FetchSpec, count)
		for index := 0; index < count; index++ {
			payloads[index] = patternedBytes(fmt.Sprintf("multi-%d", index), 100+index)
			stored := putStream(t, client, headerFor(payloads[index]), chunks(payloads[index], int(suiteLimits.MaxChunkBytes)))
			specs[index] = &pb.FetchSpec{PayloadRef: stored.GetPayloadRef()}
		}
		frames, err := fetchFrames(client, &pb.FetchPayloadsRequest{Specs: specs})
		if err != nil {
			t.Fatal(err)
		}
		results := validateFetchFrames(t, frames, specs)
		for index := range payloads {
			if results[index].code != pb.FetchCode_FETCH_CODE_OK || !bytes.Equal(results[index].data, payloads[index]) {
				t.Errorf("spec %d code=%v bytes=%d, want OK bytes=%d", index, results[index].code, len(results[index].data), len(payloads[index]))
			}
		}
	})

	t.Run("Fetch_SameRef_TwoRanges", func(t *testing.T) {
		payload := patternedBytes("same-ref-ranges", 80)
		stored := putStream(t, client, headerFor(payload), chunks(payload, 13))
		specs := []*pb.FetchSpec{
			{PayloadRef: stored.GetPayloadRef(), Range: &pb.PayloadRange{Offset: 4, Length: 17}},
			{PayloadRef: stored.GetPayloadRef(), Range: &pb.PayloadRange{Offset: 39, Length: 23}},
		}
		frames, err := fetchFrames(client, &pb.FetchPayloadsRequest{Specs: specs})
		if err != nil {
			t.Fatal(err)
		}
		results := validateFetchFrames(t, frames, specs)
		if !bytes.Equal(results[0].data, payload[4:21]) || !bytes.Equal(results[1].data, payload[39:62]) {
			t.Fatalf("same-ref ranges were not attributed by spec_index")
		}
	})

	t.Run("Fetch_Boundary", func(t *testing.T) {
		payload := []byte("0123456789abcdefghij")
		stored := putInline(t, client, payload)
		specs := []*pb.FetchSpec{
			{PayloadRef: stored.GetPayloadRef(), Range: &pb.PayloadRange{Offset: uint64(len(payload)), Length: 1}},
			{PayloadRef: stored.GetPayloadRef(), Range: &pb.PayloadRange{Offset: 13, Length: 100}},
			{PayloadRef: stored.GetPayloadRef(), Range: &pb.PayloadRange{Offset: 8, Length: 0}},
		}
		frames, err := fetchFrames(client, &pb.FetchPayloadsRequest{Specs: specs})
		if err != nil {
			t.Fatal(err)
		}
		results := validateFetchFrames(t, frames, specs)
		if results[0].code != pb.FetchCode_FETCH_CODE_OFFSET_OUT_OF_RANGE || results[0].begins != 0 || len(results[0].data) != 0 {
			t.Fatalf("offset==len result = %+v", results[0])
		}
		if results[1].code != pb.FetchCode_FETCH_CODE_OK || !bytes.Equal(results[1].data, payload[13:]) || results[1].served != uint64(len(payload)-13) {
			t.Fatalf("past-EOF range result = %+v", results[1])
		}
		if results[2].code != pb.FetchCode_FETCH_CODE_OK || !bytes.Equal(results[2].data, payload[8:]) || results[2].served != uint64(len(payload)-8) {
			t.Fatalf("length=0 range result = %+v", results[2])
		}
	})

	t.Run("Fetch_NotFound_PreFrame", func(t *testing.T) {
		missing := "opaque-ref-that-was-never-stored"
		specs := []*pb.FetchSpec{{PayloadRef: missing}}
		frames, err := fetchFrames(client, &pb.FetchPayloadsRequest{Specs: specs})
		if err != nil {
			t.Fatal(err)
		}
		results := validateFetchFrames(t, frames, specs)
		if len(frames) != 1 || results[0].code != pb.FetchCode_FETCH_CODE_NOT_FOUND || results[0].begins != 0 || len(results[0].data) != 0 {
			t.Fatalf("not-found frames = %+v", frames)
		}
	})

	t.Run("Fetch_RequestLevel_InvalidArgument", func(t *testing.T) {
		over := make([]*pb.FetchSpec, suiteLimits.MaxBatchRefs+1)
		for index := range over {
			over[index] = &pb.FetchSpec{PayloadRef: "non-empty"}
		}
		requests := map[string]*pb.FetchPayloadsRequest{
			"zero specs": {},
			"empty ref":  {Specs: []*pb.FetchSpec{{PayloadRef: ""}}},
			"over max":   {Specs: over},
		}
		for name, request := range requests {
			t.Run(name, func(t *testing.T) {
				frames, err := fetchFrames(client, request)
				if status.Code(err) != codes.InvalidArgument {
					t.Fatalf("error = %v, want INVALID_ARGUMENT", err)
				}
				if len(frames) != 0 {
					t.Fatalf("received %d frames before request error", len(frames))
				}
			})
		}
	})

	t.Run("Stat_Basics", func(t *testing.T) {
		stored := putInline(t, client, []byte("stat available"))
		missing := "another-opaque-ref-that-was-never-stored"
		result, err := client.StatPayloads(context.Background(), &pb.StatPayloadsRequest{
			PayloadRefs: []string{stored.GetPayloadRef(), missing, stored.GetPayloadRef()},
		})
		if err != nil {
			t.Fatal(err)
		}
		if len(result.GetStats()) != 3 {
			t.Fatalf("stats length = %d, want 3", len(result.GetStats()))
		}
		if result.GetStats()[0].GetCode() != pb.StatCode_STAT_CODE_OK || result.GetStats()[0].GetState() != pb.PayloadState_PAYLOAD_STATE_AVAILABLE ||
			result.GetStats()[1].GetCode() != pb.StatCode_STAT_CODE_NOT_FOUND ||
			result.GetStats()[2].GetCode() != pb.StatCode_STAT_CODE_OK {
			t.Fatalf("misaligned stats = %+v", result.GetStats())
		}

		over := make([]string, suiteLimits.MaxBatchRefs+1)
		for index := range over {
			over[index] = stored.GetPayloadRef()
		}
		invalid := map[string]*pb.StatPayloadsRequest{
			"zero refs": {},
			"empty ref": {PayloadRefs: []string{""}},
			"over max":  {PayloadRefs: over},
		}
		for name, request := range invalid {
			t.Run(name, func(t *testing.T) {
				if _, err := client.StatPayloads(context.Background(), request); status.Code(err) != codes.InvalidArgument {
					t.Fatalf("error = %v, want INVALID_ARGUMENT", err)
				}
			})
		}
	})

	t.Run("HashSilent_Behavioral", func(t *testing.T) {
		payload := []byte("hash-silent live response")
		stored := putInline(t, client, payload)
		frames, err := fetchFrames(client, &pb.FetchPayloadsRequest{Specs: []*pb.FetchSpec{{PayloadRef: stored.GetPayloadRef()}}})
		if err != nil {
			t.Fatal(err)
		}
		stats, err := client.StatPayloads(context.Background(), &pb.StatPayloadsRequest{PayloadRefs: []string{stored.GetPayloadRef()}})
		if err != nil {
			t.Fatal(err)
		}
		if got := validateFetchFrames(t, frames, []*pb.FetchSpec{{PayloadRef: stored.GetPayloadRef()}})[0].data; !bytes.Equal(got, payload) {
			t.Fatalf("live fetch bytes mismatch")
		}
		if len(stats.GetStats()) != 1 || stats.GetStats()[0].GetState() != pb.PayloadState_PAYLOAD_STATE_AVAILABLE {
			t.Fatalf("live stat = %+v", stats.GetStats())
		}
		for _, message := range []protoreflect.ProtoMessage{&pb.FetchBegin{}, &pb.FetchData{}, &pb.FetchEnd{}, &pb.PayloadStat{}} {
			fields := message.ProtoReflect().Descriptor().Fields()
			for _, forbidden := range []protoreflect.Name{"payload_hash", "payload_length"} {
				if fields.ByName(forbidden) != nil {
					t.Fatalf("%s unexpectedly exposes %s", message.ProtoReflect().Descriptor().FullName(), forbidden)
				}
			}
		}
	})

	t.Run("Pin_Validation", func(t *testing.T) {
		validKey := &pb.PinKey{HolderId: "arbiter", Purpose: pb.PinPurpose_PIN_PURPOSE_REPLAY, ScopeKey: "100"}
		over := make([]string, suiteLimits.MaxBatchRefs+1)
		for index := range over {
			over[index] = "non-empty"
		}
		requests := map[string]*pb.PinPayloadsRequest{
			"missing key":   {},
			"empty holder":  {Key: &pb.PinKey{Purpose: pb.PinPurpose_PIN_PURPOSE_REPLAY}, PayloadRefs: []string{"ref"}},
			"unspecified":   {Key: &pb.PinKey{HolderId: "arbiter"}, PayloadRefs: []string{"ref"}},
			"zero refs":     {Key: validKey},
			"over max refs": {Key: validKey, PayloadRefs: over},
		}
		for name, request := range requests {
			t.Run(name, func(t *testing.T) {
				if _, err := lifecycle.PinPayloads(context.Background(), request); status.Code(err) != codes.InvalidArgument {
					t.Fatalf("error = %v, want INVALID_ARGUMENT", err)
				}
			})
		}
	})

	t.Run("Pin_MixedRefs_Release_RePin", func(t *testing.T) {
		stored := putInline(t, client, []byte("pin lifecycle available payload"))
		missingPayload := []byte("pin lifecycle initially missing")
		missingHeader := headerFor(missingPayload)
		missingHash, err := hex.DecodeString(missingHeader.GetPayloadHash()[2:])
		if err != nil {
			t.Fatal(err)
		}
		var hash [32]byte
		copy(hash[:], missingHash)
		missingRef := core.MintRef(core.ContentID{Hash: hash, Length: missingHeader.GetPayloadLength()})
		key := &pb.PinKey{HolderId: "arbiter", Purpose: pb.PinPurpose_PIN_PURPOSE_REPLAY, ScopeKey: "101"}

		pinned, err := lifecycle.PinPayloads(context.Background(), &pb.PinPayloadsRequest{
			Key: key, PayloadRefs: []string{stored.GetPayloadRef(), missingRef},
		})
		if err != nil {
			t.Fatal(err)
		}
		if len(pinned.GetResults()) != 2 || pinned.GetResults()[0].GetCode() != pb.PinCode_PIN_CODE_OK ||
			pinned.GetResults()[1].GetCode() != pb.PinCode_PIN_CODE_NOT_FOUND || pinned.GetMessage() == "" {
			t.Fatalf("mixed pin = %+v", pinned)
		}

		for attempt := 0; attempt < 2; attempt++ {
			released, err := lifecycle.ReleasePins(context.Background(), &pb.ReleasePinsRequest{
				Key: key, AuthorityJws: "accepted-but-not-verified",
			})
			if err != nil || released.GetCode() != pb.ReleaseCode_RELEASE_CODE_OK {
				t.Fatalf("release %d = %+v, %v", attempt, released, err)
			}
		}
		if storedMissing := putInline(t, client, missingPayload); storedMissing.GetPayloadRef() != missingRef {
			t.Fatalf("repaired ref = %q, want %q", storedMissing.GetPayloadRef(), missingRef)
		}
		repinned, err := lifecycle.PinPayloads(context.Background(), &pb.PinPayloadsRequest{
			Key: key, PayloadRefs: []string{missingRef},
		})
		if err != nil || len(repinned.GetResults()) != 1 || repinned.GetResults()[0].GetCode() != pb.PinCode_PIN_CODE_OK {
			t.Fatalf("re-pin = %+v, %v", repinned, err)
		}

		unknown := &pb.PinKey{HolderId: "arbiter", Purpose: pb.PinPurpose_PIN_PURPOSE_AUDIT, ScopeKey: "unknown"}
		if released, err := lifecycle.ReleasePins(context.Background(), &pb.ReleasePinsRequest{Key: unknown}); err != nil || released.GetCode() != pb.ReleaseCode_RELEASE_CODE_OK {
			t.Fatalf("unknown release = %+v, %v", released, err)
		}
	})
}

// RunFaultCases adds the stage-3 fault-isolation and missing-object repair
// cases while preserving Run's connection-only API for external backends.
func RunFaultCases(t *testing.T, connection *grpc.ClientConn, faults *faultinject.Backend) {
	client := pb.NewPayloadStoreClient(connection)

	t.Run("Fetch_Internal_Isolation", func(t *testing.T) {
		const count = 8
		const faultyIndex = 3
		const failAfter = 23
		payloads := make([][]byte, count)
		specs := make([]*pb.FetchSpec, count)
		for index := range count {
			payloads[index] = patternedBytes(fmt.Sprintf("fault-isolation-%d", index), 80+index)
			stored := putStream(t, client, headerFor(payloads[index]), chunks(payloads[index], int(suiteLimits.MaxChunkBytes)))
			specs[index] = &pb.FetchSpec{PayloadRef: stored.GetPayloadRef()}
		}
		faultyID := blobIDForRef(t, specs[faultyIndex].GetPayloadRef())
		faults.SetReadFault(faultyID, failAfter)
		defer faults.SetReadFault(faultyID, -1)

		frames, err := fetchFrames(client, &pb.FetchPayloadsRequest{Specs: specs})
		if err != nil {
			t.Fatal(err)
		}
		results := validateFetchFrames(t, frames, specs)
		for index, result := range results {
			if index == faultyIndex {
				if result.code != pb.FetchCode_FETCH_CODE_INTERNAL || result.served != failAfter ||
					len(result.data) != failAfter || !bytes.Equal(result.data, payloads[index][:failAfter]) {
					t.Fatalf("faulty spec result = %+v", result)
				}
				continue
			}
			if result.code != pb.FetchCode_FETCH_CODE_OK || !bytes.Equal(result.data, payloads[index]) {
				t.Errorf("isolated spec %d = code %v bytes %d", index, result.code, len(result.data))
			}
		}
	})

	t.Run("Put_DedupeRepair", func(t *testing.T) {
		payload := []byte("out-of-band missing object repair")
		stored := putInline(t, client, payload)
		id := blobIDForRef(t, stored.GetPayloadRef())
		faults.SetStatMissing(id, true)

		missing, err := client.StatPayloads(context.Background(), &pb.StatPayloadsRequest{PayloadRefs: []string{stored.GetPayloadRef()}})
		if err != nil || len(missing.GetStats()) != 1 || missing.GetStats()[0].GetCode() != pb.StatCode_STAT_CODE_NOT_FOUND {
			t.Fatalf("injected missing stat = %+v, %v", missing, err)
		}
		repaired := putInline(t, client, payload)
		if repaired.GetPayloadRef() != stored.GetPayloadRef() || !repaired.GetDeduplicated() ||
			repaired.GetState() != pb.PayloadState_PAYLOAD_STATE_AVAILABLE {
			t.Fatalf("repair put = %+v, original = %+v", repaired, stored)
		}
		available, err := client.StatPayloads(context.Background(), &pb.StatPayloadsRequest{PayloadRefs: []string{stored.GetPayloadRef()}})
		if err != nil || len(available.GetStats()) != 1 || available.GetStats()[0].GetCode() != pb.StatCode_STAT_CODE_OK ||
			available.GetStats()[0].GetState() != pb.PayloadState_PAYLOAD_STATE_AVAILABLE {
			t.Fatalf("repaired stat = %+v, %v", available, err)
		}
		if got := fetchOne(t, client, stored.GetPayloadRef(), nil); !bytes.Equal(got, payload) {
			t.Fatalf("repaired bytes = %q, want %q", got, payload)
		}
	})
}

func blobIDForRef(t *testing.T, ref string) blob.ID {
	t.Helper()
	id, ok := core.ParseRef(ref)
	if !ok {
		t.Fatalf("invalid minted ref %q", ref)
	}
	return blob.ID{Hash: id.Hash, Length: id.Length}
}

type fetchResult struct {
	begins int
	ends   int
	data   []byte
	code   pb.FetchCode
	served uint64
}

func validateFetchFrames(t *testing.T, frames []*pb.FetchFrame, specs []*pb.FetchSpec) []fetchResult {
	t.Helper()
	results := make([]fetchResult, len(specs))
	states := make([]int, len(specs))
	nextOffset := make([]uint64, len(specs))
	for index, spec := range specs {
		if spec.GetRange() != nil {
			nextOffset[index] = spec.GetRange().GetOffset()
		}
	}
	for _, frame := range frames {
		switch body := frame.GetFrame().(type) {
		case *pb.FetchFrame_Begin:
			entry := body.Begin
			index := checkedSpecIndex(t, entry.GetSpecIndex(), specs)
			if states[index] != 0 || entry.GetPayloadRef() != specs[index].GetPayloadRef() {
				t.Fatalf("invalid Begin for spec %d in state %d: %+v", index, states[index], entry)
			}
			states[index] = 1
			results[index].begins++
		case *pb.FetchFrame_Data:
			entry := body.Data
			index := checkedSpecIndex(t, entry.GetSpecIndex(), specs)
			if states[index] != 1 || entry.GetPayloadRef() != specs[index].GetPayloadRef() {
				t.Fatalf("invalid Data for spec %d in state %d: %+v", index, states[index], entry)
			}
			if len(entry.GetChunk()) == 0 || uint64(len(entry.GetChunk())) > suiteLimits.MaxChunkBytes {
				t.Fatalf("invalid chunk length %d", len(entry.GetChunk()))
			}
			if entry.GetOffset() != nextOffset[index] {
				t.Fatalf("spec %d offset = %d, want %d", index, entry.GetOffset(), nextOffset[index])
			}
			nextOffset[index] += uint64(len(entry.GetChunk()))
			results[index].data = append(results[index].data, entry.GetChunk()...)
		case *pb.FetchFrame_End:
			entry := body.End
			index := checkedSpecIndex(t, entry.GetSpecIndex(), specs)
			if states[index] == 2 || entry.GetPayloadRef() != specs[index].GetPayloadRef() {
				t.Fatalf("invalid End for spec %d in state %d: %+v", index, states[index], entry)
			}
			states[index] = 2
			results[index].ends++
			results[index].code = entry.GetCode()
			results[index].served = entry.GetServedLength()
			if entry.GetServedLength() != uint64(len(results[index].data)) {
				t.Fatalf("spec %d served_length = %d, actual bytes = %d", index, entry.GetServedLength(), len(results[index].data))
			}
		default:
			t.Fatalf("empty or unknown FetchFrame: %+v", frame)
		}
	}
	for index := range specs {
		if states[index] != 2 || results[index].ends != 1 {
			t.Fatalf("spec %d ended %d times in state %d", index, results[index].ends, states[index])
		}
		if results[index].code == pb.FetchCode_FETCH_CODE_OK && results[index].begins != 1 {
			t.Fatalf("successful spec %d begins = %d, want 1", index, results[index].begins)
		}
	}
	return results
}

func checkedSpecIndex(t *testing.T, index uint32, specs []*pb.FetchSpec) int {
	t.Helper()
	if uint64(index) >= uint64(len(specs)) {
		t.Fatalf("spec_index %d outside request of length %d", index, len(specs))
	}
	return int(index)
}

func fetchOne(t *testing.T, client pb.PayloadStoreClient, ref string, requestedRange *pb.PayloadRange) []byte {
	t.Helper()
	specs := []*pb.FetchSpec{{PayloadRef: ref, Range: requestedRange}}
	frames, err := fetchFrames(client, &pb.FetchPayloadsRequest{Specs: specs})
	if err != nil {
		t.Fatal(err)
	}
	result := validateFetchFrames(t, frames, specs)[0]
	if result.code != pb.FetchCode_FETCH_CODE_OK {
		t.Fatalf("fetch code = %v, want OK", result.code)
	}
	return result.data
}

func fetchFrames(client pb.PayloadStoreClient, request *pb.FetchPayloadsRequest) ([]*pb.FetchFrame, error) {
	stream, err := client.FetchPayloads(context.Background(), request)
	if err != nil {
		return nil, err
	}
	var frames []*pb.FetchFrame
	for {
		frame, err := stream.Recv()
		if err == io.EOF {
			return frames, nil
		}
		if err != nil {
			return frames, err
		}
		frames = append(frames, frame)
	}
}

func putInline(t *testing.T, client pb.PayloadStoreClient, payload []byte) *pb.PutPayloadResult {
	t.Helper()
	result, err := client.PutPayloadInline(context.Background(), &pb.PutPayloadInlineRequest{
		Header:  headerFor(payload),
		Payload: payload,
	})
	if err != nil {
		t.Fatal(err)
	}
	if result.GetCode() != pb.PutCode_PUT_CODE_OK {
		t.Fatalf("inline put = %+v", result)
	}
	return result
}

func putStream(t *testing.T, client pb.PayloadStoreClient, header *pb.PutPayloadHeader, payloadChunks [][]byte) *pb.PutPayloadResult {
	t.Helper()
	frames := []*pb.PutPayloadFrame{headerFrame(header)}
	for _, chunk := range payloadChunks {
		frames = append(frames, chunkFrame(chunk))
	}
	return putRawFrames(t, client, frames)
}

func putRawFrames(t *testing.T, client pb.PayloadStoreClient, frames []*pb.PutPayloadFrame) *pb.PutPayloadResult {
	t.Helper()
	stream, err := client.PutPayload(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	for _, frame := range frames {
		if err := stream.Send(frame); err != nil {
			t.Fatal(err)
		}
	}
	result, err := stream.CloseAndRecv()
	if err != nil {
		t.Fatal(err)
	}
	return result
}

func headerFrame(header *pb.PutPayloadHeader) *pb.PutPayloadFrame {
	return &pb.PutPayloadFrame{Frame: &pb.PutPayloadFrame_Header{Header: header}}
}

func chunkFrame(chunk []byte) *pb.PutPayloadFrame {
	return &pb.PutPayloadFrame{Frame: &pb.PutPayloadFrame_Chunk{Chunk: chunk}}
}

func headerFor(payload []byte) *pb.PutPayloadHeader {
	hash := sha256.Sum256(payload)
	return &pb.PutPayloadHeader{
		PayloadHash:   "0x" + hex.EncodeToString(hash[:]),
		PayloadLength: uint64(len(payload)),
	}
}

func chunks(payload []byte, size int) [][]byte {
	var result [][]byte
	for len(payload) > 0 {
		length := min(len(payload), size)
		result = append(result, payload[:length])
		payload = payload[length:]
	}
	return result
}

func patternedBytes(seed string, length int) []byte {
	pattern := []byte(seed + "|")
	result := make([]byte, length)
	for index := range result {
		result[index] = pattern[index%len(pattern)]
	}
	return result
}

func assertSuccessfulPut(t *testing.T, result *pb.PutPayloadResult, deduplicated bool) {
	t.Helper()
	if result.GetCode() != pb.PutCode_PUT_CODE_OK || result.GetPayloadRef() == "" ||
		result.GetState() != pb.PayloadState_PAYLOAD_STATE_AVAILABLE || result.GetDeduplicated() != deduplicated {
		t.Fatalf("put result = %+v, want OK deduplicated=%t", result, deduplicated)
	}
	if result.GetMessage() != "" {
		t.Fatalf("successful put message = %q, want empty", result.GetMessage())
	}
	if result.GetLeaseExpiresUnixMs() <= uint64(time.Now().UnixMilli()) {
		t.Fatalf("lease expiry %d is not in the future", result.GetLeaseExpiresUnixMs())
	}
}

func assertFailedPutHasNoRef(t *testing.T, result *pb.PutPayloadResult) {
	t.Helper()
	if result.GetPayloadRef() != "" || result.GetState() != pb.PayloadState_PAYLOAD_STATE_UNSPECIFIED ||
		result.GetLeaseExpiresUnixMs() != 0 || result.GetDeduplicated() {
		t.Fatalf("failed put leaked success fields: %+v", result)
	}
}

func startServer(t *testing.T, backend blob.Backend, pins core.PinStore) (*grpc.ClientConn, func()) {
	t.Helper()
	listener := bufconn.Listen(4 << 20)
	grpcServer := grpc.NewServer()
	store, err := storegrpc.New(backend, storegrpc.Config{Limits: suiteLimits, PinStore: pins})
	if err != nil {
		t.Fatal(err)
	}
	store.Register(grpcServer)
	go func() {
		_ = grpcServer.Serve(listener)
	}()
	connection, err := grpc.NewClient(
		"passthrough:///stage2-conformance",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }),
	)
	if err != nil {
		grpcServer.Stop()
		listener.Close()
		t.Fatal(err)
	}
	return connection, func() {
		connection.Close()
		grpcServer.Stop()
		listener.Close()
	}
}
