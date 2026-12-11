// Command walkthrough drives a live da-store server through the da.proto
// contract step by step, snapshotting both GCS buckets between steps so every
// state transition is visible. It is a demo/verification harness, not a test.
package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"sort"
	"sync"
	"time"

	"cloud.google.com/go/storage"
	pb "github.com/sentioxyz/arbiter-proto/gen/pb"
	"github.com/sentioxyz/da-store/da/core"
	ctlgcs "github.com/sentioxyz/da-store/da/ctl/gcs"
	"google.golang.org/api/iterator"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

type objState struct {
	Size       int64
	Generation int64
	Metagen    int64
}

type world struct {
	store         pb.PayloadStoreClient
	life          pb.PayloadLifecycleClient
	gcs           *storage.Client
	payloadBucket string
	controlBucket string
	prev          map[string]objState
	step          int
}

func main() {
	payloadBucket := os.Args[1]
	controlBucket := os.Args[2]
	ctx := context.Background()

	dataConn, err := grpc.NewClient("127.0.0.1:19001", grpc.WithTransportCredentials(insecure.NewCredentials()))
	must(err, "dial data plane")
	ctlConn, err := grpc.NewClient("127.0.0.1:19002", grpc.WithTransportCredentials(insecure.NewCredentials()))
	must(err, "dial control plane")
	gcs, err := storage.NewClient(ctx)
	must(err, "gcs client")

	w := &world{
		store: pb.NewPayloadStoreClient(dataConn), life: pb.NewPayloadLifecycleClient(ctlConn),
		gcs: gcs, payloadBucket: payloadBucket, controlBucket: controlBucket,
		prev: map[string]objState{},
	}

	// ---------- Phase 0: limits ----------
	w.begin("GetStoreLimits — read the deployment limits")
	limits, err := w.store.GetStoreLimits(ctx, &pb.GetStoreLimitsRequest{})
	must(err, "GetStoreLimits")
	fmt.Printf("  RESULT: inline=%d chunk=%d batch=%d payload=%d lease=%dms\n",
		limits.GetMaxInlineBytes(), limits.GetMaxChunkBytes(), limits.GetMaxBatchRefs(),
		limits.GetMaxPayloadBytes(), limits.GetIngestLeaseMs())
	w.diff()

	// ---------- Phase 1: put ----------
	p1 := []byte("hello, Sentio DA layer!")
	w.begin("PutPayloadInline — first upload of P1 (%d B)", len(p1))
	first, err := w.store.PutPayloadInline(ctx, &pb.PutPayloadInlineRequest{Header: headerFor(p1), Payload: p1})
	must(err, "put P1")
	assert(first.GetCode() == pb.PutCode_PUT_CODE_OK && !first.GetDeduplicated(), "first put OK, dedup=false", first)
	refP1 := first.GetPayloadRef()
	fmt.Printf("  RESULT: code=OK ref=%s state=%v dedup=%v lease_expires=+%s\n",
		refP1, first.GetState(), first.GetDeduplicated(), leaseIn(first.GetLeaseExpiresUnixMs()))
	w.diff()

	w.begin("PutPayloadInline — replay of the same content (idempotent dedupe + lease refresh)")
	time.Sleep(1200 * time.Millisecond)
	second, err := w.store.PutPayloadInline(ctx, &pb.PutPayloadInlineRequest{Header: headerFor(p1), Payload: p1})
	must(err, "re-put P1")
	assert(second.GetCode() == pb.PutCode_PUT_CODE_OK && second.GetDeduplicated() && second.GetPayloadRef() == refP1,
		"dedupe returns original ref", second)
	assert(second.GetLeaseExpiresUnixMs() > first.GetLeaseExpiresUnixMs(), "lease refreshed forward", second.GetLeaseExpiresUnixMs())
	fmt.Printf("  RESULT: code=OK ref=same dedup=true lease moved forward %dms\n",
		second.GetLeaseExpiresUnixMs()-first.GetLeaseExpiresUnixMs())
	w.diff()

	w.begin("PutPayload(stream) — P1's header with the last byte flipped (corrupt duplicate)")
	corrupt := bytes.Clone(p1)
	corrupt[len(corrupt)-1] ^= 0xff
	res := w.putStream(ctx, headerFor(p1), chunkSlices(corrupt, 7))
	assert(res.GetCode() == pb.PutCode_PUT_CODE_COMMITMENT_MISMATCH && res.GetPayloadRef() == "", "COMMITMENT_MISMATCH, no ref", res)
	fmt.Printf("  RESULT: code=COMMITMENT_MISMATCH message=%q ref=empty\n", res.GetMessage())
	w.diff()

	p2 := patterned("stream-payload", 3500)
	w.begin("PutPayload(stream) — chunked upload of P2 (%d B, 1024B/chunk ×4)", len(p2))
	res = w.putStream(ctx, headerFor(p2), chunkSlices(p2, 1024))
	assert(res.GetCode() == pb.PutCode_PUT_CODE_OK && !res.GetDeduplicated(), "stream put OK", res)
	refP2 := res.GetPayloadRef()
	fmt.Printf("  RESULT: code=OK ref=%s state=%v\n", refP2, res.GetState())
	w.diff()

	w.begin("PutPayload(stream) — clean replay of P2 (retry after a broken stream: deduped at commit)")
	res = w.putStream(ctx, headerFor(p2), chunkSlices(p2, 1024))
	assert(res.GetCode() == pb.PutCode_PUT_CODE_OK && res.GetDeduplicated() && res.GetPayloadRef() == refP2,
		"stream dedupe returns original ref", res)
	fmt.Printf("  RESULT: code=OK dedup=true ref=same\n")
	w.diff()

	w.begin("PutPayload — six malformed requests → PUT_CODE_MALFORMED")
	badHash, err := w.store.PutPayloadInline(ctx, &pb.PutPayloadInlineRequest{
		Header: &pb.PutPayloadHeader{PayloadHash: "0xBAD", PayloadLength: 3}, Payload: []byte("abc")})
	must(err, "bad hash")
	zeroLen, err := w.store.PutPayloadInline(ctx, &pb.PutPayloadInlineRequest{Header: headerFor(nil)})
	must(err, "zero len")
	chunkFirst := w.putFrames(ctx, chunkFrame([]byte("x")))
	dupHeader := w.putFrames(ctx, headerFrame(headerFor(p1)), headerFrame(headerFor(p1)))
	emptyChunk := w.putFrames(ctx, headerFrame(headerFor(p1)), chunkFrame(nil))
	over := patterned("oversize", 1025)
	overChunk := w.putFrames(ctx, headerFrame(headerFor(over)), chunkFrame(over))
	for name, r := range map[string]*pb.PutPayloadResult{
		"bad-hash": badHash, "zero-length": zeroLen, "chunk-before-header": chunkFirst,
		"duplicate-header": dupHeader, "empty-chunk": emptyChunk, "oversize-chunk": overChunk,
	} {
		assert(r.GetCode() == pb.PutCode_PUT_CODE_MALFORMED && r.GetPayloadRef() == "", "malformed "+name, r)
		fmt.Printf("  RESULT[%s]: MALFORMED %q\n", name, r.GetMessage())
	}
	w.diff()

	w.begin("PutPayloadInline — 4097B, over the inline limit → INLINE_LIMIT_EXCEEDED")
	big := patterned("inline-limit", 4097)
	res, err = w.store.PutPayloadInline(ctx, &pb.PutPayloadInlineRequest{Header: headerFor(big), Payload: big})
	must(err, "inline over")
	assert(res.GetCode() == pb.PutCode_PUT_CODE_INLINE_LIMIT_EXCEEDED, "INLINE_LIMIT_EXCEEDED", res)
	fmt.Printf("  RESULT: code=INLINE_LIMIT_EXCEEDED message=%q\n", res.GetMessage())

	w.begin("PutPayloadInline — declares 65537B, over the payload hard cap → TOO_LARGE")
	res, err = w.store.PutPayloadInline(ctx, &pb.PutPayloadInlineRequest{
		Header: &pb.PutPayloadHeader{PayloadHash: headerFor(p1).GetPayloadHash(), PayloadLength: 65537}})
	must(err, "too large")
	assert(res.GetCode() == pb.PutCode_PUT_CODE_TOO_LARGE, "TOO_LARGE", res)
	fmt.Printf("  RESULT: code=TOO_LARGE message=%q\n", res.GetMessage())
	w.diff()

	p3 := []byte("eight concurrent racers, one immutable object")
	w.begin("PutPayloadInline ×8 concurrent — a race on one content identity (the real GCS DoesNotExist precondition picks the single winner)")
	results := make([]*pb.PutPayloadResult, 8)
	errs := make([]error, 8)
	startGate := make(chan struct{})
	var wg sync.WaitGroup
	for i := range results {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-startGate
			results[i], errs[i] = w.store.PutPayloadInline(ctx, &pb.PutPayloadInlineRequest{Header: headerFor(p3), Payload: p3})
		}(i)
	}
	close(startGate)
	wg.Wait()
	winners, refP3 := 0, ""
	for i, r := range results {
		must(errs[i], "racer")
		assert(r.GetCode() == pb.PutCode_PUT_CODE_OK, "racer OK", r)
		if !r.GetDeduplicated() {
			winners++
		}
		if refP3 == "" {
			refP3 = r.GetPayloadRef()
		}
		assert(r.GetPayloadRef() == refP3, "all racers same ref", r)
	}
	fmt.Printf("  RESULT: 8/8 OK, all return the same ref, non-deduplicated winners=%d\n", winners)
	assert(winners == 1, "exactly one winner", winners)
	w.diff()

	// ---------- Phase 2: fetch ----------
	w.begin("FetchPayloads — P1+P2+P3 on one stream, the client verifies the hashes (hash-silent trust model)")
	frames, err := w.fetch(ctx, &pb.FetchPayloadsRequest{Specs: []*pb.FetchSpec{
		{PayloadRef: refP1}, {PayloadRef: refP2}, {PayloadRef: refP3}}})
	must(err, "fetch 3 specs")
	order, data, ends := frameSummary(frames)
	fmt.Printf("  frame order: %s\n", order)
	for i, want := range [][]byte{p1, p2, p3} {
		assert(ends[i].GetCode() == pb.FetchCode_FETCH_CODE_OK, "spec OK", ends[i])
		assert(bytes.Equal(data[i], want), "bytes roundtrip", i)
		sum := sha256.Sum256(data[i])
		assert("0x"+hex.EncodeToString(sum[:]) == headerFor(want).GetPayloadHash(), "client-side hash verify", i)
		fmt.Printf("  spec%d: %dB served=%d client sha256 check ✓ (the server asserts no hash at any point)\n", i, len(data[i]), ends[i].GetServedLength())
	}
	w.diff()

	w.begin("FetchPayloads — two ranges of one ref, attributed by spec_index")
	frames, err = w.fetch(ctx, &pb.FetchPayloadsRequest{Specs: []*pb.FetchSpec{
		{PayloadRef: refP2, Range: &pb.PayloadRange{Offset: 100, Length: 50}},
		{PayloadRef: refP2, Range: &pb.PayloadRange{Offset: 3000, Length: 400}}}})
	must(err, "two ranges")
	_, data, ends = frameSummary(frames)
	assert(bytes.Equal(data[0], p2[100:150]) && bytes.Equal(data[1], p2[3000:3400]), "range slices", nil)
	fmt.Printf("  RESULT: spec0=[100,150) %dB ✓  spec1=[3000,3400) %dB ✓\n", len(data[0]), len(data[1]))

	w.begin("FetchPayloads — boundaries: offset==len / past EOF / length=0")
	frames, err = w.fetch(ctx, &pb.FetchPayloadsRequest{Specs: []*pb.FetchSpec{
		{PayloadRef: refP1, Range: &pb.PayloadRange{Offset: uint64(len(p1)), Length: 1}},
		{PayloadRef: refP1, Range: &pb.PayloadRange{Offset: 10, Length: 9999}},
		{PayloadRef: refP1, Range: &pb.PayloadRange{Offset: 5, Length: 0}}}})
	must(err, "boundary")
	_, data, ends = frameSummary(frames)
	assert(ends[0].GetCode() == pb.FetchCode_FETCH_CODE_OFFSET_OUT_OF_RANGE && len(data[0]) == 0, "offset==len", ends[0])
	assert(ends[1].GetCode() == pb.FetchCode_FETCH_CODE_OK && bytes.Equal(data[1], p1[10:]), "past-EOF truncates", ends[1])
	assert(ends[2].GetCode() == pb.FetchCode_FETCH_CODE_OK && bytes.Equal(data[2], p1[5:]), "length=0 to EOF", ends[2])
	fmt.Printf("  RESULT: spec0=OFFSET_OUT_OF_RANGE (no data frames)  spec1=OK truncated at EOF served=%d  spec2=OK to the end served=%d\n",
		ends[1].GetServedLength(), ends[2].GetServedLength())

	w.begin("FetchPayloads — ref never stored → End(NOT_FOUND) with no Begin")
	ghost := core.MintRef(core.ContentID{Hash: sha256.Sum256([]byte("never-stored")), Length: 99})
	frames, err = w.fetch(ctx, &pb.FetchPayloadsRequest{Specs: []*pb.FetchSpec{{PayloadRef: ghost}}})
	must(err, "ghost fetch")
	assert(len(frames) == 1 && frames[0].GetEnd().GetCode() == pb.FetchCode_FETCH_CODE_NOT_FOUND, "pre-frame NOT_FOUND", frames)
	fmt.Printf("  RESULT: one frame only: End{code=NOT_FOUND, message=%q}\n", frames[0].GetEnd().GetMessage())

	w.begin("FetchPayloads — malformed request → gRPC INVALID_ARGUMENT, no frames")
	for name, req := range map[string]*pb.FetchPayloadsRequest{
		"zero-specs": {},
		"empty-ref":  {Specs: []*pb.FetchSpec{{PayloadRef: ""}}},
		"9-specs(>8)": {Specs: func() []*pb.FetchSpec {
			s := make([]*pb.FetchSpec, 9)
			for i := range s {
				s[i] = &pb.FetchSpec{PayloadRef: refP1}
			}
			return s
		}()},
	} {
		frames, err := w.fetch(ctx, req)
		assert(status.Code(err) == codes.InvalidArgument && len(frames) == 0, "IA "+name, err)
		fmt.Printf("  RESULT[%s]: INVALID_ARGUMENT, 0 frames\n", name)
	}
	w.diff()

	// ---------- Phase 3: stat ----------
	w.begin("StatPayloads — [P1, ghost ref, P2] aligned by position")
	stats, err := w.store.StatPayloads(ctx, &pb.StatPayloadsRequest{PayloadRefs: []string{refP1, ghost, refP2}})
	must(err, "stat")
	s := stats.GetStats()
	assert(len(s) == 3 &&
		s[0].GetCode() == pb.StatCode_STAT_CODE_OK && s[0].GetState() == pb.PayloadState_PAYLOAD_STATE_AVAILABLE &&
		s[1].GetCode() == pb.StatCode_STAT_CODE_NOT_FOUND &&
		s[2].GetCode() == pb.StatCode_STAT_CODE_OK, "aligned stats", s)
	fmt.Printf("  RESULT: [OK/AVAILABLE, NOT_FOUND, OK/AVAILABLE] — one per request index, with no hash or length\n")
	w.diff()

	// ---------- Phase 4: lifecycle ①-⑧ ----------
	seqKey := &pb.PinKey{HolderId: "arbiter", Purpose: pb.PinPurpose_PIN_PURPOSE_SEQUENCED, ScopeKey: "42"}
	w.begin("③ PinPayloads(SEQUENCED, scope=statement_seq 42, [P1]) — custody handoff before the ack")
	pinned, err := w.life.PinPayloads(ctx, &pb.PinPayloadsRequest{Key: seqKey, PayloadRefs: []string{refP1}})
	must(err, "pin SEQUENCED")
	assert(pinned.GetResults()[0].GetCode() == pb.PinCode_PIN_CODE_OK, "SEQUENCED pin OK", pinned)
	fmt.Printf("  RESULT: PIN_CODE_OK — the pin is durable; only now may SubmitStatement be acked\n")
	w.diff()

	replayKey := &pb.PinKey{HolderId: "arbiter", Purpose: pb.PinPurpose_PIN_PURPOSE_REPLAY, ScopeKey: "7"}
	w.begin("④ sealing a block: make PinPayloads(REPLAY, scope=block 7, [P1,P2]) durable first, then ReleasePins(SEQUENCED)")
	pinned, err = w.life.PinPayloads(ctx, &pb.PinPayloadsRequest{Key: replayKey, PayloadRefs: []string{refP1, refP2}})
	must(err, "pin REPLAY")
	assert(pinned.GetResults()[0].GetCode() == pb.PinCode_PIN_CODE_OK && pinned.GetResults()[1].GetCode() == pb.PinCode_PIN_CODE_OK, "REPLAY pin OK", pinned)
	rel, err := w.life.ReleasePins(ctx, &pb.ReleasePinsRequest{Key: seqKey})
	must(err, "release SEQUENCED")
	assert(rel.GetCode() == pb.ReleaseCode_RELEASE_CODE_OK, "release OK", rel)
	fmt.Printf("  RESULT: REPLAY pin OK ×2 → SEQUENCED released — P1 has at least one durable hold at every moment\n")
	w.diff()

	w.begin("Idempotent re-pin — replaying the same (key, refs) is a no-op")
	genBefore := w.controlGen(ctx, replayKey)
	pinned, err = w.life.PinPayloads(ctx, &pb.PinPayloadsRequest{Key: replayKey, PayloadRefs: []string{refP1, refP2}})
	must(err, "idempotent re-pin")
	assert(pinned.GetResults()[0].GetCode() == pb.PinCode_PIN_CODE_OK, "re-pin OK", pinned)
	genAfter := w.controlGen(ctx, replayKey)
	fmt.Printf("  RESULT: OK; control object generation %d → %d (%s)\n", genBefore, genAfter,
		map[bool]string{true: "not rewritten — a true no-op", false: "rewritten once"}[genBefore == genAfter])
	w.diff()

	w.begin("Union re-pin — the REPLAY pin gains P3 (add-only, never shrinks)")
	pinned, err = w.life.PinPayloads(ctx, &pb.PinPayloadsRequest{Key: replayKey, PayloadRefs: []string{refP3}})
	must(err, "union re-pin")
	assert(pinned.GetResults()[0].GetCode() == pb.PinCode_PIN_CODE_OK, "union OK", pinned)
	w.diff()

	w.begin("Mixed pin — [P1, ghost ref] → isolated per ref: OK + NOT_FOUND")
	pinned, err = w.life.PinPayloads(ctx, &pb.PinPayloadsRequest{Key: replayKey, PayloadRefs: []string{refP1, ghost}})
	must(err, "mixed pin")
	assert(pinned.GetResults()[0].GetCode() == pb.PinCode_PIN_CODE_OK &&
		pinned.GetResults()[1].GetCode() == pb.PinCode_PIN_CODE_NOT_FOUND && pinned.GetMessage() != "", "mixed isolation", pinned)
	fmt.Printf("  RESULT: [OK, NOT_FOUND] request message=%q\n", pinned.GetMessage())
	w.diff()

	auditKey := &pb.PinKey{HolderId: "arbiter", Purpose: pb.PinPurpose_PIN_PURPOSE_AUDIT, ScopeKey: "7"}
	w.begin("⑥ past the safety watermark: make Pin(AUDIT, block 7) durable first, then Release(REPLAY)")
	pinned, err = w.life.PinPayloads(ctx, &pb.PinPayloadsRequest{Key: auditKey, PayloadRefs: []string{refP1, refP2, refP3}})
	must(err, "pin AUDIT")
	rel, err = w.life.ReleasePins(ctx, &pb.ReleasePinsRequest{Key: replayKey})
	must(err, "release REPLAY")
	assert(rel.GetCode() == pb.ReleaseCode_RELEASE_CODE_OK, "release REPLAY OK", rel)
	fmt.Printf("  RESULT: AUDIT pin ×3 OK → REPLAY released\n")
	w.diff()

	w.begin("⑦ end of the audit window: Release(AUDIT); release again (idempotent); release an unknown key (also OK)")
	rel, err = w.life.ReleasePins(ctx, &pb.ReleasePinsRequest{Key: auditKey})
	must(err, "release AUDIT")
	rel2, err := w.life.ReleasePins(ctx, &pb.ReleasePinsRequest{Key: auditKey})
	must(err, "double release")
	ghostKey := &pb.PinKey{HolderId: "arbiter", Purpose: pb.PinPurpose_PIN_PURPOSE_ARCHIVE, ScopeKey: "never-existed"}
	rel3, err := w.life.ReleasePins(ctx, &pb.ReleasePinsRequest{Key: ghostKey})
	must(err, "ghost release")
	assert(rel.GetCode() == pb.ReleaseCode_RELEASE_CODE_OK && rel2.GetCode() == pb.ReleaseCode_RELEASE_CODE_OK &&
		rel3.GetCode() == pb.ReleaseCode_RELEASE_CODE_OK, "all releases OK", nil)
	fmt.Printf("  RESULT: OK / OK (idempotent) / OK (unknown key) — a release is a permission, not a delete command\n")
	w.diff()

	w.begin("Re-pin after release — revived with a higher epoch (the RELEASED→re-pin recovery path)")
	pinned, err = w.life.PinPayloads(ctx, &pb.PinPayloadsRequest{Key: replayKey, PayloadRefs: []string{refP2}})
	must(err, "epoch re-pin")
	assert(pinned.GetResults()[0].GetCode() == pb.PinCode_PIN_CODE_OK, "epoch re-pin OK", pinned)
	w.diff()

	w.begin("PinPayloads — malformed request → gRPC INVALID_ARGUMENT")
	for name, req := range map[string]*pb.PinPayloadsRequest{
		"empty-holder":        {Key: &pb.PinKey{Purpose: pb.PinPurpose_PIN_PURPOSE_REPLAY}, PayloadRefs: []string{refP1}},
		"unspecified-purpose": {Key: &pb.PinKey{HolderId: "arbiter"}, PayloadRefs: []string{refP1}},
		"zero-refs":           {Key: replayKey},
	} {
		_, err := w.life.PinPayloads(ctx, req)
		assert(status.Code(err) == codes.InvalidArgument, "IA "+name, err)
		fmt.Printf("  RESULT[%s]: INVALID_ARGUMENT\n", name)
	}
	w.diff()

	// ---------- Phase 5: final ----------
	w.begin("Final inventory — v1 never deletes: payload objects only accumulate, pin records keep the full audit trail")
	w.dumpAll(ctx)
	fmt.Println("\nWALKTHROUGH COMPLETE ✓")
}

func (w *world) begin(format string, args ...any) {
	w.step++
	fmt.Printf("\n━━ STEP %02d │ %s\n", w.step, fmt.Sprintf(format, args...))
}

// diff snapshots both buckets and prints what changed since the last call.
func (w *world) diff() {
	ctx := context.Background()
	cur := map[string]objState{}
	for _, b := range []struct{ tag, name string }{{"payload", w.payloadBucket}, {"control", w.controlBucket}} {
		it := w.gcs.Bucket(b.name).Objects(ctx, nil)
		for {
			attrs, err := it.Next()
			if err == iterator.Done {
				break
			}
			must(err, "list "+b.name)
			cur[b.tag+"/"+attrs.Name] = objState{Size: attrs.Size, Generation: attrs.Generation, Metagen: attrs.Metageneration}
		}
	}
	var lines []string
	for name, st := range cur {
		prev, existed := w.prev[name]
		switch {
		case !existed:
			lines = append(lines, fmt.Sprintf("  GCS + %-72s %4dB gen=%d", name, st.Size, st.Generation))
			if rec := w.pinJSON(ctx, name); rec != "" {
				lines = append(lines, "        └ "+rec)
			}
		case prev != st:
			lines = append(lines, fmt.Sprintf("  GCS ~ %-72s %4dB gen=%d→%d", name, st.Size, prev.Generation, st.Generation))
			if rec := w.pinJSON(ctx, name); rec != "" {
				lines = append(lines, "        └ "+rec)
			}
		}
	}
	for name := range w.prev {
		if _, ok := cur[name]; !ok {
			lines = append(lines, "  GCS - "+name+"  (deleted!! must not happen in v1)")
		}
	}
	sort.Strings(lines)
	if len(lines) == 0 {
		fmt.Println("  GCS = neither bucket changed")
	} else {
		for _, l := range lines {
			fmt.Println(l)
		}
	}
	w.prev = cur
}

// pinJSON returns the decoded pin record for control-bucket objects.
func (w *world) pinJSON(ctx context.Context, key string) string {
	const prefix = "control/"
	if len(key) < len(prefix) || key[:len(prefix)] != prefix {
		return ""
	}
	r, err := w.gcs.Bucket(w.controlBucket).Object(key[len(prefix):]).NewReader(ctx)
	if err != nil {
		return "read error: " + err.Error()
	}
	defer r.Close()
	raw, err := io.ReadAll(r)
	if err != nil {
		return "read error: " + err.Error()
	}
	var rec struct {
		Holder  string   `json:"holder"`
		Purpose int32    `json:"purpose"`
		Scope   string   `json:"scope"`
		Epoch   int64    `json:"epoch"`
		State   string   `json:"state"`
		Refs    []string `json:"refs"`
	}
	if err := json.Unmarshal(raw, &rec); err != nil {
		return string(raw)
	}
	refs := make([]string, len(rec.Refs))
	for i, ref := range rec.Refs {
		refs[i] = shorten(ref)
	}
	return fmt.Sprintf("record{holder=%s purpose=%s scope=%s epoch=%d state=%s refs=%v}",
		rec.Holder, pb.PinPurpose_name[rec.Purpose], rec.Scope, rec.Epoch, rec.State, refs)
}

func (w *world) controlGen(ctx context.Context, key *pb.PinKey) int64 {
	name := ctlgcs.ObjectName(core.PinKey{HolderID: key.GetHolderId(), Purpose: key.GetPurpose(), ScopeKey: key.GetScopeKey()})
	attrs, err := w.gcs.Bucket(w.controlBucket).Object(name).Attrs(ctx)
	must(err, "control attrs")
	return attrs.Generation
}

func (w *world) dumpAll(ctx context.Context) {
	for _, b := range []struct{ tag, name string }{{"payload", w.payloadBucket}, {"control", w.controlBucket}} {
		fmt.Printf("  [%s bucket]\n", b.tag)
		it := w.gcs.Bucket(b.name).Objects(ctx, nil)
		for {
			attrs, err := it.Next()
			if err == iterator.Done {
				break
			}
			must(err, "list")
			fmt.Printf("    %-72s %5dB gen=%d\n", attrs.Name, attrs.Size, attrs.Generation)
			if rec := w.pinJSON(ctx, b.tag+"/"+attrs.Name); rec != "" {
				fmt.Println("      └ " + rec)
			}
		}
	}
}

func (w *world) putStream(ctx context.Context, header *pb.PutPayloadHeader, chunks [][]byte) *pb.PutPayloadResult {
	frames := []*pb.PutPayloadFrame{headerFrame(header)}
	for _, c := range chunks {
		frames = append(frames, chunkFrame(c))
	}
	return w.putFrames(ctx, frames...)
}

func (w *world) putFrames(ctx context.Context, frames ...*pb.PutPayloadFrame) *pb.PutPayloadResult {
	stream, err := w.store.PutPayload(ctx)
	must(err, "open put stream")
	for _, f := range frames {
		if err := stream.Send(f); err != nil {
			break // server may close early; result still comes from CloseAndRecv
		}
	}
	res, err := stream.CloseAndRecv()
	must(err, "put CloseAndRecv")
	return res
}

func (w *world) fetch(ctx context.Context, req *pb.FetchPayloadsRequest) ([]*pb.FetchFrame, error) {
	stream, err := w.store.FetchPayloads(ctx, req)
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

// frameSummary renders the wire order and reassembles per-spec bytes.
func frameSummary(frames []*pb.FetchFrame) (order string, data map[int][]byte, ends map[int]*pb.FetchEnd) {
	data, ends = map[int][]byte{}, map[int]*pb.FetchEnd{}
	for _, f := range frames {
		switch body := f.GetFrame().(type) {
		case *pb.FetchFrame_Begin:
			order += fmt.Sprintf("B%d ", body.Begin.GetSpecIndex())
		case *pb.FetchFrame_Data:
			i := int(body.Data.GetSpecIndex())
			order += fmt.Sprintf("D%d ", i)
			data[i] = append(data[i], body.Data.GetChunk()...)
		case *pb.FetchFrame_End:
			i := int(body.End.GetSpecIndex())
			order += fmt.Sprintf("E%d ", i)
			ends[i] = body.End
		}
	}
	return order, data, ends
}

func headerFor(payload []byte) *pb.PutPayloadHeader {
	sum := sha256.Sum256(payload)
	return &pb.PutPayloadHeader{PayloadHash: "0x" + hex.EncodeToString(sum[:]), PayloadLength: uint64(len(payload))}
}

func headerFrame(h *pb.PutPayloadHeader) *pb.PutPayloadFrame {
	return &pb.PutPayloadFrame{Frame: &pb.PutPayloadFrame_Header{Header: h}}
}

func chunkFrame(c []byte) *pb.PutPayloadFrame {
	return &pb.PutPayloadFrame{Frame: &pb.PutPayloadFrame_Chunk{Chunk: c}}
}

func chunkSlices(payload []byte, size int) [][]byte {
	var out [][]byte
	for len(payload) > 0 {
		n := min(len(payload), size)
		out = append(out, payload[:n])
		payload = payload[n:]
	}
	return out
}

func patterned(seed string, n int) []byte {
	p := []byte(seed + "|")
	out := make([]byte, n)
	for i := range out {
		out[i] = p[i%len(p)]
	}
	return out
}

func shorten(ref string) string {
	if len(ref) > 24 {
		return ref[:20] + "…" + ref[len(ref)-4:]
	}
	return ref
}

func leaseIn(unixMS uint64) time.Duration {
	return time.Duration(int64(unixMS)-time.Now().UnixMilli()) * time.Millisecond
}

func must(err error, what string) {
	if err != nil {
		fmt.Printf("✗ FATAL at %s: %v\n", what, err)
		os.Exit(1)
	}
}

func assert(ok bool, what string, got any) {
	if !ok {
		fmt.Printf("✗ CONTRACT VIOLATION: %s — got %+v\n", what, got)
		os.Exit(1)
	}
}
