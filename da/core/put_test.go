package core

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/sentioxyz/da-store/da/blob"
	"github.com/sentioxyz/da-store/da/blob/mem"
)

func TestPutInlineAndDedupe(t *testing.T) {
	backend := mem.New()
	engine := testPutEngine(backend)
	payload := []byte("inline payload")
	header := headerFor(payload)

	first, err := engine.PutInline(context.Background(), header, payload)
	if err != nil {
		t.Fatal(err)
	}
	if first.Code != PutCodeOK || first.Deduplicated || first.PayloadRef == "" {
		t.Fatalf("first put = %+v", first)
	}
	second, err := engine.PutInline(context.Background(), header, payload)
	if err != nil {
		t.Fatal(err)
	}
	if second.Code != PutCodeOK || !second.Deduplicated || second.PayloadRef != first.PayloadRef {
		t.Fatalf("dedupe put = %+v, first = %+v", second, first)
	}
}

func TestPutHeaderValidationPrecedence(t *testing.T) {
	engine := NewPutEngine(mem.New(), Limits{
		MaxInlineBytes:  4,
		MaxChunkBytes:   4,
		MaxPayloadBytes: 8,
	})
	validHash := "0x" + strings.Repeat("0", 64)
	tests := []struct {
		name   string
		header *PutHeader
		want   PutCode
	}{
		{name: "nil", want: PutCodeMalformed},
		{name: "bad hash before too large", header: &PutHeader{PayloadHash: "bad", PayloadLength: 9}, want: PutCodeMalformed},
		{name: "zero length", header: &PutHeader{PayloadHash: validHash}, want: PutCodeMalformed},
		{name: "too large before inline", header: &PutHeader{PayloadHash: validHash, PayloadLength: 9}, want: PutCodeTooLarge},
		{name: "inline limit", header: &PutHeader{PayloadHash: validHash, PayloadLength: 5}, want: PutCodeInlineLimitExceeded},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, err := engine.PutInline(context.Background(), test.header, []byte("x"))
			if err != nil {
				t.Fatal(err)
			}
			if got.Code != test.want {
				t.Fatalf("code = %v, want %v (%+v)", got.Code, test.want, got)
			}
		})
	}

	got, err := engine.PutInline(context.Background(), &PutHeader{PayloadHash: validHash, PayloadLength: 1}, []byte("12345"))
	if err != nil {
		t.Fatal(err)
	}
	if got.Code != PutCodeInlineLimitExceeded {
		t.Fatalf("actual inline overflow code = %v, want INLINE_LIMIT_EXCEEDED", got.Code)
	}
}

func TestPutStreamFrameValidation(t *testing.T) {
	engine := testPutEngine(mem.New())
	payload := []byte("abcdef")
	header := headerFor(payload)
	tests := []struct {
		name   string
		frames []PutFrame
	}{
		{name: "missing header"},
		{name: "chunk first", frames: []PutFrame{{Kind: PutFrameChunk, Chunk: payload}}},
		{name: "nil header", frames: []PutFrame{{Kind: PutFrameHeader}}},
		{name: "duplicate header", frames: []PutFrame{{Kind: PutFrameHeader, Header: header}, {Kind: PutFrameHeader, Header: header}}},
		{name: "empty chunk", frames: []PutFrame{{Kind: PutFrameHeader, Header: header}, {Kind: PutFrameChunk}}},
		{name: "oversize chunk", frames: []PutFrame{{Kind: PutFrameHeader, Header: header}, {Kind: PutFrameChunk, Chunk: bytes.Repeat([]byte("x"), 9)}}},
		{name: "empty oneof", frames: []PutFrame{{Kind: PutFrameHeader, Header: header}, {Kind: PutFrameInvalid}}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, err := engine.PutStream(context.Background(), frameReceiver(test.frames))
			if err != nil {
				t.Fatal(err)
			}
			if got.Code != PutCodeMalformed {
				t.Fatalf("code = %v, want MALFORMED (%+v)", got.Code, got)
			}
		})
	}
}

func TestPutUploadOverflowAbortsEarly(t *testing.T) {
	backend := &recordingBackend{}
	engine := testPutEngine(backend)
	payload := []byte("abc")
	header := headerFor(payload)
	var calls atomic.Int32
	recv := func() (PutFrame, error) {
		switch calls.Add(1) {
		case 1:
			return PutFrame{Kind: PutFrameHeader, Header: header}, nil
		case 2:
			return PutFrame{Kind: PutFrameChunk, Chunk: []byte("abcd")}, nil
		default:
			return PutFrame{}, errors.New("must not drain after upload overflow")
		}
	}
	got, err := engine.PutStream(context.Background(), recv)
	if err != nil {
		t.Fatal(err)
	}
	if got.Code != PutCodeCommitmentMismatch || calls.Load() != 2 || !backend.writer.aborted {
		t.Fatalf("result=%+v calls=%d writer=%+v", got, calls.Load(), backend.writer)
	}
}

func TestPutCorruptDedupeDrainsThenRejects(t *testing.T) {
	inner := mem.New()
	engine := testPutEngine(inner)
	payload := []byte("correct")
	header := headerFor(payload)
	if got, err := engine.PutInline(context.Background(), header, payload); err != nil || got.Code != PutCodeOK {
		t.Fatalf("seed = %+v, %v", got, err)
	}

	bad := []byte("corrupt")
	frames := []PutFrame{
		{Kind: PutFrameHeader, Header: header},
		{Kind: PutFrameChunk, Chunk: bad[:3]},
		{Kind: PutFrameChunk, Chunk: bad[3:]},
	}
	var calls atomic.Int32
	recv := frameReceiverCounting(frames, &calls)
	got, err := engine.PutStream(context.Background(), recv)
	if err != nil {
		t.Fatal(err)
	}
	if got.Code != PutCodeCommitmentMismatch || calls.Load() != int32(len(frames)+1) {
		t.Fatalf("result=%+v receive calls=%d", got, calls.Load())
	}
}

func TestPutAlreadyExistsRequiresFinalStat(t *testing.T) {
	payload := []byte("loser")
	header := headerFor(payload)
	backend := &recordingBackend{commitErr: blob.ErrAlreadyExists}
	engine := testPutEngine(backend)
	_, err := engine.PutInline(context.Background(), header, payload)
	if !errors.Is(err, ErrUnavailable) {
		t.Fatalf("error = %v, want ErrUnavailable", err)
	}
	if backend.statCalls != 2 {
		t.Fatalf("Stat calls = %d, want initial plus final", backend.statCalls)
	}
}

func testPutEngine(backend blob.Backend) *PutEngine {
	return NewPutEngine(backend, Limits{
		MaxInlineBytes:  1 << 20,
		MaxChunkBytes:   8,
		MaxBatchRefs:    16,
		MaxPayloadBytes: 1 << 30,
		IngestLeaseMS:   60_000,
	})
}

func headerFor(payload []byte) *PutHeader {
	hash := sha256.Sum256(payload)
	return &PutHeader{PayloadHash: "0x" + fmtHash(hash), PayloadLength: uint64(len(payload))}
}

func fmtHash(hash [32]byte) string {
	const digits = "0123456789abcdef"
	encoded := make([]byte, 64)
	for i, value := range hash {
		encoded[i*2] = digits[value>>4]
		encoded[i*2+1] = digits[value&15]
	}
	return string(encoded)
}

func frameReceiver(frames []PutFrame) func() (PutFrame, error) {
	index := 0
	return func() (PutFrame, error) {
		if index == len(frames) {
			return PutFrame{}, io.EOF
		}
		frame := frames[index]
		index++
		return frame, nil
	}
}

func frameReceiverCounting(frames []PutFrame, calls *atomic.Int32) func() (PutFrame, error) {
	recv := frameReceiver(frames)
	return func() (PutFrame, error) {
		calls.Add(1)
		return recv()
	}
}

type recordingBackend struct {
	writer    recordingWriter
	commitErr error
	statCalls int
}

func (b *recordingBackend) NewWriter(context.Context, blob.ID) (blob.Writer, error) {
	b.writer.commitErr = b.commitErr
	return &b.writer, nil
}

func (*recordingBackend) NewRangeReader(context.Context, blob.ID, int64, int64) (io.ReadCloser, error) {
	return nil, errors.New("unused")
}

func (b *recordingBackend) Stat(context.Context, blob.ID) (blob.Info, error) {
	b.statCalls++
	return blob.Info{}, nil
}

type recordingWriter struct {
	bytes.Buffer
	commitErr error
	aborted   bool
}

func (w *recordingWriter) Commit(context.Context) error { return w.commitErr }
func (w *recordingWriter) Abort()                       { w.aborted = true }
