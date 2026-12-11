package core

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/sentioxyz/da-store/da/blob"
)

// Limits is the immutable configuration snapshot used by the data plane.
type Limits struct {
	MaxInlineBytes           uint64
	MaxChunkBytes            uint64
	MaxBatchRefs             uint32
	MaxPayloadBytes          uint64
	IngestLeaseMS            uint64
	MaxConcurrentPutsGlobal  uint32
	MaxConcurrentPutsPeer    uint32
	MaxConcurrentFetchGlobal uint32
	MaxConcurrentFetchPeer   uint32
	FetchSpecBudget          time.Duration
	PutNoProgressTimeout     time.Duration
	PutMaxDuration           time.Duration
}

// ErrUnavailable marks a backend availability failure. The server maps all
// such failures to gRPC UNAVAILABLE in one place.
var ErrUnavailable = errors.New("payload store unavailable")

// PutHeader is the core representation of a put commitment.
type PutHeader struct {
	PayloadHash   string
	PayloadLength uint64
}

// PutFrameKind identifies the populated member of a streamed put frame.
type PutFrameKind uint8

const (
	PutFrameInvalid PutFrameKind = iota
	PutFrameHeader
	PutFrameChunk
)

// PutFrame is independent of the transport representation so the complete
// frame state machine remains in core.
type PutFrame struct {
	Kind   PutFrameKind
	Header *PutHeader
	Chunk  []byte
}

// PutCode is the transport-independent put outcome taxonomy.
type PutCode uint8

const (
	PutCodeUnspecified PutCode = iota
	PutCodeOK
	PutCodeCommitmentMismatch
	PutCodeTooLarge
	PutCodeInlineLimitExceeded
	PutCodeMalformed
)

// PutResult is returned for every contract-level put outcome.
type PutResult struct {
	Code               PutCode
	Message            string
	PayloadRef         string
	LeaseExpiresUnixMS uint64
	Deduplicated       bool
}

// PutEngine implements the common inline and streaming ingest path.
type PutEngine struct {
	backend blob.Backend
	limits  Limits
	now     func() time.Time
	archive ArchiveQueue
}

// NewPutEngine constructs a put engine from an immutable limits snapshot.
func NewPutEngine(backend blob.Backend, limits Limits) *PutEngine {
	return &PutEngine{backend: backend, limits: limits, now: time.Now}
}

// WithArchiveQueue makes every successful put queue its payload for
// archive before it is acknowledged (tiered-storage design §5.2). A nil
// queue turns this off. It returns e for chaining and must be called
// before the engine serves puts.
func (e *PutEngine) WithArchiveQueue(queue ArchiveQueue) *PutEngine {
	e.archive = queue
	return e
}

// PutAdmission is the caller's per-put admission policy: write
// authorisation and quota. Both hooks see the validated header before any
// payload byte is consumed; a non-nil error aborts the put and is returned
// unchanged, so it should already be a transport status.
type PutAdmission interface {
	// Authorize runs before any backend I/O.
	Authorize(header PutHeader) error
	// Charge runs after the existence check: exists reports that the content
	// is already stored, so this put can only be a dedupe hit (a concurrent
	// first put of the same content may still report false).
	Charge(header PutHeader, exists bool) error
}

// PutInline treats the unary payload as one chunk of the common put path.
func (e *PutEngine) PutInline(ctx context.Context, header *PutHeader, payload []byte) (PutResult, error) {
	return e.PutInlineWith(ctx, header, payload, nil)
}

// PutInlineWith is PutInline under an admission policy; nil admits every put.
func (e *PutEngine) PutInlineWith(ctx context.Context, header *PutHeader, payload []byte, admit PutAdmission) (PutResult, error) {
	source := &slicePutSource{payload: payload}
	return e.put(ctx, header, source, true, uint64(len(payload)), admit)
}

// PutStream validates the frame protocol and feeds chunks to the common put
// path. A transport receive error is returned to the server unchanged.
func (e *PutEngine) PutStream(ctx context.Context, recv func() (PutFrame, error)) (PutResult, error) {
	return e.PutStreamWith(ctx, recv, nil)
}

// PutStreamWith is PutStream under an admission policy; nil admits every put.
func (e *PutEngine) PutStreamWith(ctx context.Context, recv func() (PutFrame, error), admit PutAdmission) (PutResult, error) {
	first, err := recv()
	if errors.Is(err, io.EOF) {
		return malformed("missing header frame"), nil
	}
	if err != nil {
		return PutResult{}, err
	}
	if first.Kind != PutFrameHeader || first.Header == nil {
		return malformed("first frame must contain a header"), nil
	}

	source := &streamPutSource{recv: recv, maxChunkBytes: e.limits.MaxChunkBytes}
	return e.put(ctx, first.Header, source, false, 0, admit)
}

type putSource interface {
	Next() ([]byte, error)
}

type slicePutSource struct {
	payload []byte
	done    bool
}

func (s *slicePutSource) Next() ([]byte, error) {
	if s.done {
		return nil, io.EOF
	}
	s.done = true
	return s.payload, nil
}

type streamPutSource struct {
	recv          func() (PutFrame, error)
	maxChunkBytes uint64
}

func (s *streamPutSource) Next() ([]byte, error) {
	frame, err := s.recv()
	if err != nil {
		return nil, err
	}
	if frame.Kind == PutFrameHeader {
		return nil, protocolError("duplicate header frame")
	}
	if frame.Kind != PutFrameChunk {
		return nil, protocolError("frame must contain exactly one header or chunk")
	}
	if len(frame.Chunk) == 0 {
		return nil, protocolError("chunk must be non-empty")
	}
	if uint64(len(frame.Chunk)) > s.maxChunkBytes {
		return nil, protocolError("chunk exceeds max_chunk_bytes")
	}
	return frame.Chunk, nil
}

type protocolError string

func (e protocolError) Error() string { return string(e) }

func (e *PutEngine) put(ctx context.Context, header *PutHeader, source putSource, inline bool, inlineLength uint64, admit PutAdmission) (PutResult, error) {
	id, validation := e.validateHeader(header, inline, inlineLength)
	if validation.Code != PutCodeUnspecified {
		return validation, nil
	}
	if admit != nil {
		if err := admit.Authorize(*header); err != nil {
			return PutResult{}, err
		}
	}
	blobID := blob.ID{Hash: id.Hash, Length: id.Length}

	info, err := e.backend.Stat(ctx, blobID)
	if err != nil {
		return PutResult{}, unavailable("stat payload", err)
	}
	if admit != nil {
		if err := admit.Charge(*header, info.Exists); err != nil {
			return PutResult{}, err
		}
	}
	if info.Exists {
		if info.Size < 0 || uint64(info.Size) != id.Length {
			return PutResult{}, unavailable("stored payload has unexpected size", nil)
		}
		if result, err := consumeAndVerify(source, id, false, nil); result.Code != PutCodeUnspecified || err != nil {
			return result, err
		}
		if err := e.finalStat(ctx, blobID, id.Length); err != nil {
			return PutResult{}, err
		}
		// A dedupe hit still enqueues: the put that stored the payload may
		// have failed after its commit and before its own enqueue.
		return e.succeed(ctx, id, true)
	}

	writer, err := e.backend.NewWriter(ctx, blobID)
	if err != nil {
		return PutResult{}, unavailable("start payload upload", err)
	}
	committed := false
	defer func() {
		if !committed {
			writer.Abort()
		}
	}()

	result, err := consumeAndVerify(source, id, true, writer)
	if result.Code != PutCodeUnspecified || err != nil {
		return result, err
	}
	if err := writer.Commit(ctx); err != nil {
		if !errors.Is(err, blob.ErrAlreadyExists) {
			return PutResult{}, unavailable("commit payload", err)
		}
		if err := e.finalStat(ctx, blobID, id.Length); err != nil {
			return PutResult{}, err
		}
		committed = true
		return e.succeed(ctx, id, true)
	}
	committed = true
	return e.succeed(ctx, id, false)
}

// succeed queues id for archive, when archiving is on, and then reports
// success. A payload is never acknowledged without its outbox entry.
func (e *PutEngine) succeed(ctx context.Context, id ContentID, deduplicated bool) (PutResult, error) {
	if e.archive != nil {
		if err := e.archive.Enqueue(ctx, id, deduplicated); err != nil {
			return PutResult{}, unavailable("queue payload for archive", err)
		}
	}
	return e.success(id, deduplicated), nil
}

func (e *PutEngine) validateHeader(header *PutHeader, inline bool, inlineLength uint64) (ContentID, PutResult) {
	if header == nil {
		return ContentID{}, malformed("missing header")
	}
	if header.PayloadLength == 0 {
		return ContentID{}, malformed("payload_length must be non-zero")
	}
	if len(header.PayloadHash) != 66 || header.PayloadHash[:2] != "0x" {
		return ContentID{}, malformed("payload_hash must be 0x followed by 64 lowercase hex characters")
	}
	var hash [32]byte
	for _, char := range header.PayloadHash[2:] {
		if !((char >= '0' && char <= '9') || (char >= 'a' && char <= 'f')) {
			return ContentID{}, malformed("payload_hash must be 0x followed by 64 lowercase hex characters")
		}
	}
	if _, err := hex.Decode(hash[:], []byte(header.PayloadHash[2:])); err != nil {
		return ContentID{}, malformed("payload_hash is not valid SHA-256 hex")
	}
	if header.PayloadLength > e.limits.MaxPayloadBytes {
		return ContentID{}, putFailure(PutCodeTooLarge, "payload_length exceeds max_payload_bytes")
	}
	if inline && (header.PayloadLength > e.limits.MaxInlineBytes || inlineLength > e.limits.MaxInlineBytes) {
		return ContentID{}, putFailure(PutCodeInlineLimitExceeded, "inline payload exceeds max_inline_bytes")
	}
	return ContentID{Hash: hash, Length: header.PayloadLength}, PutResult{}
}

func consumeAndVerify(source putSource, id ContentID, earlyOverflow bool, sink io.Writer) (PutResult, error) {
	hasher := sha256.New()
	var count uint64
	for {
		chunk, err := source.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		var frameErr protocolError
		if errors.As(err, &frameErr) {
			return malformed(frameErr.Error()), nil
		}
		if err != nil {
			return PutResult{}, err
		}

		overflow := uint64(len(chunk)) > id.Length-count
		if overflow && earlyOverflow {
			return mismatch("received more bytes than payload_length"), nil
		}
		count += uint64(len(chunk))
		if _, err := hasher.Write(chunk); err != nil {
			return PutResult{}, fmt.Errorf("hash payload: %w", err)
		}
		if sink != nil {
			written, err := sink.Write(chunk)
			if err != nil {
				return PutResult{}, unavailable("write payload", err)
			}
			if written != len(chunk) {
				return PutResult{}, unavailable("write payload", io.ErrShortWrite)
			}
		}
	}

	if count != id.Length || !equalDigest(hasher.Sum(nil), id.Hash) {
		return mismatch("received bytes do not match payload commitment"), nil
	}
	return PutResult{}, nil
}

func equalDigest(got []byte, want [32]byte) bool {
	if len(got) != len(want) {
		return false
	}
	var different byte
	for i := range want {
		different |= got[i] ^ want[i]
	}
	return different == 0
}

func (e *PutEngine) finalStat(ctx context.Context, id blob.ID, length uint64) error {
	info, err := e.backend.Stat(ctx, id)
	if err != nil {
		return unavailable("final stat payload", err)
	}
	if !info.Exists || info.Size < 0 || uint64(info.Size) != length {
		return unavailable("payload failed final availability gate", nil)
	}
	return nil
}

func (e *PutEngine) success(id ContentID, deduplicated bool) PutResult {
	nowMS := uint64(e.now().UnixMilli())
	return PutResult{
		Code:               PutCodeOK,
		PayloadRef:         MintRef(id),
		LeaseExpiresUnixMS: nowMS + e.limits.IngestLeaseMS,
		Deduplicated:       deduplicated,
	}
}

func putFailure(code PutCode, message string) PutResult {
	return PutResult{Code: code, Message: message}
}

func malformed(message string) PutResult {
	return putFailure(PutCodeMalformed, message)
}

func mismatch(message string) PutResult {
	return putFailure(PutCodeCommitmentMismatch, message)
}

func unavailable(operation string, err error) error {
	if err == nil {
		return fmt.Errorf("%w: %s", ErrUnavailable, operation)
	}
	return fmt.Errorf("%w: %s: %v", ErrUnavailable, operation, err)
}
