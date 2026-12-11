// Package server assembles the PayloadStore gRPC service over the core data
// engines and an immutable blob backend.
package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	pb "github.com/sentioxyz/arbiter-proto/gen/pb"
	"github.com/sentioxyz/da-store/da/blob"
	"github.com/sentioxyz/da-store/da/core"
	ctlmem "github.com/sentioxyz/da-store/da/ctl/mem"
	"github.com/sentioxyz/da-store/da/objects"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

// Config is copied by New so every RPC observes one deployment snapshot.
type Config struct {
	Limits      core.Limits
	PinStore    core.PinStore
	AuditLogger *log.Logger
	// ReleaseAuth verifies ReleasePins.authority_jws; the zero value is
	// off.
	ReleaseAuth ReleaseAuthConfig
	// WriteAuth and WriteQuota are the put admission policies; the zero
	// value of each is off.
	WriteAuth  WriteAuthConfig
	WriteQuota WriteQuotaConfig
	// StoredBytesQuota caps each writer's lifetime stored bytes; the zero
	// value is off.
	StoredBytesQuota StoredBytesQuotaConfig
	// WriteQuarantine refuses or counts puts by quarantined indexers; the
	// zero value is off.
	WriteQuarantine WriteQuarantineConfig
	// ObjectRecords records object ownership on every successful put; nil
	// turns object records off.
	ObjectRecords *objects.Recorder
	// Registerer receives the write metrics; nil keeps them unregistered.
	Registerer prometheus.Registerer
	// ReadBackend serves fetch, stat and the pin path's existence checks;
	// nil uses the backend given to New. Puts always use that backend, so
	// a read fall-through to an archive tier never slows a new put
	// (tiered-storage design §5.6).
	ReadBackend blob.Backend
	// ArchiveQueue receives every successfully put payload before the put
	// is acknowledged; nil turns the archive outbox off.
	ArchiveQueue core.ArchiveQueue
	// ArchiveSync archives the payloads of ARCHIVE pins before the pin is
	// written; nil turns it off.
	ArchiveSync core.ArchiveSync
}

// Server implements the five PayloadStore RPCs in the stage-2 contract.
type Server struct {
	pb.UnimplementedPayloadStoreServer
	pb.UnimplementedPayloadLifecycleServer

	backend         blob.Backend
	limits          core.Limits
	put             *core.PutEngine
	fetch           *core.FetchEngine
	lifecycle       *core.LifecycleEngine
	audit           *log.Logger
	putAdmission    *admissionLimiter
	fetchAdmission  *admissionLimiter
	writeAuth       WriteAuthConfig
	writeQuota      WriteQuotaConfig
	storedQuota     StoredBytesQuotaConfig
	writeQuarantine WriteQuarantineConfig
	releaseAuth     ReleaseAuthConfig
	releaseResults  *prometheus.CounterVec
	releaseWrites   *prometheus.CounterVec
	metrics         *writeMetrics
	objects         *objects.Recorder
}

const (
	defaultMaxConcurrentPutsGlobal  = 32
	defaultMaxConcurrentPutsPeer    = 8
	defaultMaxConcurrentFetchGlobal = 64
	defaultMaxConcurrentFetchPeer   = 16
	defaultFetchSpecBudget          = core.DefaultFetchSpecBudget
	defaultPutNoProgressTimeout     = 45 * time.Second
	defaultPutMaxDuration           = 15 * time.Minute
)

// New validates and snapshots config, then constructs the PayloadStore.
func New(backend blob.Backend, config Config) (*Server, error) {
	if backend == nil {
		return nil, errors.New("da/server: nil backend")
	}
	limits := withResourceDefaults(config.Limits)
	if limits.MaxInlineBytes == 0 || limits.MaxChunkBytes == 0 || limits.MaxBatchRefs == 0 ||
		limits.MaxPayloadBytes == 0 || limits.IngestLeaseMS == 0 {
		return nil, errors.New("da/server: all store limits must be non-zero")
	}
	if limits.MaxInlineBytes > limits.MaxPayloadBytes {
		return nil, errors.New("da/server: max_inline_bytes exceeds max_payload_bytes")
	}
	if limits.FetchSpecBudget <= 0 || limits.PutNoProgressTimeout <= 0 || limits.PutMaxDuration <= 0 {
		return nil, errors.New("da/server: fetch and put durations must be positive")
	}
	if err := ValidateTransportLimits(limits); err != nil {
		return nil, err
	}
	if err := validateReleaseAuth(config.ReleaseAuth); err != nil {
		return nil, err
	}
	if err := validateWritePolicy(config.WriteAuth, config.WriteQuota, config.StoredBytesQuota, config.WriteQuarantine); err != nil {
		return nil, err
	}
	metrics, err := newWriteMetrics(config.Registerer)
	if err != nil {
		return nil, err
	}
	releaseResults, releaseWrites, err := newReleaseAuthMetrics(config.Registerer)
	if err != nil {
		return nil, err
	}
	pins := config.PinStore
	if pins == nil {
		pins = ctlmem.New()
	}
	audit := config.AuditLogger
	if audit == nil {
		audit = log.Default()
	}
	readBackend := config.ReadBackend
	if readBackend == nil {
		readBackend = backend
	}
	server := &Server{
		backend:         readBackend,
		limits:          limits,
		audit:           audit,
		putAdmission:    newAdmissionLimiter(limits.MaxConcurrentPutsGlobal, limits.MaxConcurrentPutsPeer),
		fetchAdmission:  newAdmissionLimiter(limits.MaxConcurrentFetchGlobal, limits.MaxConcurrentFetchPeer),
		writeAuth:       config.WriteAuth,
		writeQuota:      config.WriteQuota,
		storedQuota:     config.StoredBytesQuota,
		writeQuarantine: config.WriteQuarantine,
		releaseAuth:     config.ReleaseAuth,
		releaseResults:  releaseResults,
		releaseWrites:   releaseWrites,
		metrics:         metrics,
		objects:         config.ObjectRecords,
	}
	server.put = core.NewPutEngine(backend, limits).WithArchiveQueue(config.ArchiveQueue)
	server.fetch = core.NewFetchEngine(readBackend, limits)
	server.lifecycle = core.NewLifecycleEngine(readBackend, pins).WithArchiveSync(config.ArchiveSync)
	return server, nil
}

// Register registers the service on a gRPC registrar.
func (s *Server) Register(registrar grpc.ServiceRegistrar) {
	pb.RegisterPayloadStoreServer(registrar, s)
	pb.RegisterPayloadLifecycleServer(registrar, s)
}

func (s *Server) GetStoreLimits(context.Context, *pb.GetStoreLimitsRequest) (*pb.StoreLimits, error) {
	return &pb.StoreLimits{
		MaxInlineBytes:  s.limits.MaxInlineBytes,
		MaxChunkBytes:   s.limits.MaxChunkBytes,
		MaxBatchRefs:    s.limits.MaxBatchRefs,
		MaxPayloadBytes: s.limits.MaxPayloadBytes,
		IngestLeaseMs:   s.limits.IngestLeaseMS,
	}, nil
}

func (s *Server) PutPayloadInline(ctx context.Context, request *pb.PutPayloadInlineRequest) (*pb.PutPayloadResult, error) {
	writer, err := s.resolveWriter(ctx)
	if err != nil {
		return nil, err
	}
	release, ok := s.putAdmission.acquire(writer.concurrencyKey)
	if !ok {
		s.metrics.refused.WithLabelValues(writer.label, refusedConcurrency).Inc()
		return nil, status.Error(codes.ResourceExhausted, "put concurrency limit exceeded")
	}
	defer release()
	var header *core.PutHeader
	var payload []byte
	if request != nil {
		header = putHeader(request.GetHeader())
		payload = request.GetPayload()
	}
	admission := &putAdmission{server: s, ctx: ctx, writer: writer}
	result, err := s.put.PutInlineWith(ctx, header, payload, admission)
	charge, err := s.recordObject(ctx, writer, result, err)
	s.recordPut(writer, result, admission.length, charge, err)
	if err != nil {
		return nil, rpcError(err)
	}
	return putResult(result), nil
}

func (s *Server) PutPayload(stream grpc.ClientStreamingServer[pb.PutPayloadFrame, pb.PutPayloadResult]) error {
	writer, err := s.resolveWriter(stream.Context())
	if err != nil {
		return err
	}
	release, ok := s.putAdmission.acquire(writer.concurrencyKey)
	if !ok {
		s.metrics.refused.WithLabelValues(writer.label, refusedConcurrency).Inc()
		return status.Error(codes.ResourceExhausted, "put concurrency limit exceeded")
	}
	defer release()
	ctx, cancel := context.WithTimeout(stream.Context(), s.limits.PutMaxDuration)
	defer cancel()
	receiver := newLimitedPutReceiver(ctx, s.limits.PutNoProgressTimeout, stream)
	admission := &putAdmission{server: s, ctx: stream.Context(), writer: writer}
	result, err := s.put.PutStreamWith(ctx, func() (core.PutFrame, error) {
		frame, err := receiver.Recv()
		if err != nil {
			return core.PutFrame{}, err
		}
		if frame == nil {
			return core.PutFrame{Kind: core.PutFrameInvalid}, nil
		}
		switch body := frame.GetFrame().(type) {
		case *pb.PutPayloadFrame_Header:
			return core.PutFrame{Kind: core.PutFrameHeader, Header: putHeader(body.Header)}, nil
		case *pb.PutPayloadFrame_Chunk:
			return core.PutFrame{Kind: core.PutFrameChunk, Chunk: body.Chunk}, nil
		default:
			return core.PutFrame{Kind: core.PutFrameInvalid}, nil
		}
	}, admission)
	charge, err := s.recordObject(ctx, writer, result, err)
	s.recordPut(writer, result, admission.length, charge, err)
	if err != nil {
		return rpcError(err)
	}
	return stream.SendAndClose(putResult(result))
}

func (s *Server) FetchPayloads(request *pb.FetchPayloadsRequest, stream grpc.ServerStreamingServer[pb.FetchFrame]) error {
	if err := s.validateFetchRequest(request); err != nil {
		return err
	}
	release, ok := s.fetchAdmission.acquire(peerKey(stream.Context()))
	if !ok {
		return status.Error(codes.ResourceExhausted, "fetch concurrency limit exceeded")
	}
	defer release()
	specs := make([]core.FetchSpec, len(request.GetSpecs()))
	for index, spec := range request.GetSpecs() {
		specs[index] = core.FetchSpec{PayloadRef: spec.GetPayloadRef()}
		if requestedRange := spec.GetRange(); requestedRange != nil {
			specs[index].HasRange = true
			specs[index].Offset = requestedRange.GetOffset()
			specs[index].Length = requestedRange.GetLength()
		}
	}
	return rpcError(s.fetch.Fetch(stream.Context(), specs, func(frame core.FetchFrame) error {
		return stream.Send(fetchFrame(frame))
	}))
}

func (s *Server) StatPayloads(ctx context.Context, request *pb.StatPayloadsRequest) (*pb.StatPayloadsResult, error) {
	if err := s.validateStatRequest(request); err != nil {
		return nil, err
	}
	result := &pb.StatPayloadsResult{Stats: make([]*pb.PayloadStat, len(request.GetPayloadRefs()))}
	group, groupCtx := errgroup.WithContext(ctx)
	group.SetLimit(16)
	for index, ref := range request.GetPayloadRefs() {
		id, ok := core.ParseRef(ref)
		if !ok {
			result.Stats[index] = &pb.PayloadStat{
				Code:    pb.StatCode_STAT_CODE_NOT_FOUND,
				Message: "payload_ref was not minted by this store",
			}
			continue
		}
		group.Go(func() error {
			info, err := s.backend.Stat(groupCtx, blob.ID{Hash: id.Hash, Length: id.Length})
			if err != nil {
				if groupCtx.Err() != nil {
					return groupCtx.Err()
				}
				result.Stats[index] = &pb.PayloadStat{
					Code:    pb.StatCode_STAT_CODE_UNSPECIFIED,
					Message: fmt.Sprintf("temporarily unable to determine payload state: %v", err),
				}
				return nil
			}
			if !info.Exists {
				result.Stats[index] = &pb.PayloadStat{
					Code:    pb.StatCode_STAT_CODE_NOT_FOUND,
					Message: "payload not found",
				}
				return nil
			}
			result.Stats[index] = &pb.PayloadStat{
				Code:  pb.StatCode_STAT_CODE_OK,
				State: pb.PayloadState_PAYLOAD_STATE_AVAILABLE,
			}
			return nil
		})
	}
	if err := group.Wait(); err != nil {
		return nil, rpcError(err)
	}
	return result, nil
}

// PinPayloads validates the request at the RPC boundary, then delegates the
// successful-ref and CAS state-machine semantics to core.
func (s *Server) PinPayloads(ctx context.Context, request *pb.PinPayloadsRequest) (*pb.PinPayloadsResult, error) {
	if err := s.validatePinRequest(request); err != nil {
		return nil, err
	}
	key := pinKey(request.GetKey())
	result, err := s.lifecycle.PinPayloads(ctx, key, request.GetPayloadRefs())
	if err != nil {
		return nil, rpcError(err)
	}
	response := &pb.PinPayloadsResult{
		Results: make([]*pb.PinRefResult, len(result.Results)),
		Message: result.Message,
	}
	for index, entry := range result.Results {
		response.Results[index] = &pb.PinRefResult{
			PayloadRef: entry.PayloadRef,
			Code:       mapPinCode(entry.Code),
			Message:    entry.Message,
		}
	}
	return response, nil
}

// ReleasePins releases one key. With release auth off it trusts the
// channel; with dry_run it verifies authority_jws and keeps the per-key
// release_seq watermark but never refuses; with enforce a token that fails
// verification, lacks release_seq or is at or below the key's watermark is
// refused UNAUTHORIZED (the identical last-accepted token is OK without
// effect). authority_jws is audit-logged verbatim in every mode.
func (s *Server) ReleasePins(ctx context.Context, request *pb.ReleasePinsRequest) (*pb.ReleasePinsResult, error) {
	if err := validateReleaseRequest(request); err != nil {
		return nil, err
	}
	key := pinKey(request.GetKey())
	peerAddress := "unknown"
	if remote, ok := peer.FromContext(ctx); ok && remote.Addr != nil {
		peerAddress = remote.Addr.String()
	}
	token := request.GetAuthorityJws()
	auditLine := func(verdict string) {
		s.audit.Printf("release_pins peer=%q holder=%q purpose=%d scope=%q authority_jws=%q%s",
			peerAddress, key.HolderID, key.Purpose, key.ScopeKey, token, verdict)
	}
	decision := s.authorizeRelease(token, key)
	if decision.refuse != "" {
		auditLine(decision.verdict)
		return &pb.ReleasePinsResult{Code: pb.ReleaseCode_RELEASE_CODE_UNAUTHORIZED, Message: decision.refuse}, nil
	}
	if decision.guard == nil {
		auditLine(decision.verdict)
		if err := s.lifecycle.ReleasePins(ctx, key); err != nil {
			return nil, rpcError(err)
		}
		return &pb.ReleasePinsResult{Code: pb.ReleaseCode_RELEASE_CODE_OK}, nil
	}
	result, err := s.lifecycle.ReleasePinsGuarded(ctx, key, *decision.guard)
	if err != nil {
		auditLine(decision.verdict + " release_error=true")
		return nil, rpcError(err)
	}
	verdict, refuse := s.recordGuardedRelease(decision, result)
	auditLine(verdict)
	if refuse != "" {
		return &pb.ReleasePinsResult{Code: pb.ReleaseCode_RELEASE_CODE_UNAUTHORIZED, Message: refuse}, nil
	}
	return &pb.ReleasePinsResult{Code: pb.ReleaseCode_RELEASE_CODE_OK}, nil
}

func (s *Server) validateFetchRequest(request *pb.FetchPayloadsRequest) error {
	if request == nil || len(request.GetSpecs()) == 0 {
		return status.Error(codes.InvalidArgument, "specs must be non-empty")
	}
	if uint64(len(request.GetSpecs())) > uint64(s.limits.MaxBatchRefs) {
		return status.Error(codes.InvalidArgument, "specs exceeds max_batch_refs")
	}
	for index, spec := range request.GetSpecs() {
		if spec == nil || spec.GetPayloadRef() == "" {
			return status.Errorf(codes.InvalidArgument, "specs[%d].payload_ref must be non-empty", index)
		}
	}
	return nil
}

func (s *Server) validateStatRequest(request *pb.StatPayloadsRequest) error {
	if request == nil || len(request.GetPayloadRefs()) == 0 {
		return status.Error(codes.InvalidArgument, "payload_refs must be non-empty")
	}
	if uint64(len(request.GetPayloadRefs())) > uint64(s.limits.MaxBatchRefs) {
		return status.Error(codes.InvalidArgument, "payload_refs exceeds max_batch_refs")
	}
	for index, ref := range request.GetPayloadRefs() {
		if ref == "" {
			return status.Errorf(codes.InvalidArgument, "payload_refs[%d] must be non-empty", index)
		}
	}
	return nil
}

func (s *Server) validatePinRequest(request *pb.PinPayloadsRequest) error {
	if request == nil || request.GetKey() == nil {
		return status.Error(codes.InvalidArgument, "key must be present")
	}
	if request.GetKey().GetHolderId() == "" {
		return status.Error(codes.InvalidArgument, "key.holder_id must be non-empty")
	}
	if request.GetKey().GetPurpose() == pb.PinPurpose_PIN_PURPOSE_UNSPECIFIED {
		return status.Error(codes.InvalidArgument, "key.purpose must not be UNSPECIFIED")
	}
	if len(request.GetPayloadRefs()) == 0 {
		return status.Error(codes.InvalidArgument, "payload_refs must be non-empty")
	}
	if uint64(len(request.GetPayloadRefs())) > uint64(s.limits.MaxBatchRefs) {
		return status.Error(codes.InvalidArgument, "payload_refs exceeds max_batch_refs")
	}
	return nil
}

func validateReleaseRequest(request *pb.ReleasePinsRequest) error {
	if request == nil || request.GetKey() == nil {
		return status.Error(codes.InvalidArgument, "key must be present")
	}
	if request.GetKey().GetHolderId() == "" {
		return status.Error(codes.InvalidArgument, "key.holder_id must be non-empty")
	}
	if request.GetKey().GetPurpose() == pb.PinPurpose_PIN_PURPOSE_UNSPECIFIED {
		return status.Error(codes.InvalidArgument, "key.purpose must not be UNSPECIFIED")
	}
	return nil
}

func pinKey(key *pb.PinKey) core.PinKey {
	return core.PinKey{HolderID: key.GetHolderId(), Purpose: key.GetPurpose(), ScopeKey: key.GetScopeKey()}
}

func withResourceDefaults(limits core.Limits) core.Limits {
	if limits.MaxConcurrentPutsGlobal == 0 {
		limits.MaxConcurrentPutsGlobal = defaultMaxConcurrentPutsGlobal
	}
	if limits.MaxConcurrentPutsPeer == 0 {
		limits.MaxConcurrentPutsPeer = defaultMaxConcurrentPutsPeer
	}
	if limits.MaxConcurrentFetchGlobal == 0 {
		limits.MaxConcurrentFetchGlobal = defaultMaxConcurrentFetchGlobal
	}
	if limits.MaxConcurrentFetchPeer == 0 {
		limits.MaxConcurrentFetchPeer = defaultMaxConcurrentFetchPeer
	}
	if limits.FetchSpecBudget == 0 {
		limits.FetchSpecBudget = defaultFetchSpecBudget
	}
	if limits.PutNoProgressTimeout == 0 {
		limits.PutNoProgressTimeout = defaultPutNoProgressTimeout
	}
	if limits.PutMaxDuration == 0 {
		limits.PutMaxDuration = defaultPutMaxDuration
	}
	return limits
}

func putHeader(header *pb.PutPayloadHeader) *core.PutHeader {
	if header == nil {
		return nil
	}
	return &core.PutHeader{PayloadHash: header.GetPayloadHash(), PayloadLength: header.GetPayloadLength()}
}

func putResult(result core.PutResult) *pb.PutPayloadResult {
	response := &pb.PutPayloadResult{
		Code:               mapPutCode(result.Code),
		Message:            result.Message,
		PayloadRef:         result.PayloadRef,
		LeaseExpiresUnixMs: result.LeaseExpiresUnixMS,
		Deduplicated:       result.Deduplicated,
	}
	if result.Code == core.PutCodeOK {
		response.State = pb.PayloadState_PAYLOAD_STATE_AVAILABLE
	}
	return response
}

func mapPutCode(code core.PutCode) pb.PutCode {
	switch code {
	case core.PutCodeOK:
		return pb.PutCode_PUT_CODE_OK
	case core.PutCodeCommitmentMismatch:
		return pb.PutCode_PUT_CODE_COMMITMENT_MISMATCH
	case core.PutCodeTooLarge:
		return pb.PutCode_PUT_CODE_TOO_LARGE
	case core.PutCodeInlineLimitExceeded:
		return pb.PutCode_PUT_CODE_INLINE_LIMIT_EXCEEDED
	case core.PutCodeMalformed:
		return pb.PutCode_PUT_CODE_MALFORMED
	default:
		return pb.PutCode_PUT_CODE_UNSPECIFIED
	}
}

func fetchFrame(frame core.FetchFrame) *pb.FetchFrame {
	switch frame.Kind {
	case core.FetchFrameBegin:
		return &pb.FetchFrame{Frame: &pb.FetchFrame_Begin{Begin: &pb.FetchBegin{
			PayloadRef: frame.PayloadRef,
			SpecIndex:  frame.SpecIndex,
		}}}
	case core.FetchFrameData:
		return &pb.FetchFrame{Frame: &pb.FetchFrame_Data{Data: &pb.FetchData{
			PayloadRef: frame.PayloadRef,
			SpecIndex:  frame.SpecIndex,
			Offset:     frame.Offset,
			Chunk:      frame.Chunk,
		}}}
	case core.FetchFrameEnd:
		return &pb.FetchFrame{Frame: &pb.FetchFrame_End{End: &pb.FetchEnd{
			PayloadRef:   frame.PayloadRef,
			SpecIndex:    frame.SpecIndex,
			Code:         mapFetchCode(frame.Code),
			ServedLength: frame.ServedLength,
			Message:      frame.Message,
		}}}
	default:
		return &pb.FetchFrame{}
	}
}

func mapFetchCode(code core.FetchCode) pb.FetchCode {
	switch code {
	case core.FetchCodeOK:
		return pb.FetchCode_FETCH_CODE_OK
	case core.FetchCodeNotFound:
		return pb.FetchCode_FETCH_CODE_NOT_FOUND
	case core.FetchCodePending:
		return pb.FetchCode_FETCH_CODE_PENDING
	case core.FetchCodeReleased:
		return pb.FetchCode_FETCH_CODE_RELEASED
	case core.FetchCodeOffsetOutOfRange:
		return pb.FetchCode_FETCH_CODE_OFFSET_OUT_OF_RANGE
	case core.FetchCodeInternal:
		return pb.FetchCode_FETCH_CODE_INTERNAL
	default:
		return pb.FetchCode_FETCH_CODE_UNSPECIFIED
	}
}

func mapPinCode(code core.PinCode) pb.PinCode {
	switch code {
	case core.PinCodeOK:
		return pb.PinCode_PIN_CODE_OK
	case core.PinCodeNotFound:
		return pb.PinCode_PIN_CODE_NOT_FOUND
	case core.PinCodeReleased:
		return pb.PinCode_PIN_CODE_RELEASED
	default:
		return pb.PinCode_PIN_CODE_UNSPECIFIED
	}
}

// rpcError is the only gRPC status mapping point in the implementation.
func rpcError(err error) error {
	if err == nil {
		return nil
	}
	if _, ok := status.FromError(err); ok {
		return err
	}
	if errors.Is(err, context.Canceled) {
		return status.Error(codes.Canceled, err.Error())
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return status.Error(codes.DeadlineExceeded, err.Error())
	}
	if errors.Is(err, core.ErrUnavailable) {
		return status.Error(codes.Unavailable, err.Error())
	}
	if errors.Is(err, io.EOF) {
		return status.Error(codes.Internal, "unexpected end of RPC stream")
	}
	return status.Error(codes.Internal, err.Error())
}

var _ pb.PayloadStoreServer = (*Server)(nil)
var _ pb.PayloadLifecycleServer = (*Server)(nil)
