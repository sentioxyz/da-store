package server

import (
	"errors"
	"math"

	"github.com/sentioxyz/da-store/da/core"
	"google.golang.org/grpc"
)

const (
	// grpcDefaultMaxMsgSize is gRPC's own default receive cap; the store must
	// never offer less transport capacity than an unconfigured server would.
	grpcDefaultMaxMsgSize = 4 << 20
	// grpcMessageOverheadBytes covers the proto envelope around the dominant
	// field of a message (header, offsets, codes, messages).
	grpcMessageOverheadBytes = 64 << 10
	// perRefEnvelopeBytes bounds one ref entry of a max_batch_refs-sized
	// batch, request or response side: a minted ref is ~90 bytes; range,
	// code, and per-ref message fields fit the remainder.
	perRefEnvelopeBytes = 512
)

// GRPCServerOptions returns the transport message caps every gRPC server
// hosting this store must apply — data plane, control plane, dev mode, and
// embedders alike. The cap grows with the advertised limits so any
// limit-conformant request or response fits the transport (inline put, one
// chunk, or a max_batch_refs batch) and coded results, not transport
// RESOURCE_EXHAUSTED, remain the failure surface for over-limit payloads.
func GRPCServerOptions(limits core.Limits) []grpc.ServerOption {
	bound := TransportMessageCap(limits)
	return []grpc.ServerOption{grpc.MaxRecvMsgSize(bound), grpc.MaxSendMsgSize(bound)}
}

// TransportMessageCap computes the per-message byte cap implied by limits,
// never below gRPC's 4 MiB default and clamped to the 2 GiB proto ceiling.
func TransportMessageCap(limits core.Limits) int {
	bound := uint64(grpcDefaultMaxMsgSize)
	bound = max(bound, limits.MaxInlineBytes+grpcMessageOverheadBytes)
	bound = max(bound, limits.MaxChunkBytes+grpcMessageOverheadBytes)
	bound = max(bound, uint64(limits.MaxBatchRefs)*perRefEnvelopeBytes+grpcMessageOverheadBytes)
	if bound > math.MaxInt32 {
		bound = math.MaxInt32
	}
	return int(bound)
}

// ValidateTransportLimits rejects limits whose single message (inline put,
// one chunk, or one batch) cannot fit a gRPC message at all.
func ValidateTransportLimits(limits core.Limits) error {
	const ceiling = math.MaxInt32 - grpcMessageOverheadBytes
	if limits.MaxInlineBytes > ceiling || limits.MaxChunkBytes > ceiling {
		return errors.New("da/server: advertised inline or chunk limit exceeds the 2 GiB gRPC message ceiling")
	}
	if uint64(limits.MaxBatchRefs)*perRefEnvelopeBytes > ceiling {
		return errors.New("da/server: advertised max_batch_refs exceeds the 2 GiB gRPC message ceiling")
	}
	return nil
}
