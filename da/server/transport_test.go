package server

import (
	"math"
	"testing"

	"github.com/sentioxyz/da-store/da/core"
)

func TestTransportMessageCapNeverShrinksBelowGRPCDefault(t *testing.T) {
	// The shipped default limits once produced a 2 MiB + 64 KiB cap — below
	// gRPC's own 4 MiB default — so a 2–4 MiB inline put died with transport
	// RESOURCE_EXHAUSTED instead of the coded INLINE_LIMIT_EXCEEDED.
	got := TransportMessageCap(core.Limits{MaxInlineBytes: 2 << 20, MaxChunkBytes: 256 << 10, MaxBatchRefs: 1024})
	if got < 4<<20 {
		t.Fatalf("cap = %d, must never shrink below gRPC's 4 MiB default", got)
	}
}

func TestTransportMessageCapGrowsWithEachLimit(t *testing.T) {
	tests := map[string]struct {
		limits core.Limits
		want   int
	}{
		"inline dominated": {core.Limits{MaxInlineBytes: 32 << 20}, 32<<20 + 64<<10},
		"chunk dominated":  {core.Limits{MaxChunkBytes: 8 << 20}, 8<<20 + 64<<10},
		"batch dominated":  {core.Limits{MaxBatchRefs: 1 << 20}, (1<<20)*512 + 64<<10},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			if got := TransportMessageCap(test.limits); got != test.want {
				t.Fatalf("cap = %d, want %d", got, test.want)
			}
		})
	}
}

func TestTransportMessageCapClampsAtProtoCeiling(t *testing.T) {
	if got := TransportMessageCap(core.Limits{MaxInlineBytes: 1 << 40}); got != math.MaxInt32 {
		t.Fatalf("cap = %d, want clamp at MaxInt32", got)
	}
}

func TestValidateTransportLimits(t *testing.T) {
	sane := core.Limits{MaxInlineBytes: 2 << 20, MaxChunkBytes: 256 << 10, MaxBatchRefs: 1024}
	if err := ValidateTransportLimits(sane); err != nil {
		t.Fatalf("sane limits rejected: %v", err)
	}
	oversize := map[string]core.Limits{
		"inline": {MaxInlineBytes: 1 << 40},
		"chunk":  {MaxChunkBytes: 1 << 40},
		"batch":  {MaxBatchRefs: math.MaxUint32},
	}
	for name, limits := range oversize {
		t.Run(name, func(t *testing.T) {
			if err := ValidateTransportLimits(limits); err == nil {
				t.Fatal("limits beyond the gRPC message ceiling were accepted")
			}
		})
	}
}
