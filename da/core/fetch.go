package core

import (
	"context"
	"fmt"
	"io"
	"math"
	"reflect"
	"sync"
	"time"

	"github.com/sentioxyz/da-store/da/blob"
)

const (
	fetchConcurrency = 8
	fetchQueueDepth  = 4
	// DefaultFetchSpecBudget bounds ONE backend wait (stat, open, or one
	// chunk read) for a spec — a backend no-progress detector, never a
	// whole-spec wall clock: a slow client or a large payload may take
	// arbitrarily long as long as the backend keeps answering.
	DefaultFetchSpecBudget = 30 * time.Second
)

// FetchSpec is one validated request entry. HasRange distinguishes an absent
// range from the protobuf zero value; both absent and Length == 0 serve to EOF.
type FetchSpec struct {
	PayloadRef string
	HasRange   bool
	Offset     uint64
	Length     uint64
}

// FetchFrameKind identifies one fetch stream element.
type FetchFrameKind uint8

const (
	FetchFrameInvalid FetchFrameKind = iota
	FetchFrameBegin
	FetchFrameData
	FetchFrameEnd
)

// FetchCode is the core per-spec outcome taxonomy.
type FetchCode uint8

const (
	FetchCodeUnspecified FetchCode = iota
	FetchCodeOK
	FetchCodeNotFound
	FetchCodePending
	FetchCodeReleased
	FetchCodeOffsetOutOfRange
	FetchCodeInternal
)

// FetchFrame is transport independent. The writer fills ServedLength on End
// from bytes whose Data frames were actually sent successfully.
type FetchFrame struct {
	Kind         FetchFrameKind
	PayloadRef   string
	SpecIndex    uint32
	Offset       uint64
	Chunk        []byte
	Code         FetchCode
	ServedLength uint64
	Message      string
}

// FetchEngine implements bounded, interleaved batch reads.
type FetchEngine struct {
	backend blob.Backend
	limits  Limits
}

// NewFetchEngine constructs a fetch engine from an immutable limits snapshot.
func NewFetchEngine(backend blob.Backend, limits Limits) *FetchEngine {
	if limits.FetchSpecBudget == 0 {
		limits.FetchSpecBudget = DefaultFetchSpecBudget
	}
	return &FetchEngine{backend: backend, limits: limits}
}

// Fetch starts one producer per spec, permits at most eight active backend
// readers, and serializes every transport write through this goroutine.
func (e *FetchEngine) Fetch(ctx context.Context, specs []FetchSpec, send func(FetchFrame) error) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	queues := make([]chan FetchFrame, len(specs))
	readerSlots := make(chan struct{}, fetchConcurrency)
	var producers sync.WaitGroup
	for index, spec := range specs {
		queues[index] = make(chan FetchFrame, fetchQueueDepth)
		producers.Add(1)
		go func(index int, spec FetchSpec) {
			defer producers.Done()
			select {
			case readerSlots <- struct{}{}:
				defer func() { <-readerSlots }()
			case <-ctx.Done():
				return
			}
			specCtx, cancelSpec := context.WithCancel(ctx)
			defer cancelSpec()
			guard := newStallGuard(e.limits.FetchSpecBudget, cancelSpec)
			defer guard.disarm()
			e.produce(specCtx, guard, uint32(index), spec, func(frame FetchFrame) bool {
				select {
				case queues[index] <- frame:
					return true
				case <-ctx.Done():
					return false
				}
			})
		}(index, spec)
	}

	served := make([]uint64, len(specs))
	active := make([]bool, len(specs))
	for index := range active {
		active[index] = true
	}
	ended := 0
	cursor := 0
	for ended < len(specs) {
		index, frame, ok := pollFetchQueues(queues, active, cursor)
		if !ok {
			var err error
			index, frame, err = waitFetchQueue(ctx, queues, active)
			if err != nil {
				producers.Wait()
				return err
			}
		}
		cursor = (index + 1) % len(specs)
		if frame.Kind == FetchFrameEnd {
			frame.ServedLength = served[index]
		}
		if err := send(frame); err != nil {
			cancel()
			producers.Wait()
			return err
		}
		if frame.Kind == FetchFrameData {
			served[index] += uint64(len(frame.Chunk))
		}
		if frame.Kind == FetchFrameEnd {
			active[index] = false
			ended++
		}
	}
	producers.Wait()
	return nil
}

func pollFetchQueues(queues []chan FetchFrame, active []bool, cursor int) (int, FetchFrame, bool) {
	for step := range queues {
		index := (cursor + step) % len(queues)
		if !active[index] {
			continue
		}
		select {
		case frame := <-queues[index]:
			return index, frame, true
		default:
		}
	}
	return 0, FetchFrame{}, false
}

func waitFetchQueue(ctx context.Context, queues []chan FetchFrame, active []bool) (int, FetchFrame, error) {
	cases := []reflect.SelectCase{{Dir: reflect.SelectRecv, Chan: reflect.ValueOf(ctx.Done())}}
	indices := []int{-1}
	for index, queue := range queues {
		if !active[index] {
			continue
		}
		cases = append(cases, reflect.SelectCase{Dir: reflect.SelectRecv, Chan: reflect.ValueOf(queue)})
		indices = append(indices, index)
	}
	chosen, value, _ := reflect.Select(cases)
	if chosen == 0 {
		return 0, FetchFrame{}, ctx.Err()
	}
	return indices[chosen], value.Interface().(FetchFrame), nil
}

// stallGuard turns FetchSpecBudget into a backend no-progress detector: it
// cancels the spec's context only when one ARMED backend wait (Stat, open, or
// one chunk read) exceeds the budget. Time spent emitting frames downstream —
// including HTTP/2 backpressure from a slow client — is disarmed and never
// counts, so a healthy-but-slow fetch can outlive any number of budgets while
// a hung backend read is still cut within one.
type stallGuard struct {
	mu      sync.Mutex
	timer   *time.Timer
	budget  time.Duration
	cancel  context.CancelFunc
	armed   bool
	stalled bool
}

func newStallGuard(budget time.Duration, cancel context.CancelFunc) *stallGuard {
	guard := &stallGuard{budget: budget, cancel: cancel}
	guard.timer = time.AfterFunc(budget, guard.fire)
	guard.timer.Stop()
	return guard
}

func (g *stallGuard) fire() {
	g.mu.Lock()
	fired := g.armed
	if fired {
		g.stalled = true
	}
	g.mu.Unlock()
	if fired {
		g.cancel()
	}
}

func (g *stallGuard) arm() {
	g.mu.Lock()
	g.armed = true
	g.timer.Reset(g.budget)
	g.mu.Unlock()
}

func (g *stallGuard) disarm() {
	g.mu.Lock()
	g.armed = false
	g.timer.Stop()
	g.mu.Unlock()
}

func (g *stallGuard) wasStalled() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.stalled
}

func (g *stallGuard) internalMessage(operation string, err error) string {
	if g.wasStalled() {
		return fmt.Sprintf("%s: backend made no progress within fetch_spec_budget: %v", operation, err)
	}
	return fmt.Sprintf("%s: %v", operation, err)
}

func (e *FetchEngine) produce(ctx context.Context, guard *stallGuard, index uint32, spec FetchSpec, emit func(FetchFrame) bool) {
	end := func(code FetchCode, message string) {
		emit(FetchFrame{
			Kind:       FetchFrameEnd,
			PayloadRef: spec.PayloadRef,
			SpecIndex:  index,
			Code:       code,
			Message:    message,
		})
	}

	id, ok := ParseRef(spec.PayloadRef)
	if !ok {
		end(FetchCodeNotFound, "payload_ref was not minted by this store")
		return
	}
	blobID := blob.ID{Hash: id.Hash, Length: id.Length}
	checkStored := func(info blob.Info) bool {
		if !info.Exists {
			end(FetchCodeNotFound, "payload not found")
			return false
		}
		if info.Size < 0 || uint64(info.Size) != id.Length {
			end(FetchCodeInternal, "stored payload has unexpected size")
			return false
		}
		return true
	}

	offset := uint64(0)
	requestedLength := uint64(0)
	if spec.HasRange {
		offset = spec.Offset
		requestedLength = spec.Length
	}
	if offset >= id.Length {
		// Nothing to read, but existence still decides the outcome:
		// NOT_FOUND wins over OFFSET_OUT_OF_RANGE.
		guard.arm()
		info, err := e.backend.Stat(ctx, blobID)
		guard.disarm()
		if err != nil {
			end(FetchCodeInternal, guard.internalMessage("stat payload", err))
			return
		}
		if checkStored(info) {
			end(FetchCodeOffsetOutOfRange, "range offset is at or beyond payload length")
		}
		return
	}
	available := id.Length - offset
	serveLength := available
	if requestedLength > 0 && requestedLength < serveLength {
		serveLength = requestedLength
	}
	if offset > math.MaxInt64 || serveLength > math.MaxInt64 {
		end(FetchCodeInternal, "payload range exceeds backend integer limits")
		return
	}

	// One round trip where the backend supports it: the open reports the
	// stored size, which is checked before any frame is emitted.
	guard.arm()
	reader, info, err := blob.Open(ctx, e.backend, blobID, int64(offset), int64(serveLength))
	guard.disarm()
	if err != nil {
		end(FetchCodeInternal, guard.internalMessage("open payload", err))
		return
	}
	if !checkStored(info) {
		if reader != nil {
			reader.Close()
		}
		return
	}
	if !emit(FetchFrame{
		Kind:       FetchFrameBegin,
		PayloadRef: spec.PayloadRef,
		SpecIndex:  index,
	}) {
		reader.Close()
		return
	}

	remaining := serveLength
	currentOffset := offset
	for remaining > 0 {
		chunkLength := min(remaining, e.limits.MaxChunkBytes)
		if chunkLength == 0 || chunkLength > uint64(maxInt()) {
			reader.Close()
			end(FetchCodeInternal, "invalid max_chunk_bytes configuration")
			return
		}
		chunk := make([]byte, int(chunkLength))
		guard.arm()
		read, readErr := io.ReadFull(reader, chunk)
		guard.disarm()
		if read > 0 {
			chunk = chunk[:read]
			if !emit(FetchFrame{
				Kind:       FetchFrameData,
				PayloadRef: spec.PayloadRef,
				SpecIndex:  index,
				Offset:     currentOffset,
				Chunk:      chunk,
			}) {
				reader.Close()
				return
			}
			currentOffset += uint64(read)
			remaining -= uint64(read)
		}
		if readErr != nil {
			reader.Close()
			end(FetchCodeInternal, guard.internalMessage("read payload before expected EOF", readErr))
			return
		}
	}
	if err := reader.Close(); err != nil {
		end(FetchCodeInternal, fmt.Sprintf("close payload: %v", err))
		return
	}
	end(FetchCodeOK, "")
}

func maxInt() int {
	return int(^uint(0) >> 1)
}
