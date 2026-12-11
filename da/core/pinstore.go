package core

import (
	"context"
	"errors"
)

// PinStore is the mutable control-plane seam. Implementations provide
// create-if-absent and version-matched replace so replicas can converge
// without process-local coordination.
//
// A version is an opaque token naming one stored revision of a record: a GCS
// generation, an S3 ETag, a counter. Callers only hand it back to Replace;
// they never compare, order or parse it. The empty string is never a valid
// version.
type PinStore interface {
	Load(ctx context.Context, key PinKey) (record PinRecord, version string, ok bool, err error)
	Create(ctx context.Context, key PinKey, record PinRecord) (version string, err error)
	Replace(ctx context.Context, key PinKey, record PinRecord, version string) (newVersion string, err error)
}

// ErrCASConflict is returned when Create observes an existing key or Replace
// observes a version other than the caller's expected version (including an
// empty expected version).
var ErrCASConflict = errors.New("pin store CAS conflict")
