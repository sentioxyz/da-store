package core

import (
	"context"
	"crypto/sha256"
	"errors"
	"testing"

	"github.com/sentioxyz/da-store/da/blob"
	"github.com/sentioxyz/da-store/da/blob/mem"
)

type recordingAdmission struct {
	authorizeErr error
	chargeErr    error
	authorized   []PutHeader
	charged      []bool
}

func (a *recordingAdmission) Authorize(header PutHeader) error {
	a.authorized = append(a.authorized, header)
	return a.authorizeErr
}

func (a *recordingAdmission) Charge(_ PutHeader, exists bool) error {
	a.charged = append(a.charged, exists)
	return a.chargeErr
}

func TestPutAdmissionSeesHeaderAndExistence(t *testing.T) {
	backend := mem.New()
	engine := testPutEngine(backend)
	payload := []byte("admitted payload")
	header := headerFor(payload)
	admission := &recordingAdmission{}
	for range 2 {
		if result, err := engine.PutInlineWith(context.Background(), header, payload, admission); err != nil || result.Code != PutCodeOK {
			t.Fatalf("put = %+v, %v", result, err)
		}
	}
	if len(admission.authorized) != 2 || admission.authorized[0] != *header {
		t.Fatalf("authorized = %+v", admission.authorized)
	}
	if len(admission.charged) != 2 || admission.charged[0] || !admission.charged[1] {
		t.Fatalf("charged exists = %v, want [false true]", admission.charged)
	}

	// A malformed header never reaches admission.
	admission = &recordingAdmission{}
	if result, _ := engine.PutInlineWith(context.Background(), &PutHeader{}, payload, admission); result.Code != PutCodeMalformed || len(admission.authorized) != 0 {
		t.Fatalf("malformed = %+v, authorized %d", result, len(admission.authorized))
	}
}

func TestPutAdmissionRefusalStoresNothing(t *testing.T) {
	refusal := errors.New("refused")
	for name, admission := range map[string]*recordingAdmission{
		"authorize": {authorizeErr: refusal},
		"charge":    {chargeErr: refusal},
	} {
		backend := mem.New()
		engine := testPutEngine(backend)
		payload := []byte("refused payload " + name)
		header := headerFor(payload)
		if _, err := engine.PutInlineWith(context.Background(), header, payload, admission); !errors.Is(err, refusal) {
			t.Fatalf("%s: err = %v", name, err)
		}
		if name == "authorize" && len(admission.charged) != 0 {
			t.Fatalf("authorize refusal still charged")
		}
		hash := sha256.Sum256(payload)
		info, err := backend.Stat(context.Background(), blob.ID{Hash: hash, Length: header.PayloadLength})
		if err != nil || info.Exists {
			t.Fatalf("%s: stored after refusal: %+v %v", name, info, err)
		}
	}
}
