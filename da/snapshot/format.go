// Package snapshot copies the control store to the archive tier and back
// (tiered-storage design §5.5): the file format, the bucket it lives in, the
// loop that writes snapshots and the restore.
package snapshot

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"

	"github.com/sentioxyz/da-store/da/core"
)

// Format names the file layout: gzip JSON lines, being a header, one line
// per record, and a trailer with the record count and the SHA-256 of every
// uncompressed byte before it.
const Format = "da-control-snapshot/v1"

// ErrInvalid reports a file that is not a complete, undamaged snapshot.
var ErrInvalid = errors.New("snapshot: invalid snapshot")

// Record is one control record: its object name and stored JSON body. The
// body is kept as stored, so fields this version does not know survive.
type Record struct {
	Name string          `json:"name"`
	Body json.RawMessage `json:"body"`
}

type header struct {
	Format    string `json:"format"`
	CreatedMS int64  `json:"created_ms"`
}

type trailer struct {
	Records *int   `json:"records"`
	SHA256  string `json:"sha256"`
}

// encoder builds one snapshot in memory.
type encoder struct {
	out     bytes.Buffer
	zip     *gzip.Writer
	sum     hash.Hash
	records int
	// skipped counts listed objects left out: a name that is not a control
	// record, or a body that is not a JSON object.
	skipped int
}

func newEncoder(createdMS int64) (*encoder, error) {
	e := &encoder{sum: sha256.New()}
	e.zip = gzip.NewWriter(&e.out)
	return e, e.line(header{Format: Format, CreatedMS: createdMS})
}

func (e *encoder) line(value any) error {
	data, err := json.Marshal(value)
	if err != nil {
		return err
	}
	data = append(data, '\n')
	e.sum.Write(data)
	_, err = e.zip.Write(data)
	return err
}

func (e *encoder) add(name string, body []byte) error {
	if !core.ValidSnapshotName(name) || !isObject(body) {
		e.skipped++
		return nil
	}
	e.records++
	return e.line(Record{Name: name, Body: body})
}

func (e *encoder) finish() ([]byte, error) {
	if err := e.line(trailer{Records: &e.records, SHA256: hex.EncodeToString(e.sum.Sum(nil))}); err != nil {
		return nil, err
	}
	if err := e.zip.Close(); err != nil {
		return nil, err
	}
	return e.out.Bytes(), nil
}

func isObject(body []byte) bool {
	trimmed := bytes.TrimLeft(body, " \t\r\n")
	return len(trimmed) > 0 && trimmed[0] == '{' && json.Valid(body)
}

// Decode reads a whole snapshot and returns its records only if all of it
// is intact. Every failure wraps ErrInvalid.
func Decode(file []byte) (createdMS int64, records []Record, err error) {
	invalid := func(format string, args ...any) (int64, []Record, error) {
		return 0, nil, fmt.Errorf("%w: "+format, append([]any{ErrInvalid}, args...)...)
	}
	zip, err := gzip.NewReader(bytes.NewReader(file))
	if err != nil {
		return invalid("%v", err)
	}
	reader := bufio.NewReader(zip)
	sum := sha256.New()
	first, err := reader.ReadBytes('\n')
	if err != nil {
		return invalid("read header: %v", err)
	}
	var head header
	if err := json.Unmarshal(first, &head); err != nil || head.Format != Format {
		return invalid("header is not %s", Format)
	}
	sum.Write(first)
	seen := map[string]struct{}{}
	for {
		line, err := reader.ReadBytes('\n')
		if err != nil {
			return invalid("no trailer after %d records: %v", len(records), err)
		}
		var end trailer
		if err := json.Unmarshal(line, &end); err != nil {
			return invalid("line %d: %v", len(records)+2, err)
		}
		if end.Records != nil {
			if *end.Records != len(records) || end.SHA256 != hex.EncodeToString(sum.Sum(nil)) {
				return invalid("trailer does not match the %d records read", len(records))
			}
			if _, err := reader.ReadByte(); !errors.Is(err, io.EOF) {
				return invalid("data after the trailer, or a bad gzip checksum: %v", err)
			}
			return head.CreatedMS, records, nil
		}
		sum.Write(line)
		var record Record
		if err := json.Unmarshal(line, &record); err != nil {
			return invalid("line %d: %v", len(records)+2, err)
		}
		if _, dup := seen[record.Name]; dup || !core.ValidSnapshotName(record.Name) || !isObject(record.Body) {
			return invalid("line %d: unusable record %q", len(records)+2, record.Name)
		}
		seen[record.Name] = struct{}{}
		records = append(records, record)
	}
}
