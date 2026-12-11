// Package s3test provides S3 test environments for the s3 backends: an
// in-process fake that models the R2 semantics the backends rely on, and a
// real endpoint (MinIO or R2) selected by environment variables.
package s3test

import (
	"crypto/md5"
	"encoding/hex"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/sentioxyz/da-store/da/s3client"
)

// Fake is a path-style S3 server holding objects in memory. It implements
// only what the s3 backends use, with R2's semantics:
//
//   - a PUT commits only after its full Content-Length arrived;
//   - If-None-Match: * and If-Match are atomic with the commit (412; If-Match
//     on a missing key is 404 NoSuchKey, as on AWS S3);
//   - ListObjectsV2 lists keys under a prefix, 1000 per page, sorted;
//   - in a locked bucket, overwrites and deletes answer 409
//     ObjectLockedByBucketPolicy, checked before any precondition.
//
// Authentication is not checked.
type Fake struct {
	server *httptest.Server

	mu       sync.Mutex
	objects  map[string]fakeObject // "<bucket>/<key>"
	locked   map[string]bool       // bucket -> Bucket Lock
	inFlight map[string]int64      // bytes received by an uncommitted PUT
	puts     int
}

type fakeObject struct {
	data []byte
	etag string
}

// NewFake starts a fake server, stopped when t ends.
func NewFake(t testing.TB) *Fake {
	t.Helper()
	fake := &Fake{objects: map[string]fakeObject{}, locked: map[string]bool{}, inFlight: map[string]int64{}}
	fake.server = httptest.NewServer(http.HandlerFunc(fake.serve))
	t.Cleanup(fake.server.Close)
	return fake
}

// URL is the fake's endpoint URL (a loopback http address).
func (f *Fake) URL() string { return f.server.URL }

// Client returns an S3 client for the fake.
func (f *Fake) Client(t testing.TB) *s3.Client {
	t.Helper()
	client, err := s3client.New(s3client.Config{
		Endpoint: f.server.URL, Region: "us-east-1",
		AccessKeyID: "fake", SecretAccessKey: "fake", AllowHTTP: true,
	})
	if err != nil {
		t.Fatalf("s3client.New: %v", err)
	}
	return client
}

// Lock puts an indefinite whole-bucket lock on bucket.
func (f *Fake) Lock(bucket string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.locked[bucket] = true
}

// InFlight is the number of body bytes received so far by an uncommitted
// PUT of bucket/key.
func (f *Fake) InFlight(bucket, key string) int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.inFlight[bucket+"/"+key]
}

// Has reports whether bucket/key is committed.
func (f *Fake) Has(bucket, key string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	_, ok := f.objects[bucket+"/"+key]
	return ok
}

// Puts is the number of PUT requests received.
func (f *Fake) Puts() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.puts
}

func (f *Fake) serve(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimPrefix(r.URL.Path, "/")
	if r.Method == http.MethodGet && r.URL.Query().Get("list-type") == "2" {
		f.list(w, r, strings.TrimSuffix(path, "/"))
		return
	}
	bucket, key, ok := strings.Cut(path, "/")
	if !ok || bucket == "" || key == "" {
		writeError(w, http.StatusBadRequest, "InvalidRequest", "path-style bucket/key required")
		return
	}
	name := bucket + "/" + key
	switch r.Method {
	case http.MethodPut:
		f.put(w, r, bucket, name)
	case http.MethodGet, http.MethodHead:
		f.get(w, r, name)
	case http.MethodDelete:
		f.mu.Lock()
		defer f.mu.Unlock()
		if f.locked[bucket] {
			writeError(w, http.StatusConflict, "ObjectLockedByBucketPolicy", "locked")
			return
		}
		delete(f.objects, name)
		w.WriteHeader(http.StatusNoContent)
	default:
		writeError(w, http.StatusMethodNotAllowed, "MethodNotAllowed", r.Method)
	}
}

func (f *Fake) put(w http.ResponseWriter, r *http.Request, bucket, name string) {
	f.mu.Lock()
	f.puts++
	f.mu.Unlock()
	want := r.ContentLength
	var body []byte
	buffer := make([]byte, 32<<10)
	for {
		n, err := r.Body.Read(buffer)
		body = append(body, buffer[:n]...)
		f.mu.Lock()
		f.inFlight[name] = int64(len(body))
		f.mu.Unlock()
		if err == io.EOF {
			break
		}
		if err != nil {
			f.clearInFlight(name)
			writeError(w, http.StatusBadRequest, "IncompleteBody", err.Error())
			return
		}
	}
	f.clearInFlight(name)
	if want < 0 || int64(len(body)) != want {
		writeError(w, http.StatusBadRequest, "IncompleteBody", fmt.Sprintf("got %d of %d bytes", len(body), want))
		return
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	current, exists := f.objects[name]
	if exists && f.locked[bucket] {
		writeError(w, http.StatusConflict, "ObjectLockedByBucketPolicy", "locked")
		return
	}
	if r.Header.Get("If-None-Match") == "*" && exists {
		writeError(w, http.StatusPreconditionFailed, "PreconditionFailed", "exists")
		return
	}
	if match := r.Header.Get("If-Match"); match != "" {
		if !exists {
			// S3 answers If-Match on a missing key with 404, not 412.
			writeError(w, http.StatusNotFound, "NoSuchKey", "missing")
			return
		}
		if match != current.etag {
			writeError(w, http.StatusPreconditionFailed, "PreconditionFailed", "etag mismatch")
			return
		}
	}
	sum := md5.Sum(body)
	etag := `"` + hex.EncodeToString(sum[:]) + `"`
	f.objects[name] = fakeObject{data: body, etag: etag}
	w.Header().Set("ETag", etag)
	w.WriteHeader(http.StatusOK)
}

func (f *Fake) clearInFlight(name string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.inFlight, name)
}

// listPageSize is the S3 ListObjectsV2 page limit.
const listPageSize = 1000

// list answers ListObjectsV2: keys under prefix in sorted order, at most
// listPageSize per page, continued by an opaque token (the last key).
func (f *Fake) list(w http.ResponseWriter, r *http.Request, bucket string) {
	query := r.URL.Query()
	prefix, after := query.Get("prefix"), query.Get("continuation-token")
	f.mu.Lock()
	var keys []string
	sizes := map[string]int{}
	for name, object := range f.objects {
		key, ok := strings.CutPrefix(name, bucket+"/")
		if ok && strings.HasPrefix(key, prefix) && key > after {
			keys = append(keys, key)
			sizes[key] = len(object.data)
		}
	}
	f.mu.Unlock()
	sort.Strings(keys)
	truncated := len(keys) > listPageSize
	if truncated {
		keys = keys[:listPageSize]
	}
	var body strings.Builder
	body.WriteString(`<?xml version="1.0" encoding="UTF-8"?><ListBucketResult><Name>` + bucket + `</Name><Prefix>`)
	_ = xml.EscapeText(&body, []byte(prefix))
	fmt.Fprintf(&body, "</Prefix><KeyCount>%d</KeyCount><MaxKeys>%d</MaxKeys><IsTruncated>%t</IsTruncated>", len(keys), listPageSize, truncated)
	if truncated {
		body.WriteString("<NextContinuationToken>")
		_ = xml.EscapeText(&body, []byte(keys[len(keys)-1]))
		body.WriteString("</NextContinuationToken>")
	}
	for _, key := range keys {
		body.WriteString("<Contents><Key>")
		_ = xml.EscapeText(&body, []byte(key))
		fmt.Fprintf(&body, "</Key><Size>%d</Size></Contents>", sizes[key])
	}
	body.WriteString("</ListBucketResult>")
	w.Header().Set("Content-Type", "application/xml")
	_, _ = io.WriteString(w, body.String())
}

func (f *Fake) get(w http.ResponseWriter, r *http.Request, name string) {
	f.mu.Lock()
	object, ok := f.objects[name]
	f.mu.Unlock()
	if !ok {
		if r.Method == http.MethodHead {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		writeError(w, http.StatusNotFound, "NoSuchKey", "missing")
		return
	}
	data, status := object.data, http.StatusOK
	if spec := r.Header.Get("Range"); spec != "" {
		start, end, err := parseRange(spec, int64(len(data)))
		if err != nil {
			writeError(w, http.StatusRequestedRangeNotSatisfiable, "InvalidRange", err.Error())
			return
		}
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(data)))
		data, status = data[start:end+1], http.StatusPartialContent
	}
	w.Header().Set("ETag", object.etag)
	w.Header().Set("Content-Length", strconv.Itoa(len(data)))
	w.WriteHeader(status)
	if r.Method == http.MethodGet {
		_, _ = w.Write(data)
	}
}

func parseRange(spec string, size int64) (int64, int64, error) {
	first, last, ok := strings.Cut(strings.TrimPrefix(spec, "bytes="), "-")
	if !ok {
		return 0, 0, fmt.Errorf("bad range %q", spec)
	}
	start, err := strconv.ParseInt(first, 10, 64)
	if err != nil {
		return 0, 0, fmt.Errorf("bad range %q", spec)
	}
	end := size - 1
	if last != "" {
		if end, err = strconv.ParseInt(last, 10, 64); err != nil {
			return 0, 0, fmt.Errorf("bad range %q", spec)
		}
		end = min(end, size-1)
	}
	if start >= size || start > end {
		return 0, 0, fmt.Errorf("range %q outside %d bytes", spec, size)
	}
	return start, end, nil
}

func writeError(w http.ResponseWriter, status int, code, message string) {
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(status)
	_, _ = fmt.Fprintf(w, "<?xml version=\"1.0\" encoding=\"UTF-8\"?><Error><Code>%s</Code><Message>%s</Message></Error>", code, message)
}
