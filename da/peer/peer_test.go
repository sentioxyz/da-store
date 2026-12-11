package peer

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/sentioxyz/da-store/da/blob"
	"github.com/sentioxyz/da-store/da/blob/cache"
	"github.com/sentioxyz/da-store/da/blob/mem"
)

func idOf(data []byte) blob.ID {
	return blob.ID{Hash: sha256.Sum256(data), Length: uint64(len(data))}
}

func TestRendezvousMovesOnlyTheNewMembersShare(t *testing.T) {
	before := []string{"10.0.0.1:9003", "10.0.0.2:9003", "10.0.0.3:9003"}
	after := append(append([]string{}, before...), "10.0.0.4:9003")
	counts := map[string]int{}
	const objects = 4000
	for index := range objects {
		id := idOf([]byte(fmt.Sprint(index)))
		old, owner := Owner(before, id), Owner(after, id)
		if owner != old && owner != "10.0.0.4:9003" {
			t.Fatalf("object %d moved from %s to %s, not to the new member", index, old, owner)
		}
		if Owner(after, id) != owner {
			t.Fatal("owner is not deterministic")
		}
		counts[owner]++
	}
	for member, count := range counts {
		if count < objects/4*8/10 || count > objects/4*12/10 {
			t.Errorf("member %s owns %d of %d objects; want about a quarter", member, count, objects)
		}
	}
}

func TestDNSMembershipKeepsPreviousSetOnFailure(t *testing.T) {
	var answer []string
	var failure error
	membership, err := NewDNS("10.0.0.2:9003", "da-peers", func(_ context.Context, host string) ([]string, error) {
		if host != "da-peers" {
			t.Fatalf("lookup %q", host)
		}
		return answer, failure
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := membership.Members(); len(got) != 1 || got[0] != "10.0.0.2:9003" {
		t.Fatalf("initial members = %v, want only self", got)
	}
	answer = []string{"10.0.0.3", "10.0.0.1"}
	if err := membership.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	want := []string{"10.0.0.1:9003", "10.0.0.2:9003", "10.0.0.3:9003"}
	if got := membership.Members(); strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("members = %v, want %v", got, want)
	}
	failure = errors.New("SERVFAIL")
	if err := membership.Refresh(context.Background()); err == nil {
		t.Fatal("Refresh hid the lookup failure")
	}
	if got := membership.Members(); strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("members after failure = %v, want %v", got, want)
	}
}

// sharedStore is one object store shared by every replica; it counts the
// whole-object reads that reach it.
type sharedStore struct {
	*mem.Backend
	mu    sync.Mutex
	reads map[blob.ID]int
}

func (s *sharedStore) Open(ctx context.Context, id blob.ID, offset, length int64) (io.ReadCloser, blob.Info, error) {
	s.mu.Lock()
	s.reads[id]++
	s.mu.Unlock()
	info, err := s.Backend.Stat(ctx, id)
	if err != nil || !info.Exists {
		return nil, info, err
	}
	reader, err := s.Backend.NewRangeReader(ctx, id, offset, length)
	return reader, info, err
}

func (s *sharedStore) readsOf(id blob.ID) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.reads[id]
}

type replica struct {
	cache  *cache.Backend
	server *httptest.Server
	client *Client
}

func newCluster(t *testing.T, size int) (*sharedStore, []*replica) {
	t.Helper()
	store := &sharedStore{Backend: mem.New(), reads: map[blob.ID]int{}}
	servers := make([]*httptest.Server, size)
	addrs := make([]string, size)
	for index := range servers {
		servers[index] = httptest.NewUnstartedServer(nil)
		addrs[index] = servers[index].Listener.Addr().String()
	}
	replicas := make([]*replica, size)
	for index, server := range servers {
		membership, err := NewStatic(addrs[index], addrs)
		if err != nil {
			t.Fatal(err)
		}
		client, err := NewClient(membership, prometheus.NewRegistry(), ClientOptions{})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(client.Close)
		backend, err := cache.New(store, cache.Config{MaxBytes: 1 << 20, MaxObjectBytes: 1 << 10, FillTimeout: 5 * time.Second, Peers: client})
		if err != nil {
			t.Fatal(err)
		}
		handler, err := Handler(backend, prometheus.NewRegistry())
		if err != nil {
			t.Fatal(err)
		}
		server.Config.Handler = handler
		server.Start()
		t.Cleanup(server.Close)
		replicas[index] = &replica{cache: backend, server: server, client: client}
	}
	return store, replicas
}

func write(t *testing.T, backend blob.Backend, data []byte) blob.ID {
	t.Helper()
	id := idOf(data)
	w, err := backend.NewWriter(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := w.Commit(context.Background()); err != nil {
		t.Fatal(err)
	}
	return id
}

func readAll(t *testing.T, backend blob.Backend, id blob.ID) []byte {
	t.Helper()
	reader, info, err := blob.Open(context.Background(), backend, id, 0, -1)
	if err != nil || !info.Exists {
		t.Fatalf("Open(%s) = %+v, %v", id, info, err)
	}
	defer reader.Close()
	data, err := io.ReadAll(reader)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func payloads(count int) [][]byte {
	out := make([][]byte, count)
	for index := range out {
		out[index] = []byte(fmt.Sprintf("payload %d", index))
	}
	return out
}

func TestWritesReachTheOwnerAndReadsNeverHitTheStore(t *testing.T) {
	store, replicas := newCluster(t, 3)
	ids := make([]blob.ID, 0, 30)
	for _, data := range payloads(30) {
		ids = append(ids, write(t, replicas[0].cache, data))
	}
	remote := 0
	for _, id := range ids {
		if ownerOf(replicas, id) != replicas[0] {
			remote++
		}
	}
	if remote == 0 || remote == len(ids) {
		t.Fatalf("%d of %d objects owned remotely; want a mix", remote, len(ids))
	}
	waitFor(t, func() bool { // pushes are asynchronous
		return testutil.ToFloat64(replicas[0].client.requests.WithLabelValues("push", "ok")) == float64(remote)
	})
	for _, id := range ids {
		for _, r := range replicas {
			readAll(t, r.cache, id)
		}
	}
	for _, id := range ids {
		if reads := store.readsOf(id); reads != 0 {
			t.Fatalf("object %s read from the store %d times, want 0", id, reads)
		}
	}
}

func TestEachObjectIsReadFromTheStoreOnce(t *testing.T) {
	store, replicas := newCluster(t, 3)
	ids := make([]blob.ID, 0, 30)
	for _, data := range payloads(30) {
		ids = append(ids, write(t, store, data)) // written behind the caches
	}
	var wg sync.WaitGroup
	for _, r := range replicas {
		for _, id := range ids {
			wg.Add(1)
			go func() {
				defer wg.Done()
				reader, _, err := r.cache.Open(context.Background(), id, 0, -1)
				if err == nil {
					reader.Close()
				}
			}()
		}
	}
	wg.Wait()
	for _, id := range ids {
		if reads := store.readsOf(id); reads != 1 {
			t.Fatalf("object %s read from the store %d times, want 1", id, reads)
		}
	}
}

func TestOwnerDownFallsBackToTheStore(t *testing.T) {
	store, replicas := newCluster(t, 2)
	var id blob.ID
	var data []byte
	for _, candidate := range payloads(50) {
		if ownerOf(replicas, idOf(candidate)) == replicas[1] {
			data = candidate
			id = write(t, store, candidate)
			break
		}
	}
	replicas[1].server.Close()
	if got := readAll(t, replicas[0].cache, id); !bytes.Equal(got, data) {
		t.Fatalf("read = %q", got)
	}
	if reads := store.readsOf(id); reads != 1 {
		t.Fatalf("store reads = %d, want 1", reads)
	}
}

func TestHandlerRejectsBadRequests(t *testing.T) {
	store, replicas := newCluster(t, 1)
	base := replicas[0].server.URL + blobsPath
	payload := []byte("pushed")
	stored := []byte("stored")
	write(t, store, stored)
	large := bytes.Repeat([]byte("z"), 2<<10)
	for name, tc := range map[string]struct {
		method string
		path   string
		body   []byte
		want   int
	}{
		"bad id":          {http.MethodGet, base + "nope", nil, http.StatusBadRequest},
		"missing":         {http.MethodGet, base + idOf([]byte("absent")).String(), nil, http.StatusNotFound},
		"get too large":   {http.MethodGet, base + idOf(large).String(), nil, http.StatusRequestEntityTooLarge},
		"push mismatch":   {http.MethodPut, base + idOf(payload).String(), []byte("pusheD"), http.StatusBadRequest},
		"push too large":  {http.MethodPut, base + idOf(large).String(), large, http.StatusRequestEntityTooLarge},
		"push wrong size": {http.MethodPut, base + idOf(payload).String(), []byte("push"), http.StatusBadRequest},
		"push unstored":   {http.MethodPut, base + idOf(payload).String(), payload, http.StatusConflict},
		"push":            {http.MethodPut, base + idOf(stored).String(), stored, http.StatusNoContent},
		"method":          {http.MethodDelete, base + idOf(payload).String(), nil, http.StatusMethodNotAllowed},
	} {
		t.Run(name, func(t *testing.T) {
			request, err := http.NewRequest(tc.method, tc.path, bytes.NewReader(tc.body))
			if err != nil {
				t.Fatal(err)
			}
			response, err := http.DefaultClient.Do(request)
			if err != nil {
				t.Fatal(err)
			}
			response.Body.Close()
			if response.StatusCode != tc.want {
				t.Fatalf("status = %d, want %d", response.StatusCode, tc.want)
			}
		})
	}
}

func ownerOf(replicas []*replica, id blob.ID) *replica {
	owner, _ := replicas[0].client.Owner(id)
	for _, r := range replicas {
		if r.server.Listener.Addr().String() == owner {
			return r
		}
	}
	panic("owner is not a replica")
}

func waitFor(t *testing.T, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !condition() {
		if time.Now().After(deadline) {
			t.Fatal("condition not reached")
		}
		time.Sleep(time.Millisecond)
	}
}

func TestPushQueueIsBoundedWhileTheOwnerStalls(t *testing.T) {
	release := make(chan struct{})
	owner := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-release:
		case <-r.Context().Done():
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer owner.Close()
	defer close(release)
	ownerAddr := owner.Listener.Addr().String()
	membership, err := NewStatic("127.0.0.1:1", []string{ownerAddr})
	if err != nil {
		t.Fatal(err)
	}
	client, err := NewClient(membership, nil, ClientOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	const pushes = 1000
	before := runtime.NumGoroutine()
	for index := range pushes {
		data := []byte(fmt.Sprint(index))
		client.Push(ownerAddr, idOf(data), data)
	}
	dropped := testutil.ToFloat64(client.dropped)
	if dropped < pushes-maxQueuedPushes-maxPushes {
		t.Fatalf("dropped %v of %d pushes; the queue must hold at most %d", dropped, pushes, maxQueuedPushes+maxPushes)
	}
	if grown := runtime.NumGoroutine() - before; grown > 4*maxPushes {
		t.Fatalf("goroutines grew by %d while pushes were stalled", grown)
	}
}
