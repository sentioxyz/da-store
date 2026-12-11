package peer

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/sentioxyz/da-store/da/blob"
	"github.com/sentioxyz/da-store/da/blob/cache"
)

// Protocol: plain HTTP/1.1, cluster internal, the same channel-trust model as
// the v1 data plane. The path names one object as blob.ID.String().
//
//	GET /v1/blobs/<id>  200 bytes | 404 not in the store | 413 not cacheable | 5xx
//	PUT /v1/blobs/<id>  204 stored | 400 bytes do not match id | 409 not in the store | 413 not cacheable | 503 busy
const blobsPath = "/v1/blobs/"

const (
	dialTimeout = 2 * time.Second
	pushTimeout = 10 * time.Second
	// maxPushes workers push write-through bytes to owners. Up to
	// maxQueuedPushes pushes and maxQueuedPushBytes bytes wait for a worker
	// (one push of any size is always accepted into an empty queue);
	// pushes beyond that are dropped and the owner fills on the first read.
	maxPushes          = 4
	maxQueuedPushes    = 256
	maxQueuedPushBytes = 64 << 20

	readHeaderTTL = 10 * time.Second
	// Peer bodies are at most --cache-max-object-bytes and cross the
	// cluster network; these bound a stalled peer, not a healthy transfer.
	readTTL  = 30 * time.Second
	writeTTL = 60 * time.Second
)

// errOwnerRefused reports a response that is neither data nor not-found;
// the caller falls back to its own backend.
var errOwnerRefused = errors.New("peer: owner refused the request")

// Client implements cache.Peers over the peer protocol.
type Client struct {
	membership *Membership
	http       *http.Client
	scheme     string
	pushes     chan pushJob
	done       chan struct{}
	closeOnce  sync.Once
	workers    sync.WaitGroup
	queuedMu   sync.Mutex
	queued     int64
	requests   *prometheus.CounterVec
	dropped    prometheus.Counter
}

// ClientOptions tunes the client side.
type ClientOptions struct {
	// TLS, when set, dials every owner over HTTPS with this config;
	// nil dials plain HTTP, as before. The owner serves
	// HTTP/1.1 over a connection its listener has already handshaken, so
	// the client offers http/1.1 only.
	TLS *tls.Config
}

// NewClient builds the client side and registers its metrics (nil
// registerer leaves them unregistered).
func NewClient(membership *Membership, registerer prometheus.Registerer, options ClientOptions) (*Client, error) {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	transport.DialContext = (&net.Dialer{Timeout: dialTimeout, KeepAlive: 30 * time.Second}).DialContext
	transport.MaxIdleConnsPerHost = 16
	scheme := "http"
	if options.TLS != nil {
		config := options.TLS.Clone()
		config.NextProtos = []string{"http/1.1"}
		transport.TLSClientConfig = config
		transport.ForceAttemptHTTP2 = false
		transport.TLSNextProto = map[string]func(string, *tls.Conn) http.RoundTripper{}
		scheme = "https"
	}
	client := &Client{
		membership: membership,
		http:       &http.Client{Transport: transport},
		scheme:     scheme,
		pushes:     make(chan pushJob, maxQueuedPushes),
		done:       make(chan struct{}),
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "da_store_peer_requests_total",
			Help: "Peer protocol requests sent to owner replicas, by operation and outcome.",
		}, []string{"op", "outcome"}),
		dropped: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "da_store_peer_push_dropped_total",
			Help: "Write-through pushes dropped because the push queue was full.",
		}),
	}
	if registerer != nil {
		members := prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "da_store_peer_members",
			Help: "Replicas in the current peer membership, this one included.",
		}, func() float64 { return float64(len(membership.Members())) })
		for _, collector := range []prometheus.Collector{client.requests, client.dropped, members} {
			if err := registerer.Register(collector); err != nil {
				return nil, err
			}
		}
	}
	for range maxPushes {
		client.workers.Add(1)
		go client.pushWorker()
	}
	return client, nil
}

// Close stops the push workers; queued pushes are dropped.
func (c *Client) Close() {
	c.closeOnce.Do(func() { close(c.done) })
	c.workers.Wait()
}

type pushJob struct {
	owner string
	id    blob.ID
	data  []byte
}

// Owner implements cache.Peers.
func (c *Client) Owner(id blob.ID) (string, bool) {
	owner := Owner(c.membership.Members(), id)
	return owner, owner == c.membership.Self()
}

// Get implements cache.Peers. The cache verifies the returned bytes.
func (c *Client) Get(ctx context.Context, owner string, id blob.ID) ([]byte, bool, error) {
	data, found, err := c.get(ctx, owner, id)
	outcome := "ok"
	switch {
	case err != nil:
		outcome = "error"
	case !found:
		outcome = "not_found"
	}
	c.requests.WithLabelValues("get", outcome).Inc()
	return data, found, err
}

func (c *Client) get(ctx context.Context, owner string, id blob.ID) ([]byte, bool, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, c.blobURL(owner, id), nil)
	if err != nil {
		return nil, false, err
	}
	response, err := c.http.Do(request)
	if err != nil {
		return nil, false, fmt.Errorf("peer: get from %s: %w", owner, err)
	}
	defer response.Body.Close()
	switch response.StatusCode {
	case http.StatusOK:
	case http.StatusNotFound:
		return nil, false, nil
	default:
		return nil, false, fmt.Errorf("%w: get from %s: %s", errOwnerRefused, owner, response.Status)
	}
	data, err := io.ReadAll(io.LimitReader(response.Body, int64(id.Length)+1))
	if err != nil {
		return nil, false, fmt.Errorf("peer: get from %s: %w", owner, err)
	}
	return data, true, nil
}

// Push implements cache.Peers without blocking: the push is queued for a
// worker, or dropped when the queue is full.
func (c *Client) Push(owner string, id blob.ID, data []byte) {
	size := int64(len(data))
	c.queuedMu.Lock()
	defer c.queuedMu.Unlock()
	if c.queued > 0 && c.queued+size > maxQueuedPushBytes {
		c.dropped.Inc()
		return
	}
	select {
	case <-c.done:
		c.dropped.Inc()
	case c.pushes <- pushJob{owner: owner, id: id, data: data}:
		c.queued += size
	default:
		c.dropped.Inc()
	}
}

func (c *Client) pushWorker() {
	defer c.workers.Done()
	for {
		select {
		case <-c.done:
			return
		case job := <-c.pushes:
			ctx, cancel := context.WithTimeout(context.Background(), pushTimeout)
			go func() { // stop an in-flight push on Close
				select {
				case <-c.done:
					cancel()
				case <-ctx.Done():
				}
			}()
			outcome := "ok"
			if err := c.push(ctx, job.owner, job.id, job.data); err != nil {
				outcome = "error"
			}
			cancel()
			c.requests.WithLabelValues("push", outcome).Inc()
			c.queuedMu.Lock()
			c.queued -= int64(len(job.data))
			c.queuedMu.Unlock()
		}
	}
}

func (c *Client) push(ctx context.Context, owner string, id blob.ID, data []byte) error {
	request, err := http.NewRequestWithContext(ctx, http.MethodPut, c.blobURL(owner, id), bytes.NewReader(data))
	if err != nil {
		return err
	}
	response, err := c.http.Do(request)
	if err != nil {
		return err
	}
	_, _ = io.Copy(io.Discard, response.Body)
	response.Body.Close()
	if response.StatusCode != http.StatusNoContent {
		return fmt.Errorf("%w: push to %s: %s", errOwnerRefused, owner, response.Status)
	}
	return nil
}

func (c *Client) blobURL(owner string, id blob.ID) string {
	return c.scheme + "://" + owner + blobsPath + id.String()
}

// Source is the owner side of the protocol: the local cache.
type Source interface {
	Cacheable(id blob.ID) bool
	// Reserve takes n bytes of the in-flight transfer budget.
	Reserve(n int64) (release func(), ok bool)
	LoadLocal(ctx context.Context, id blob.ID) ([]byte, bool, error)
	// Accept stores verified bytes of an object the store holds.
	Accept(ctx context.Context, id blob.ID, data []byte) error
}

// Handler serves the peer protocol from source and registers its metrics.
func Handler(source Source, registerer prometheus.Registerer) (http.Handler, error) {
	served := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "da_store_peer_served_total",
		Help: "Peer protocol requests served as the owner, by operation and outcome.",
	}, []string{"op", "outcome"})
	if registerer != nil {
		if err := registerer.Register(served); err != nil {
			return nil, err
		}
	}
	return &handler{source: source, served: served}, nil
}

// NewServer wraps handler in an http.Server with protocol timeouts.
func NewServer(handler http.Handler) *http.Server {
	return &http.Server{Handler: handler, ReadHeaderTimeout: readHeaderTTL, ReadTimeout: readTTL, WriteTimeout: writeTTL, IdleTimeout: 2 * time.Minute}
}

type handler struct {
	source Source
	served *prometheus.CounterVec
}

func (h *handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	name, ok := strings.CutPrefix(r.URL.Path, blobsPath)
	if !ok {
		http.NotFound(w, r)
		return
	}
	id, err := blob.ParseID(name)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	switch r.Method {
	case http.MethodGet:
		h.served.WithLabelValues("get", h.get(w, r, id)).Inc()
	case http.MethodPut:
		h.served.WithLabelValues("push", h.put(w, r, id)).Inc()
	default:
		w.Header().Set("Allow", "GET, PUT")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (h *handler) get(w http.ResponseWriter, r *http.Request, id blob.ID) string {
	data, found, err := h.source.LoadLocal(r.Context(), id)
	switch {
	case errors.Is(err, cache.ErrNotCacheable):
		http.Error(w, err.Error(), http.StatusRequestEntityTooLarge)
		return "not_cacheable"
	case errors.Is(err, cache.ErrBusy):
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return "busy"
	case err != nil:
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return "error"
	case !found:
		http.Error(w, "object not found", http.StatusNotFound)
		return "not_found"
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.Itoa(len(data)))
	_, _ = w.Write(data)
	return "ok"
}

func (h *handler) put(w http.ResponseWriter, r *http.Request, id blob.ID) string {
	if !h.source.Cacheable(id) {
		http.Error(w, cache.ErrNotCacheable.Error(), http.StatusRequestEntityTooLarge)
		return "not_cacheable"
	}
	if r.ContentLength >= 0 && uint64(r.ContentLength) != id.Length {
		http.Error(w, "body length does not match the object id", http.StatusBadRequest)
		return "mismatch"
	}
	release, ok := h.source.Reserve(int64(id.Length))
	if !ok {
		http.Error(w, cache.ErrBusy.Error(), http.StatusServiceUnavailable)
		return "busy"
	}
	defer release()
	data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, int64(id.Length)+1))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return "error"
	}
	switch err := h.source.Accept(r.Context(), id, data); {
	case errors.Is(err, cache.ErrNotCacheable):
		http.Error(w, err.Error(), http.StatusRequestEntityTooLarge)
		return "not_cacheable"
	case errors.Is(err, cache.ErrDigestMismatch):
		http.Error(w, err.Error(), http.StatusBadRequest)
		return "mismatch"
	case errors.Is(err, cache.ErrNotStored):
		http.Error(w, err.Error(), http.StatusConflict)
		return "not_stored"
	case err != nil:
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return "error"
	}
	w.WriteHeader(http.StatusNoContent)
	return "ok"
}

var _ cache.Peers = (*Client)(nil)
