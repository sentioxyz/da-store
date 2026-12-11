package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/sentioxyz/da-store/da/blob"
	"github.com/sentioxyz/da-store/da/blob/cache"
	"github.com/sentioxyz/da-store/da/blob/instrument"
	"github.com/sentioxyz/da-store/da/peer"
)

// initialPeerLookupTimeout bounds the startup DNS lookup of the peer set;
// a failure is logged and the periodic refresh keeps trying.
const initialPeerLookupTimeout = 5 * time.Second

// readPath is the payload backend as the service sees it: the storage
// backend under latency metrics, optionally under the read cache, plus the
// HTTP planes that serve the peer protocol and /metrics.
type readPath struct {
	payload    blob.Backend
	membership *peer.Membership // nil without peer owners
	client     *peer.Client     // nil without peer owners
	planes     []httpPlane      // listeners not yet open
	registry   *prometheus.Registry
	// security wraps the peer plane's listener (--peer-tls-mode); nil
	// leaves every HTTP plane plaintext.
	security *listenSecurity
}

type httpPlane struct {
	name     string
	addr     string
	listener net.Listener
	server   *http.Server
}

func buildReadPath(ctx context.Context, cfg config, storage blob.Backend, logger *log.Logger, security *listenSecurity) (readPath, error) {
	registry := prometheus.NewRegistry()
	registry.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))

	payload, err := instrument.New(storage, registry)
	if err != nil {
		return readPath{}, err
	}
	path := readPath{payload: payload, registry: registry, security: security}
	if cfg.CacheMaxBytes > 0 {
		cacheConfig := cache.Config{
			MaxBytes:       int64(cfg.CacheMaxBytes),
			MaxObjectBytes: int64(cfg.CacheMaxObjectBytes),
			FillTimeout:    cfg.Limits.FetchSpecBudget,
			Registerer:     registry,
		}
		if cfg.peersEnabled() {
			if cfg.PeerDNS != "" {
				path.membership, err = peer.NewDNS(cfg.PeerSelfAddr, cfg.PeerDNS, nil)
			} else {
				path.membership, err = peer.NewStatic(cfg.PeerSelfAddr, cfg.peerAddrs())
			}
			if err != nil {
				return readPath{}, err
			}
			lookupCtx, cancel := context.WithTimeout(ctx, initialPeerLookupTimeout)
			if err := path.membership.Refresh(lookupCtx); err != nil {
				logger.Printf("peer membership: %v (retrying every %s)", err, peer.DNSRefreshInterval)
			}
			cancel()
			path.client, err = peer.NewClient(path.membership, registry, peer.ClientOptions{TLS: security.peerClientTLS()})
			if err != nil {
				return readPath{}, err
			}
			cacheConfig.Peers = path.client
		}
		cached, err := cache.New(payload, cacheConfig)
		if err != nil {
			path.stopClient()
			return readPath{}, err
		}
		path.payload = cached
		if cfg.peersEnabled() {
			handler, err := peer.Handler(cached, registry)
			if err != nil {
				path.stopClient()
				return readPath{}, err
			}
			server := peer.NewServer(handler)
			security.peerHTTP(server)
			path.planes = append(path.planes, httpPlane{name: "peer", addr: cfg.PeerListenAddr, server: server})
		}
	}
	if cfg.MetricsListenAddr != "" {
		mux := http.NewServeMux()
		mux.Handle("/metrics", promhttp.HandlerFor(registry, promhttp.HandlerOpts{}))
		path.planes = append(path.planes, httpPlane{
			name:   "metrics",
			addr:   cfg.MetricsListenAddr,
			server: &http.Server{Handler: mux, ReadHeaderTimeout: 10 * time.Second},
		})
	}
	return path, nil
}

func (path *readPath) stopClient() {
	if path.client != nil {
		path.client.Close()
	}
}

// listen opens every HTTP plane's listener, closing them all on failure.
func (path *readPath) listen() error {
	for index := range path.planes {
		plane := &path.planes[index]
		listener, err := net.Listen("tcp", plane.addr)
		if err != nil {
			path.closeListeners()
			return fmt.Errorf("listen on %s address %q: %w", plane.name, plane.addr, err)
		}
		if plane.name == "peer" {
			// --peer-tls-mode: unchanged when off.
			wrapped, err := path.security.wrap("peer", listener)
			if err != nil {
				_ = listener.Close()
				path.closeListeners()
				return err
			}
			listener = wrapped
		}
		plane.listener = listener
	}
	return nil
}

func (path *readPath) closeListeners() {
	for index := range path.planes {
		if listener := path.planes[index].listener; listener != nil {
			_ = listener.Close()
			path.planes[index].listener = nil
		}
	}
}

func serveHTTP(plane httpPlane, serveErrors chan<- error) {
	if err := plane.server.Serve(plane.listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
		serveErrors <- fmt.Errorf("%s-plane HTTP serve: %w", plane.name, err)
		return
	}
	serveErrors <- nil
}
