// Command da-store serves the Sentio payload store (PayloadStore +
// PayloadLifecycle) defined in arbiter-proto proto/da.proto.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"math"
	"net"
	"net/url"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"cloud.google.com/go/storage"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/sentioxyz/arbiter-core/transport"
	pb "github.com/sentioxyz/arbiter-proto/gen/pb"
	"github.com/sentioxyz/da-store/da/arbiterallowlist"
	"github.com/sentioxyz/da-store/da/blob"
	blobgcs "github.com/sentioxyz/da-store/da/blob/gcs"
	blobmem "github.com/sentioxyz/da-store/da/blob/mem"
	blobs3 "github.com/sentioxyz/da-store/da/blob/s3"
	"github.com/sentioxyz/da-store/da/core"
	ctlgcs "github.com/sentioxyz/da-store/da/ctl/gcs"
	ctlmem "github.com/sentioxyz/da-store/da/ctl/mem"
	ctls3 "github.com/sentioxyz/da-store/da/ctl/s3"
	"github.com/sentioxyz/da-store/da/gc"
	"github.com/sentioxyz/da-store/da/quota"
	"github.com/sentioxyz/da-store/da/releaseauth"
	"github.com/sentioxyz/da-store/da/s3client"
	storegrpc "github.com/sentioxyz/da-store/da/server"
	"github.com/sentioxyz/da-store/da/writeauth"
	"google.golang.org/api/option"
	"google.golang.org/grpc"
)

const gracefulShutdownTimeout = 30 * time.Second

// Storage backends selectable with --storage-backend.
const (
	backendGCS = "gcs"
	backendS3  = "s3"
)

type config struct {
	StorageBackend    string
	PayloadBucket     string
	ControlBucket     string
	GCSProject        string
	GCSCredentials    string
	S3Endpoint        string
	S3Region          string
	S3AccessKeyID     string
	S3SecretAccessKey string
	// S3AllowHTTP accepts a plaintext --s3-endpoint that is not loopback,
	// such as an in-cluster RustFS Service (tiered-storage design §5.7).
	S3AllowHTTP       bool
	DataListenAddr    string
	ControlListenAddr string
	Enforcement       string
	// ReleasePins authority verification (--enforcement=dry_run|on).
	ReleaseAuthorityAddresses string
	ReleaseAuthMaxSkew        time.Duration
	// ReleaseAuthoritySource is static (ReleaseAuthorityAddresses) or follow
	// (the Arbiter's committed operational set, read from
	// ReleaseAuthorityArbiter; da/arbiterauthority).
	ReleaseAuthoritySource       string
	ReleaseAuthorityArbiter      string
	ReleaseAuthorityNetworkID    string
	ReleaseAuthorityPollInterval time.Duration
	// ArbiterTLS* secure both Arbiter followers (--write-allowlist-arbiter,
	// --release-authority-source=follow): TLS that verifies each voter's
	// certificate against the network CA (da/arbitertls).
	ArbiterTLSCAFile     string
	ArbiterTLSCertFile   string
	ArbiterTLSKeyFile    string
	ArbiterTLSServerName string
	// Inbound transport security of the data and control gRPC planes:
	// off (default), dual, tls or mtls per plane, one
	// server certificate and client CA bundle for both.
	DataTLSMode        string
	ControlTLSMode     string
	ListenTLSCertFile  string
	ListenTLSKeyFile   string
	ListenTLSCAFile    string
	ListenTLSNetworkID string
	// The peer cache plane (--peer-listen-addr): its listener's mode and how
	// this replica dials the other owners; both use the --listen-tls-* files.
	PeerTLSMode string
	PeerTLSDial string
	Dev         bool
	Limits      core.Limits

	// Read cache, peer owners and metrics; all off by default.
	CacheMaxBytes       uint64
	CacheMaxObjectBytes uint64
	PeerListenAddr      string
	PeerSelfAddr        string
	PeerAddrs           string
	PeerDNS             string
	MetricsListenAddr   string

	// Put authentication and per-writer rate quota; both off by default.
	WriteAuth            string
	WriteAllowlistFile   string
	WriteAllowlistReload time.Duration
	// The allowlist source is either the file above or the arbiter's
	// TableRegistry (si_indexers), never both.
	WriteAllowlistArbiter        string
	WriteAllowlistArbiterMaxRecv int
	WriteNetworkID               string
	WriteAuthMaxSkew             time.Duration
	WriteQuota                   string
	WriteQuotaPutsPerSec         float64
	WriteQuotaPutsBurst          uint64
	WriteQuotaBytesPerSec        float64
	WriteQuotaBytesBurst         uint64
	// Per-writer lifetime stored-bytes cap; off by default. Nothing is
	// collected yet, so the ledger only grows.
	WriteStoredBytesQuota string
	WriteStoredBytesLimit uint64
	WriteStoredBytesFlush time.Duration
	// Refusal of puts by indexers the arbiter quarantines; off by default.
	// Only the arbiter source carries the quarantine.
	WriteQuarantine string
	// Object ownership records (on the put path) and the logical GC that
	// reads them; both off by default. --gc other than off needs
	// --object-records=on and the stored-bytes ledger.
	ObjectRecords  string
	GC             string
	GCInterval     time.Duration
	GCGrace        time.Duration
	GCSweeperLease time.Duration

	// The archive tier; off by default.
	archiveConfig
}

func defaultConfig() config {
	return config{
		StorageBackend:               backendGCS,
		S3Region:                     s3client.DefaultRegion,
		archiveConfig:                defaultArchiveConfig(),
		DataListenAddr:               ":9001",
		ControlListenAddr:            ":9002",
		DataTLSMode:                  string(transport.ModeOff),
		ControlTLSMode:               string(transport.ModeOff),
		PeerTLSMode:                  string(transport.ModeOff),
		PeerTLSDial:                  peerDialPlaintext,
		Enforcement:                  "off",
		ReleaseAuthMaxSkew:           releaseauth.DefaultMaxSkew,
		ReleaseAuthoritySource:       releaseAuthoritySourceStatic,
		ReleaseAuthorityPollInterval: 15 * time.Second,
		// The object-size limit only matters once --cache-max-bytes turns
		// the cache on.
		CacheMaxObjectBytes:  8 << 20,
		WriteAuth:            string(storegrpc.ModeOff),
		WriteAllowlistReload: 30 * time.Second,
		// The first message of every registry watch is the whole registry.
		WriteAllowlistArbiterMaxRecv: arbiterallowlist.DefaultMaxRecvMsgSize,
		WriteAuthMaxSkew:             writeauth.DefaultMaxSkew,
		WriteQuota:                   string(storegrpc.ModeOff),
		// Generous defaults, meant to be tuned from dry_run metrics. Every
		// put counts against the put bucket (an ingress put, the SNode's
		// re-put and lease refreshes: roughly 3 puts per statement); only
		// content not yet stored counts against the byte bucket.
		WriteQuotaPutsPerSec:  200,
		WriteQuotaPutsBurst:   2000,
		WriteQuotaBytesPerSec: 64 << 20,
		WriteQuotaBytesBurst:  1 << 30,
		WriteStoredBytesQuota: string(storegrpc.ModeOff),
		WriteQuarantine:       string(storegrpc.ModeOff),
		ObjectRecords:         objectRecordsOff,
		GC:                    string(gc.ModeOff),
		GCInterval:            time.Hour,
		GCGrace:               time.Hour,
		GCSweeperLease:        15 * time.Minute,
		// Generous: without GC the cap is a lifetime budget.
		WriteStoredBytesLimit: 1 << 40,
		WriteStoredBytesFlush: 5 * time.Second,
		Limits: core.Limits{
			MaxInlineBytes:           2 << 20,
			MaxChunkBytes:            256 << 10,
			MaxBatchRefs:             1024,
			MaxPayloadBytes:          256 << 20,
			IngestLeaseMS:            600_000,
			MaxConcurrentPutsGlobal:  32,
			MaxConcurrentPutsPeer:    8,
			MaxConcurrentFetchGlobal: 64,
			MaxConcurrentFetchPeer:   16,
			FetchSpecBudget:          30 * time.Second,
			PutNoProgressTimeout:     45 * time.Second,
			PutMaxDuration:           15 * time.Minute,
		},
	}
}

func main() {
	logger := log.New(os.Stderr, "da-store: ", log.LstdFlags|log.LUTC)
	cfg, err := parseConfig(os.Args[1:], os.LookupEnv, os.Stderr)
	if err != nil {
		if !errors.Is(err, flag.ErrHelp) {
			logger.Printf("configuration error: %v", err)
		}
		if errors.Is(err, flag.ErrHelp) {
			return
		}
		os.Exit(2)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, cfg, logger); err != nil {
		logger.Printf("stopped with error: %v", err)
		os.Exit(1)
	}
}

func parseConfig(args []string, lookupEnv func(string) (string, bool), output *os.File) (config, error) {
	cfg := defaultConfig()
	if err := applyEnvironment(&cfg, lookupEnv); err != nil {
		return config{}, err
	}

	flags := flag.NewFlagSet("da-store", flag.ContinueOnError)
	flags.SetOutput(output)
	flags.StringVar(&cfg.StorageBackend, "storage-backend", cfg.StorageBackend, "storage backend outside dev mode: gcs or s3 (env DA_STORE_STORAGE_BACKEND)")
	flags.StringVar(&cfg.PayloadBucket, "payload-bucket", cfg.PayloadBucket, "immutable payload bucket (env DA_STORE_PAYLOAD_BUCKET)")
	flags.StringVar(&cfg.ControlBucket, "control-bucket", cfg.ControlBucket, "mutable pin/CAS bucket (env DA_STORE_CONTROL_BUCKET)")
	flags.StringVar(&cfg.GCSProject, "gcs-project", cfg.GCSProject, "gcs backend: quota/billing project (env DA_STORE_GCS_PROJECT or GOOGLE_CLOUD_PROJECT)")
	flags.StringVar(&cfg.GCSCredentials, "gcs-credentials-file", cfg.GCSCredentials, "gcs backend: service-account JSON file; empty uses ADC (env DA_STORE_GCS_CREDENTIALS_FILE or GOOGLE_APPLICATION_CREDENTIALS)")
	flags.StringVar(&cfg.S3Endpoint, "s3-endpoint", cfg.S3Endpoint, "s3 backend: endpoint URL, e.g. https://<account_id>.r2.cloudflarestorage.com (env DA_STORE_S3_ENDPOINT); credentials come only from DA_STORE_S3_ACCESS_KEY_ID and DA_STORE_S3_SECRET_ACCESS_KEY")
	flags.BoolVar(&cfg.S3AllowHTTP, "s3-allow-http", cfg.S3AllowHTTP, "s3 backend: accept a plaintext http --s3-endpoint that is not loopback, e.g. an in-cluster object store Service; never set it for an endpoint reached over the internet (env DA_STORE_S3_ALLOW_HTTP)")
	registerArchiveFlags(flags, &cfg.archiveConfig)
	flags.StringVar(&cfg.S3Region, "s3-region", cfg.S3Region, "s3 backend: SigV4 signing region, auto for R2 (env DA_STORE_S3_REGION)")
	flags.StringVar(&cfg.DataListenAddr, "data-listen-addr", cfg.DataListenAddr, "PayloadStore listen address (env DA_STORE_DATA_LISTEN_ADDR)")
	flags.StringVar(&cfg.ControlListenAddr, "control-listen-addr", cfg.ControlListenAddr, "PayloadLifecycle listen address (env DA_STORE_CONTROL_LISTEN_ADDR)")
	flags.StringVar(&cfg.Enforcement, "enforcement", cfg.Enforcement, "ReleasePins authority_jws verification: off (default), dry_run (verify, count and keep the per-key release_seq watermark, refuse nothing) or on (refuse a failed token, a missing release_seq or one at or below the key's watermark) (env DA_STORE_ENFORCEMENT)")
	flags.StringVar(&cfg.ReleaseAuthorityAddresses, "release-authority-addresses", cfg.ReleaseAuthorityAddresses, "comma-separated Arbiter authority addresses a ReleasePins authority_jws must recover to; required with --enforcement=dry_run or on (env DA_STORE_RELEASE_AUTHORITY_ADDRESSES)")
	flags.DurationVar(&cfg.ReleaseAuthMaxSkew, "release-auth-max-skew", cfg.ReleaseAuthMaxSkew, "largest accepted |now - iat| of a ReleasePins authority_jws (env DA_STORE_RELEASE_AUTH_MAX_SKEW)")
	flags.StringVar(&cfg.ReleaseAuthoritySource, "release-authority-source", cfg.ReleaseAuthoritySource, "where the ReleasePins authority list comes from with --enforcement=dry_run or on: static (default, --release-authority-addresses) or follow (the Arbiter's committed operational set via --release-authority-arbiter; trusts the data-plane answer, see docs/operations.md) (env DA_STORE_RELEASE_AUTHORITY_SOURCE)")
	flags.StringVar(&cfg.ReleaseAuthorityArbiter, "release-authority-arbiter", cfg.ReleaseAuthorityArbiter, "comma-separated Arbiter voter data-plane gRPC addresses serving ConsensusHistoryService; required with --release-authority-source=follow (env DA_STORE_RELEASE_AUTHORITY_ARBITER)")
	flags.StringVar(&cfg.ReleaseAuthorityNetworkID, "release-authority-network-id", cfg.ReleaseAuthorityNetworkID, "the network the followed consensus history must name; required with --release-authority-source=follow (env DA_STORE_RELEASE_AUTHORITY_NETWORK_ID)")
	flags.DurationVar(&cfg.ReleaseAuthorityPollInterval, "release-authority-poll-interval", cfg.ReleaseAuthorityPollInterval, "wait between consensus history polls with --release-authority-source=follow (env DA_STORE_RELEASE_AUTHORITY_POLL_INTERVAL)")
	flags.StringVar(&cfg.ArbiterTLSCAFile, "arbiter-tls-ca-file", cfg.ArbiterTLSCAFile, "network CA bundle; set, both Arbiter followers dial over TLS and accept only a voter of their network (--write-network-id, --release-authority-network-id) (env DA_STORE_ARBITER_TLS_CA_FILE)")
	flags.StringVar(&cfg.ArbiterTLSCertFile, "arbiter-tls-cert-file", cfg.ArbiterTLSCertFile, "the store's own certificate (a da identity) presented to the Arbiter; needed once its data plane is mtls (env DA_STORE_ARBITER_TLS_CERT_FILE)")
	flags.StringVar(&cfg.ArbiterTLSKeyFile, "arbiter-tls-key-file", cfg.ArbiterTLSKeyFile, "key of --arbiter-tls-cert-file (env DA_STORE_ARBITER_TLS_KEY_FILE)")
	flags.StringVar(&cfg.ArbiterTLSServerName, "arbiter-tls-server-name", cfg.ArbiterTLSServerName, "name verified against the voter certificates instead of the dialled host (env DA_STORE_ARBITER_TLS_SERVER_NAME)")
	flags.StringVar(&cfg.DataTLSMode, "data-tls-mode", cfg.DataTLSMode, "PayloadStore (--data-listen-addr) transport: off (default, plaintext), dual (plaintext and TLS on one port), tls or mtls (client certificate required); a client certificate must name a snode, member, verifier, voter or observer of --listen-tls-network-id (env DA_STORE_DATA_TLS_MODE)")
	flags.StringVar(&cfg.ControlTLSMode, "control-tls-mode", cfg.ControlTLSMode, "PayloadLifecycle (--control-listen-addr) transport: off (default), dual, tls or mtls; a client certificate must name a voter of --listen-tls-network-id (env DA_STORE_CONTROL_TLS_MODE)")
	flags.StringVar(&cfg.ListenTLSCertFile, "listen-tls-cert-file", cfg.ListenTLSCertFile, "server certificate chain of the TLS planes, re-read when it changes (env DA_STORE_LISTEN_TLS_CERT_FILE)")
	flags.StringVar(&cfg.ListenTLSKeyFile, "listen-tls-key-file", cfg.ListenTLSKeyFile, "key of --listen-tls-cert-file (env DA_STORE_LISTEN_TLS_KEY_FILE)")
	flags.StringVar(&cfg.ListenTLSCAFile, "listen-tls-ca-file", cfg.ListenTLSCAFile, "network CA bundle client certificates are verified against, re-read when it changes (env DA_STORE_LISTEN_TLS_CA_FILE)")
	flags.StringVar(&cfg.PeerTLSMode, "peer-tls-mode", cfg.PeerTLSMode, "peer cache plane (--peer-listen-addr) transport: off (default), dual, tls or mtls; a client certificate must name a da identity of --listen-tls-network-id (env DA_STORE_PEER_TLS_MODE)")
	flags.StringVar(&cfg.PeerTLSDial, "peer-tls-dial", cfg.PeerTLSDial, "how this replica dials the other owners' peer plane: plaintext (default) or tls, verifying a da identity of --listen-tls-network-id and presenting --listen-tls-cert-file (env DA_STORE_PEER_TLS_DIAL)")
	flags.StringVar(&cfg.ListenTLSNetworkID, "listen-tls-network-id", cfg.ListenTLSNetworkID, "the network every client certificate must name (env DA_STORE_LISTEN_TLS_NETWORK_ID)")
	flags.BoolVar(&cfg.Dev, "dev", cfg.Dev, "use memory backends and one shared listener (env DA_STORE_DEV)")
	flags.Uint64Var(&cfg.Limits.MaxInlineBytes, "max-inline-bytes", cfg.Limits.MaxInlineBytes, "maximum unary payload bytes (env DA_STORE_MAX_INLINE_BYTES)")
	flags.Uint64Var(&cfg.Limits.MaxChunkBytes, "max-chunk-bytes", cfg.Limits.MaxChunkBytes, "maximum streamed chunk bytes (env DA_STORE_MAX_CHUNK_BYTES)")
	flags.Var((*uintValue)(&cfg.Limits.MaxBatchRefs), "max-batch-refs", "maximum refs per batch (env DA_STORE_MAX_BATCH_REFS)")
	flags.Uint64Var(&cfg.Limits.MaxPayloadBytes, "max-payload-bytes", cfg.Limits.MaxPayloadBytes, "maximum payload bytes (env DA_STORE_MAX_PAYLOAD_BYTES)")
	flags.Uint64Var(&cfg.Limits.IngestLeaseMS, "ingest-lease-ms", cfg.Limits.IngestLeaseMS, "advertised ingest lease in milliseconds (env DA_STORE_INGEST_LEASE_MS)")
	flags.Var((*uintValue)(&cfg.Limits.MaxConcurrentPutsGlobal), "max-concurrent-puts-global", "global put concurrency (env DA_STORE_MAX_CONCURRENT_PUTS_GLOBAL)")
	flags.Var((*uintValue)(&cfg.Limits.MaxConcurrentPutsPeer), "max-concurrent-puts-peer", "per-peer put concurrency (env DA_STORE_MAX_CONCURRENT_PUTS_PEER)")
	flags.Var((*uintValue)(&cfg.Limits.MaxConcurrentFetchGlobal), "max-concurrent-fetches-global", "global fetch concurrency (env DA_STORE_MAX_CONCURRENT_FETCHES_GLOBAL)")
	flags.Var((*uintValue)(&cfg.Limits.MaxConcurrentFetchPeer), "max-concurrent-fetches-peer", "per-peer fetch concurrency (env DA_STORE_MAX_CONCURRENT_FETCHES_PEER)")
	flags.DurationVar(&cfg.Limits.FetchSpecBudget, "fetch-spec-budget", cfg.Limits.FetchSpecBudget, "max wait for one backend read of a fetch spec — a stall detector, not a whole-spec deadline (env DA_STORE_FETCH_SPEC_BUDGET)")
	flags.DurationVar(&cfg.Limits.PutNoProgressTimeout, "put-no-progress-timeout", cfg.Limits.PutNoProgressTimeout, "streamed-put no-progress deadline (env DA_STORE_PUT_NO_PROGRESS_TIMEOUT)")
	flags.DurationVar(&cfg.Limits.PutMaxDuration, "put-max-duration", cfg.Limits.PutMaxDuration, "streamed-put total deadline (env DA_STORE_PUT_MAX_DURATION)")
	flags.Uint64Var(&cfg.CacheMaxBytes, "cache-max-bytes", cfg.CacheMaxBytes, "read cache memory budget in bytes; 0 disables the cache (env DA_STORE_CACHE_MAX_BYTES)")
	flags.Uint64Var(&cfg.CacheMaxObjectBytes, "cache-max-object-bytes", cfg.CacheMaxObjectBytes, "largest payload the read cache holds; larger payloads bypass it (env DA_STORE_CACHE_MAX_OBJECT_BYTES)")
	flags.StringVar(&cfg.PeerListenAddr, "peer-listen-addr", cfg.PeerListenAddr, "peer cache protocol listen address; empty disables peer owners (env DA_STORE_PEER_LISTEN_ADDR)")
	flags.StringVar(&cfg.PeerSelfAddr, "peer-self-addr", cfg.PeerSelfAddr, "this replica's peer address as other replicas reach it, host:port; with --peer-dns use the pod IP (env DA_STORE_PEER_SELF_ADDR)")
	flags.StringVar(&cfg.PeerAddrs, "peer-addrs", cfg.PeerAddrs, "static peer membership, comma-separated host:port list (env DA_STORE_PEER_ADDRS)")
	flags.StringVar(&cfg.PeerDNS, "peer-dns", cfg.PeerDNS, "peer membership from the A records of this name, e.g. a headless Service, on the port of --peer-self-addr (env DA_STORE_PEER_DNS)")
	flags.StringVar(&cfg.MetricsListenAddr, "metrics-listen-addr", cfg.MetricsListenAddr, "Prometheus /metrics listen address; empty disables it (env DA_STORE_METRICS_LISTEN_ADDR)")
	flags.StringVar(&cfg.WriteAuth, "write-auth", cfg.WriteAuth, "put authentication: off, dry_run or enforce (env DA_STORE_WRITE_AUTH)")
	flags.StringVar(&cfg.WriteAllowlistFile, "write-allowlist-file", cfg.WriteAllowlistFile, "JSON allowlist of writers (network_id, writers[indexer_id, signer, snode_node_id]); this or --write-allowlist-arbiter is required unless --write-auth=off (env DA_STORE_WRITE_ALLOWLIST_FILE)")
	flags.StringVar(&cfg.WriteAllowlistArbiter, "write-allowlist-arbiter", cfg.WriteAllowlistArbiter, "comma-separated arbiter voter gRPC addresses; the allowlist follows the TableRegistry si_indexers (env DA_STORE_WRITE_ALLOWLIST_ARBITER)")
	flags.IntVar(&cfg.WriteAllowlistArbiterMaxRecv, "write-allowlist-arbiter-max-recv-bytes", cfg.WriteAllowlistArbiterMaxRecv, "largest TableRegistry message accepted from the arbiter (env DA_STORE_WRITE_ALLOWLIST_ARBITER_MAX_RECV_BYTES)")
	flags.StringVar(&cfg.WriteNetworkID, "write-network-id", cfg.WriteNetworkID, "the network every put token must name; required with --write-allowlist-arbiter, and must match the file's network_id with --write-allowlist-file (env DA_STORE_WRITE_NETWORK_ID)")
	flags.DurationVar(&cfg.WriteAllowlistReload, "write-allowlist-reload", cfg.WriteAllowlistReload, "allowlist file re-read interval (env DA_STORE_WRITE_ALLOWLIST_RELOAD)")
	flags.DurationVar(&cfg.WriteAuthMaxSkew, "write-auth-max-skew", cfg.WriteAuthMaxSkew, "largest accepted |now - iat| of a put token (env DA_STORE_WRITE_AUTH_MAX_SKEW)")
	flags.StringVar(&cfg.WriteQuota, "write-quota", cfg.WriteQuota, "per-writer put rate quota: off, dry_run or enforce; needs --write-auth, enforce needs --write-auth=enforce (env DA_STORE_WRITE_QUOTA)")
	flags.Float64Var(&cfg.WriteQuotaPutsPerSec, "write-quota-puts-per-sec", cfg.WriteQuotaPutsPerSec, "per-writer put rate (env DA_STORE_WRITE_QUOTA_PUTS_PER_SEC)")
	flags.Uint64Var(&cfg.WriteQuotaPutsBurst, "write-quota-puts-burst", cfg.WriteQuotaPutsBurst, "per-writer put burst (env DA_STORE_WRITE_QUOTA_PUTS_BURST)")
	flags.Float64Var(&cfg.WriteQuotaBytesPerSec, "write-quota-bytes-per-sec", cfg.WriteQuotaBytesPerSec, "per-writer rate of new (not deduplicated) payload bytes (env DA_STORE_WRITE_QUOTA_BYTES_PER_SEC)")
	flags.Uint64Var(&cfg.WriteQuotaBytesBurst, "write-quota-bytes-burst", cfg.WriteQuotaBytesBurst, "per-writer burst of new payload bytes; at least --max-payload-bytes (env DA_STORE_WRITE_QUOTA_BYTES_BURST)")
	flags.StringVar(&cfg.WriteStoredBytesQuota, "write-stored-bytes-quota", cfg.WriteStoredBytesQuota, "per-writer cap on payload bytes stored first: off, dry_run or enforce; a lifetime cap unless --gc=on reclaims collectable objects; needs --write-auth, enforce needs --write-auth=enforce (env DA_STORE_WRITE_STORED_BYTES_QUOTA)")
	flags.StringVar(&cfg.WriteQuarantine, "write-quarantine", cfg.WriteQuarantine, "puts by indexers in the arbiter's quarantined_indexers: off, dry_run (count) or enforce (refuse PERMISSION_DENIED); needs --write-allowlist-arbiter, enforce needs --write-auth=enforce (env DA_STORE_WRITE_QUARANTINE)")
	flags.Uint64Var(&cfg.WriteStoredBytesLimit, "write-stored-bytes-limit", cfg.WriteStoredBytesLimit, "per-writer stored-bytes cap; at least --max-payload-bytes (env DA_STORE_WRITE_STORED_BYTES_LIMIT)")
	flags.StringVar(&cfg.ObjectRecords, "object-records", cfg.ObjectRecords, "record per-object ownership on every put: off (default) or on; records accumulate before --gc is turned on (env DA_STORE_OBJECT_RECORDS)")
	flags.StringVar(&cfg.GC, "gc", cfg.GC, "logical GC that recomputes each writer's live stored bytes: off (default), dry_run (sweep and export metrics, write nothing) or on (overwrite the stored-bytes ledger); needs --object-records=on and --write-stored-bytes-quota (env DA_STORE_GC)")
	flags.DurationVar(&cfg.GCInterval, "gc-interval", cfg.GCInterval, "time between GC sweeps; the first runs 1-2 minutes after start (env DA_STORE_GC_INTERVAL)")
	flags.DurationVar(&cfg.GCGrace, "gc-grace", cfg.GCGrace, "safety margin on top of the ingest lease before an unpinned object is collectable; also the object ownership-transfer delay, used even with --gc=off (env DA_STORE_GC_GRACE)")
	flags.DurationVar(&cfg.GCSweeperLease, "gc-sweeper-lease", cfg.GCSweeperLease, "how long one acquisition or renewal of the sweeper lease lasts; a sweep renews it every third of this, so keep it well above one control-store call (env DA_STORE_GC_SWEEPER_LEASE)")
	flags.DurationVar(&cfg.WriteStoredBytesFlush, "write-stored-bytes-flush", cfg.WriteStoredBytesFlush, "how often each replica folds its writers' new stored bytes into the control-bucket ledger; at least 1s (env DA_STORE_WRITE_STORED_BYTES_FLUSH)")
	if err := flags.Parse(args); err != nil {
		return config{}, err
	}
	if flags.NArg() != 0 {
		return config{}, fmt.Errorf("unexpected positional arguments: %s", strings.Join(flags.Args(), " "))
	}
	return cfg, nil
}

// uintValue lets flag.FlagSet populate uint32 limit fields while retaining
// flag's native unsigned-integer parsing and overflow checks below.
type uintValue uint32

func (value *uintValue) String() string {
	if value == nil {
		return "0"
	}
	return strconv.FormatUint(uint64(*value), 10)
}

func (value *uintValue) Set(raw string) error {
	parsed, err := strconv.ParseUint(raw, 0, 32)
	if err != nil {
		return err
	}
	*value = uintValue(parsed)
	return nil
}

func (value *uintValue) IsBoolFlag() bool { return false }

func applyEnvironment(cfg *config, lookupEnv func(string) (string, bool)) error {
	setStringFromEnv(&cfg.StorageBackend, lookupEnv, "DA_STORE_STORAGE_BACKEND")
	setStringFromEnv(&cfg.S3Endpoint, lookupEnv, "DA_STORE_S3_ENDPOINT")
	setStringFromEnv(&cfg.S3Region, lookupEnv, "DA_STORE_S3_REGION")
	setStringFromEnv(&cfg.S3AccessKeyID, lookupEnv, "DA_STORE_S3_ACCESS_KEY_ID")
	setStringFromEnv(&cfg.S3SecretAccessKey, lookupEnv, "DA_STORE_S3_SECRET_ACCESS_KEY")
	if err := setBoolFromEnv(&cfg.S3AllowHTTP, lookupEnv, "DA_STORE_S3_ALLOW_HTTP"); err != nil {
		return err
	}
	if err := applyArchiveEnvironment(&cfg.archiveConfig, lookupEnv); err != nil {
		return err
	}
	setStringFromEnv(&cfg.PayloadBucket, lookupEnv, "DA_STORE_PAYLOAD_BUCKET")
	setStringFromEnv(&cfg.ControlBucket, lookupEnv, "DA_STORE_CONTROL_BUCKET")
	setStringFromEnv(&cfg.GCSProject, lookupEnv, "DA_STORE_GCS_PROJECT", "GOOGLE_CLOUD_PROJECT")
	setStringFromEnv(&cfg.GCSCredentials, lookupEnv, "DA_STORE_GCS_CREDENTIALS_FILE", "GOOGLE_APPLICATION_CREDENTIALS")
	setStringFromEnv(&cfg.DataListenAddr, lookupEnv, "DA_STORE_DATA_LISTEN_ADDR")
	setStringFromEnv(&cfg.ControlListenAddr, lookupEnv, "DA_STORE_CONTROL_LISTEN_ADDR")
	setStringFromEnv(&cfg.Enforcement, lookupEnv, "DA_STORE_ENFORCEMENT")
	setStringFromEnv(&cfg.ReleaseAuthorityAddresses, lookupEnv, "DA_STORE_RELEASE_AUTHORITY_ADDRESSES")
	if err := setDurationFromEnv(&cfg.ReleaseAuthMaxSkew, lookupEnv, "DA_STORE_RELEASE_AUTH_MAX_SKEW"); err != nil {
		return err
	}
	setStringFromEnv(&cfg.ReleaseAuthoritySource, lookupEnv, "DA_STORE_RELEASE_AUTHORITY_SOURCE")
	setStringFromEnv(&cfg.ReleaseAuthorityArbiter, lookupEnv, "DA_STORE_RELEASE_AUTHORITY_ARBITER")
	setStringFromEnv(&cfg.ReleaseAuthorityNetworkID, lookupEnv, "DA_STORE_RELEASE_AUTHORITY_NETWORK_ID")
	setStringFromEnv(&cfg.ArbiterTLSCAFile, lookupEnv, "DA_STORE_ARBITER_TLS_CA_FILE")
	setStringFromEnv(&cfg.ArbiterTLSCertFile, lookupEnv, "DA_STORE_ARBITER_TLS_CERT_FILE")
	setStringFromEnv(&cfg.ArbiterTLSKeyFile, lookupEnv, "DA_STORE_ARBITER_TLS_KEY_FILE")
	setStringFromEnv(&cfg.ArbiterTLSServerName, lookupEnv, "DA_STORE_ARBITER_TLS_SERVER_NAME")
	setStringFromEnv(&cfg.DataTLSMode, lookupEnv, "DA_STORE_DATA_TLS_MODE")
	setStringFromEnv(&cfg.ControlTLSMode, lookupEnv, "DA_STORE_CONTROL_TLS_MODE")
	setStringFromEnv(&cfg.ListenTLSCertFile, lookupEnv, "DA_STORE_LISTEN_TLS_CERT_FILE")
	setStringFromEnv(&cfg.ListenTLSKeyFile, lookupEnv, "DA_STORE_LISTEN_TLS_KEY_FILE")
	setStringFromEnv(&cfg.ListenTLSCAFile, lookupEnv, "DA_STORE_LISTEN_TLS_CA_FILE")
	setStringFromEnv(&cfg.ListenTLSNetworkID, lookupEnv, "DA_STORE_LISTEN_TLS_NETWORK_ID")
	setStringFromEnv(&cfg.PeerTLSMode, lookupEnv, "DA_STORE_PEER_TLS_MODE")
	setStringFromEnv(&cfg.PeerTLSDial, lookupEnv, "DA_STORE_PEER_TLS_DIAL")
	if err := setDurationFromEnv(&cfg.ReleaseAuthorityPollInterval, lookupEnv, "DA_STORE_RELEASE_AUTHORITY_POLL_INTERVAL"); err != nil {
		return err
	}
	setStringFromEnv(&cfg.PeerListenAddr, lookupEnv, "DA_STORE_PEER_LISTEN_ADDR")
	setStringFromEnv(&cfg.PeerSelfAddr, lookupEnv, "DA_STORE_PEER_SELF_ADDR")
	setStringFromEnv(&cfg.PeerAddrs, lookupEnv, "DA_STORE_PEER_ADDRS")
	setStringFromEnv(&cfg.PeerDNS, lookupEnv, "DA_STORE_PEER_DNS")
	setStringFromEnv(&cfg.MetricsListenAddr, lookupEnv, "DA_STORE_METRICS_LISTEN_ADDR")
	setStringFromEnv(&cfg.WriteAuth, lookupEnv, "DA_STORE_WRITE_AUTH")
	setStringFromEnv(&cfg.WriteAllowlistFile, lookupEnv, "DA_STORE_WRITE_ALLOWLIST_FILE")
	setStringFromEnv(&cfg.WriteAllowlistArbiter, lookupEnv, "DA_STORE_WRITE_ALLOWLIST_ARBITER")
	setStringFromEnv(&cfg.WriteNetworkID, lookupEnv, "DA_STORE_WRITE_NETWORK_ID")
	setStringFromEnv(&cfg.WriteQuota, lookupEnv, "DA_STORE_WRITE_QUOTA")
	setStringFromEnv(&cfg.WriteStoredBytesQuota, lookupEnv, "DA_STORE_WRITE_STORED_BYTES_QUOTA")
	setStringFromEnv(&cfg.WriteQuarantine, lookupEnv, "DA_STORE_WRITE_QUARANTINE")
	setStringFromEnv(&cfg.ObjectRecords, lookupEnv, "DA_STORE_OBJECT_RECORDS")
	setStringFromEnv(&cfg.GC, lookupEnv, "DA_STORE_GC")
	for _, item := range []struct {
		target *time.Duration
		name   string
	}{
		{&cfg.GCInterval, "DA_STORE_GC_INTERVAL"},
		{&cfg.GCGrace, "DA_STORE_GC_GRACE"},
		{&cfg.GCSweeperLease, "DA_STORE_GC_SWEEPER_LEASE"},
	} {
		if err := setDurationFromEnv(item.target, lookupEnv, item.name); err != nil {
			return err
		}
	}
	if err := setUint64FromEnv(&cfg.WriteStoredBytesLimit, lookupEnv, "DA_STORE_WRITE_STORED_BYTES_LIMIT"); err != nil {
		return err
	}
	if err := setDurationFromEnv(&cfg.WriteStoredBytesFlush, lookupEnv, "DA_STORE_WRITE_STORED_BYTES_FLUSH"); err != nil {
		return err
	}
	if err := setDurationFromEnv(&cfg.WriteAllowlistReload, lookupEnv, "DA_STORE_WRITE_ALLOWLIST_RELOAD"); err != nil {
		return err
	}
	if err := setDurationFromEnv(&cfg.WriteAuthMaxSkew, lookupEnv, "DA_STORE_WRITE_AUTH_MAX_SKEW"); err != nil {
		return err
	}
	if err := setIntFromEnv(&cfg.WriteAllowlistArbiterMaxRecv, lookupEnv, "DA_STORE_WRITE_ALLOWLIST_ARBITER_MAX_RECV_BYTES"); err != nil {
		return err
	}
	if err := setFloat64FromEnv(&cfg.WriteQuotaPutsPerSec, lookupEnv, "DA_STORE_WRITE_QUOTA_PUTS_PER_SEC"); err != nil {
		return err
	}
	if err := setUint64FromEnv(&cfg.WriteQuotaPutsBurst, lookupEnv, "DA_STORE_WRITE_QUOTA_PUTS_BURST"); err != nil {
		return err
	}
	if err := setFloat64FromEnv(&cfg.WriteQuotaBytesPerSec, lookupEnv, "DA_STORE_WRITE_QUOTA_BYTES_PER_SEC"); err != nil {
		return err
	}
	if err := setUint64FromEnv(&cfg.WriteQuotaBytesBurst, lookupEnv, "DA_STORE_WRITE_QUOTA_BYTES_BURST"); err != nil {
		return err
	}
	if err := setUint64FromEnv(&cfg.CacheMaxBytes, lookupEnv, "DA_STORE_CACHE_MAX_BYTES"); err != nil {
		return err
	}
	if err := setUint64FromEnv(&cfg.CacheMaxObjectBytes, lookupEnv, "DA_STORE_CACHE_MAX_OBJECT_BYTES"); err != nil {
		return err
	}

	if err := setBoolFromEnv(&cfg.Dev, lookupEnv, "DA_STORE_DEV"); err != nil {
		return err
	}
	if err := setUint64FromEnv(&cfg.Limits.MaxInlineBytes, lookupEnv, "DA_STORE_MAX_INLINE_BYTES"); err != nil {
		return err
	}
	if err := setUint64FromEnv(&cfg.Limits.MaxChunkBytes, lookupEnv, "DA_STORE_MAX_CHUNK_BYTES"); err != nil {
		return err
	}
	if err := setUint32FromEnv(&cfg.Limits.MaxBatchRefs, lookupEnv, "DA_STORE_MAX_BATCH_REFS"); err != nil {
		return err
	}
	if err := setUint64FromEnv(&cfg.Limits.MaxPayloadBytes, lookupEnv, "DA_STORE_MAX_PAYLOAD_BYTES"); err != nil {
		return err
	}
	if err := setUint64FromEnv(&cfg.Limits.IngestLeaseMS, lookupEnv, "DA_STORE_INGEST_LEASE_MS"); err != nil {
		return err
	}
	if err := setUint32FromEnv(&cfg.Limits.MaxConcurrentPutsGlobal, lookupEnv, "DA_STORE_MAX_CONCURRENT_PUTS_GLOBAL"); err != nil {
		return err
	}
	if err := setUint32FromEnv(&cfg.Limits.MaxConcurrentPutsPeer, lookupEnv, "DA_STORE_MAX_CONCURRENT_PUTS_PEER"); err != nil {
		return err
	}
	if err := setUint32FromEnv(&cfg.Limits.MaxConcurrentFetchGlobal, lookupEnv, "DA_STORE_MAX_CONCURRENT_FETCHES_GLOBAL"); err != nil {
		return err
	}
	if err := setUint32FromEnv(&cfg.Limits.MaxConcurrentFetchPeer, lookupEnv, "DA_STORE_MAX_CONCURRENT_FETCHES_PEER"); err != nil {
		return err
	}
	if err := setDurationFromEnv(&cfg.Limits.FetchSpecBudget, lookupEnv, "DA_STORE_FETCH_SPEC_BUDGET"); err != nil {
		return err
	}
	if err := setDurationFromEnv(&cfg.Limits.PutNoProgressTimeout, lookupEnv, "DA_STORE_PUT_NO_PROGRESS_TIMEOUT"); err != nil {
		return err
	}
	return setDurationFromEnv(&cfg.Limits.PutMaxDuration, lookupEnv, "DA_STORE_PUT_MAX_DURATION")
}

func firstEnvironment(lookupEnv func(string) (string, bool), names ...string) (string, string, bool) {
	for _, name := range names {
		if value, ok := lookupEnv(name); ok && value != "" {
			return name, value, true
		}
	}
	return "", "", false
}

func setStringFromEnv(target *string, lookupEnv func(string) (string, bool), names ...string) {
	if _, value, ok := firstEnvironment(lookupEnv, names...); ok {
		*target = value
	}
}

func setBoolFromEnv(target *bool, lookupEnv func(string) (string, bool), names ...string) error {
	name, raw, ok := firstEnvironment(lookupEnv, names...)
	if !ok {
		return nil
	}
	value, err := strconv.ParseBool(raw)
	if err != nil {
		return fmt.Errorf("%s: %w", name, err)
	}
	*target = value
	return nil
}

func setUint64FromEnv(target *uint64, lookupEnv func(string) (string, bool), names ...string) error {
	name, raw, ok := firstEnvironment(lookupEnv, names...)
	if !ok {
		return nil
	}
	value, err := strconv.ParseUint(raw, 0, 64)
	if err != nil {
		return fmt.Errorf("%s: %w", name, err)
	}
	*target = value
	return nil
}

func setIntFromEnv(target *int, lookupEnv func(string) (string, bool), names ...string) error {
	name, raw, ok := firstEnvironment(lookupEnv, names...)
	if !ok {
		return nil
	}
	value, err := strconv.ParseInt(raw, 0, 0)
	if err != nil {
		return fmt.Errorf("%s: %w", name, err)
	}
	*target = int(value)
	return nil
}

func setFloat64FromEnv(target *float64, lookupEnv func(string) (string, bool), names ...string) error {
	name, raw, ok := firstEnvironment(lookupEnv, names...)
	if !ok {
		return nil
	}
	value, err := strconv.ParseFloat(raw, 64)
	if err != nil {
		return fmt.Errorf("%s: %w", name, err)
	}
	*target = value
	return nil
}

func setUint32FromEnv(target *uint32, lookupEnv func(string) (string, bool), names ...string) error {
	name, raw, ok := firstEnvironment(lookupEnv, names...)
	if !ok {
		return nil
	}
	value, err := strconv.ParseUint(raw, 0, 32)
	if err != nil {
		return fmt.Errorf("%s: %w", name, err)
	}
	*target = uint32(value)
	return nil
}

func setDurationFromEnv(target *time.Duration, lookupEnv func(string) (string, bool), names ...string) error {
	name, raw, ok := firstEnvironment(lookupEnv, names...)
	if !ok {
		return nil
	}
	value, err := time.ParseDuration(raw)
	if err != nil {
		return fmt.Errorf("%s: %w", name, err)
	}
	*target = value
	return nil
}

func (cfg config) validate() error {
	if err := cfg.validateReleaseAuth(); err != nil {
		return err
	}
	if strings.TrimSpace(cfg.DataListenAddr) == "" {
		return errors.New("data listen address must be non-empty")
	}
	if !cfg.Dev && strings.TrimSpace(cfg.ControlListenAddr) == "" {
		return errors.New("control listen address must be non-empty")
	}
	if !cfg.Dev {
		if strings.TrimSpace(cfg.PayloadBucket) == "" {
			return errors.New("payload bucket must be configured outside dev mode")
		}
		if strings.TrimSpace(cfg.ControlBucket) == "" {
			return errors.New("control bucket must be configured outside dev mode")
		}
		if cfg.PayloadBucket == cfg.ControlBucket {
			return errors.New("payload and control buckets must be different buckets")
		}
		switch cfg.StorageBackend {
		case backendGCS:
		case backendS3:
			if err := cfg.s3Config().Validate(); err != nil {
				return err
			}
		default:
			return fmt.Errorf("storage backend must be %s or %s (got %q)", backendGCS, backendS3, cfg.StorageBackend)
		}
	}
	limits := cfg.Limits
	if limits.MaxInlineBytes == 0 || limits.MaxChunkBytes == 0 || limits.MaxBatchRefs == 0 ||
		limits.MaxPayloadBytes == 0 || limits.IngestLeaseMS == 0 {
		return errors.New("all advertised store limits must be non-zero")
	}
	if limits.MaxInlineBytes > limits.MaxPayloadBytes {
		return errors.New("max inline bytes exceeds max payload bytes")
	}
	if err := storegrpc.ValidateTransportLimits(limits); err != nil {
		return err
	}
	if limits.MaxConcurrentPutsGlobal == 0 || limits.MaxConcurrentPutsPeer == 0 ||
		limits.MaxConcurrentFetchGlobal == 0 || limits.MaxConcurrentFetchPeer == 0 {
		return errors.New("all concurrency limits must be non-zero")
	}
	if limits.FetchSpecBudget <= 0 || limits.PutNoProgressTimeout <= 0 || limits.PutMaxDuration <= 0 {
		return errors.New("fetch and put timeouts must be positive")
	}
	if err := cfg.validateCache(); err != nil {
		return err
	}
	if err := cfg.validateArbiterTLS(); err != nil {
		return err
	}
	if err := cfg.validateListenTLS(); err != nil {
		return err
	}
	if err := cfg.validateArchive(); err != nil {
		return err
	}
	return cfg.validateWritePolicy()
}

func (cfg config) validateWritePolicy() error {
	authMode, err := storegrpc.ParseMode(cfg.WriteAuth)
	if err != nil {
		return fmt.Errorf("write auth: %w", err)
	}
	quotaMode, err := storegrpc.ParseMode(cfg.WriteQuota)
	if err != nil {
		return fmt.Errorf("write quota: %w", err)
	}
	if err := cfg.validateStoredBytesQuota(authMode); err != nil {
		return err
	}
	if err := cfg.validateGC(); err != nil {
		return err
	}
	file := strings.TrimSpace(cfg.WriteAllowlistFile) != ""
	arbiter := strings.TrimSpace(cfg.WriteAllowlistArbiter) != ""
	if err := cfg.validateWriteQuarantine(authMode, arbiter); err != nil {
		return err
	}
	if authMode == storegrpc.ModeOff {
		if file || arbiter || strings.TrimSpace(cfg.WriteNetworkID) != "" {
			return errors.New("--write-allowlist-file, --write-allowlist-arbiter and --write-network-id need --write-auth dry_run or enforce")
		}
	} else {
		switch {
		case file && arbiter:
			return errors.New("--write-allowlist-file and --write-allowlist-arbiter are mutually exclusive")
		case !file && !arbiter:
			return errors.New("--write-auth dry_run or enforce needs --write-allowlist-file or --write-allowlist-arbiter")
		case arbiter && strings.TrimSpace(cfg.WriteNetworkID) == "":
			return errors.New("--write-allowlist-arbiter needs --write-network-id: the registry does not carry the network id")
		}
		if arbiter {
			if _, err := splitAddrs(cfg.WriteAllowlistArbiter); err != nil {
				return fmt.Errorf("--write-allowlist-arbiter: %w", err)
			}
			if cfg.WriteAllowlistArbiterMaxRecv <= 0 {
				return errors.New("--write-allowlist-arbiter-max-recv-bytes must be positive")
			}
		}
		if cfg.WriteAllowlistReload <= 0 || cfg.WriteAuthMaxSkew <= 0 {
			return errors.New("write allowlist reload interval and max skew must be positive")
		}
	}
	if quotaMode == storegrpc.ModeOff {
		return nil
	}
	if authMode == storegrpc.ModeOff {
		return errors.New("--write-quota keys on the authenticated writer; it needs --write-auth dry_run or enforce")
	}
	if quotaMode == storegrpc.ModeEnforce && authMode != storegrpc.ModeEnforce {
		return errors.New("--write-quota=enforce needs --write-auth=enforce")
	}
	if err := cfg.quotaConfig().Validate(); err != nil {
		return err
	}
	if cfg.WriteQuotaBytesBurst < cfg.Limits.MaxPayloadBytes {
		return errors.New("--write-quota-bytes-burst must be at least --max-payload-bytes, or the largest payload never fits")
	}
	return nil
}

// releaseAuthMode maps --enforcement: off, dry_run, or on (alias enforce).
func (cfg config) releaseAuthMode() (storegrpc.Mode, error) {
	switch raw := strings.ToLower(strings.TrimSpace(cfg.Enforcement)); raw {
	case "", "off":
		return storegrpc.ModeOff, nil
	case "dry_run":
		return storegrpc.ModeDryRun, nil
	case "on", "enforce":
		return storegrpc.ModeEnforce, nil
	default:
		return "", fmt.Errorf("--enforcement must be off, dry_run or on (got %q)", cfg.Enforcement)
	}
}

// Release authority sources (--release-authority-source).
const (
	releaseAuthoritySourceStatic = "static"
	releaseAuthoritySourceFollow = "follow"
)

func (cfg config) validateReleaseAuth() error {
	mode, err := cfg.releaseAuthMode()
	if err != nil {
		return err
	}
	source := strings.TrimSpace(cfg.ReleaseAuthoritySource)
	if source != releaseAuthoritySourceStatic && source != releaseAuthoritySourceFollow {
		return fmt.Errorf("--release-authority-source must be static or follow (got %q)", cfg.ReleaseAuthoritySource)
	}
	addresses := strings.TrimSpace(cfg.ReleaseAuthorityAddresses) != ""
	followFlags := strings.TrimSpace(cfg.ReleaseAuthorityArbiter) != "" || strings.TrimSpace(cfg.ReleaseAuthorityNetworkID) != ""
	if mode == storegrpc.ModeOff {
		switch {
		case addresses:
			return errors.New("--release-authority-addresses needs --enforcement=dry_run or on")
		case source == releaseAuthoritySourceFollow || followFlags:
			return errors.New("--release-authority-source=follow, --release-authority-arbiter and --release-authority-network-id need --enforcement=dry_run or on")
		}
		return nil
	}
	if source == releaseAuthoritySourceFollow {
		switch {
		case addresses:
			return errors.New("--release-authority-addresses and --release-authority-source=follow are mutually exclusive")
		case strings.TrimSpace(cfg.ReleaseAuthorityNetworkID) == "":
			return errors.New("--release-authority-source=follow needs --release-authority-network-id")
		case cfg.ReleaseAuthorityPollInterval <= 0:
			return errors.New("--release-authority-poll-interval must be positive")
		}
		if _, err := splitAddrs(cfg.ReleaseAuthorityArbiter); err != nil {
			return fmt.Errorf("--release-authority-source=follow needs --release-authority-arbiter: %w", err)
		}
	} else {
		if followFlags {
			return errors.New("--release-authority-arbiter and --release-authority-network-id need --release-authority-source=follow")
		}
		if !addresses {
			return fmt.Errorf("--enforcement=%s needs --release-authority-addresses (or --release-authority-source=follow)", cfg.Enforcement)
		}
		if _, err := releaseauth.ParseAddresses(cfg.ReleaseAuthorityAddresses); err != nil {
			return fmt.Errorf("--release-authority-addresses: %w", err)
		}
	}
	if cfg.ReleaseAuthMaxSkew <= 0 {
		return errors.New("--release-auth-max-skew must be positive")
	}
	return nil
}

// releaseAuthConfig builds the validated ReleasePins verification and, with
// --release-authority-source=follow, the follower that installs its list
// (run is nil otherwise).
func (cfg config) releaseAuthConfig(logger *log.Logger, registry *prometheus.Registry) (storegrpc.ReleaseAuthConfig, func(context.Context), error) {
	mode, err := cfg.releaseAuthMode()
	if err != nil || mode == storegrpc.ModeOff {
		return storegrpc.ReleaseAuthConfig{Mode: storegrpc.ModeOff}, nil, err
	}
	if strings.TrimSpace(cfg.ReleaseAuthoritySource) == releaseAuthoritySourceFollow {
		verifier, run, err := followReleaseAuthority(cfg, registry, logger)
		if err != nil {
			return storegrpc.ReleaseAuthConfig{}, nil, err
		}
		if mode == storegrpc.ModeEnforce {
			logger.Printf("release auth on: ReleasePins authority_jws must verify against the arbiter's committed operational set and carry a release_seq above the key's watermark; refused (unavailable) until the set is loaded")
		} else {
			logger.Printf("release auth dry_run: ReleasePins authority_jws is verified against the arbiter's committed operational set, counted and watermarked, never refused")
		}
		return storegrpc.ReleaseAuthConfig{Mode: mode, Verifier: verifier}, run, nil
	}
	addresses, err := releaseauth.ParseAddresses(cfg.ReleaseAuthorityAddresses)
	if err != nil {
		return storegrpc.ReleaseAuthConfig{}, nil, err
	}
	verifier, err := releaseauth.NewVerifier(addresses, cfg.ReleaseAuthMaxSkew)
	if err != nil {
		return storegrpc.ReleaseAuthConfig{}, nil, err
	}
	if mode == storegrpc.ModeEnforce {
		logger.Printf("release auth on: ReleasePins authority_jws must verify against %d authority address(es) and carry a release_seq above the key's watermark", len(addresses))
	} else {
		logger.Printf("release auth dry_run: ReleasePins authority_jws is verified against %d authority address(es), counted and watermarked, never refused", len(addresses))
	}
	return storegrpc.ReleaseAuthConfig{Mode: mode, Verifier: verifier}, nil, nil
}

func (cfg config) validateWriteQuarantine(authMode storegrpc.Mode, arbiter bool) error {
	mode, err := storegrpc.ParseMode(cfg.WriteQuarantine)
	if err != nil {
		return fmt.Errorf("write quarantine: %w", err)
	}
	if mode == storegrpc.ModeOff {
		return nil
	}
	if authMode == storegrpc.ModeOff {
		return errors.New("--write-quarantine keys on the authenticated writer; it needs --write-auth dry_run or enforce")
	}
	if !arbiter {
		return errors.New("--write-quarantine needs --write-allowlist-arbiter: only the arbiter's TableRegistry carries quarantined_indexers")
	}
	if mode == storegrpc.ModeEnforce && authMode != storegrpc.ModeEnforce {
		return errors.New("--write-quarantine=enforce needs --write-auth=enforce")
	}
	return nil
}

func (cfg config) validateGC() error {
	switch cfg.ObjectRecords {
	case objectRecordsOff, objectRecordsOn:
	default:
		return fmt.Errorf("--object-records must be off or on (got %q)", cfg.ObjectRecords)
	}
	mode, err := gc.ParseMode(cfg.GC)
	if err != nil {
		return fmt.Errorf("--gc: %w", err)
	}
	if cfg.GCGrace < 0 {
		return errors.New("--gc-grace must not be negative")
	}
	if mode == gc.ModeOff {
		return nil
	}
	if cfg.ObjectRecords != objectRecordsOn {
		return errors.New("--gc needs --object-records=on")
	}
	if cfg.WriteStoredBytesQuota == string(storegrpc.ModeOff) {
		return errors.New("--gc recomputes the stored-bytes ledger; it needs --write-stored-bytes-quota dry_run or enforce")
	}
	if cfg.GCInterval <= 0 {
		return errors.New("--gc-interval must be positive")
	}
	if cfg.GCSweeperLease <= 0 {
		return errors.New("--gc-sweeper-lease must be positive")
	}
	return nil
}

func (cfg config) validateStoredBytesQuota(authMode storegrpc.Mode) error {
	mode, err := storegrpc.ParseMode(cfg.WriteStoredBytesQuota)
	if err != nil {
		return fmt.Errorf("stored-bytes quota: %w", err)
	}
	if mode == storegrpc.ModeOff {
		return nil
	}
	if authMode == storegrpc.ModeOff {
		return errors.New("--write-stored-bytes-quota keys on the authenticated writer; it needs --write-auth dry_run or enforce")
	}
	if mode == storegrpc.ModeEnforce && authMode != storegrpc.ModeEnforce {
		return errors.New("--write-stored-bytes-quota=enforce needs --write-auth=enforce")
	}
	if cfg.WriteStoredBytesLimit < cfg.Limits.MaxPayloadBytes {
		return errors.New("--write-stored-bytes-limit must be at least --max-payload-bytes, or the largest payload never fits")
	}
	// Every replica rewrites each active writer's ledger object once per
	// flush; R2 allows about one write per second per object.
	if cfg.WriteStoredBytesFlush < time.Second {
		return errors.New("--write-stored-bytes-flush must be at least 1s")
	}
	return nil
}

func (cfg config) quotaConfig() quota.Config {
	return quota.Config{
		PutsPerSecond:  cfg.WriteQuotaPutsPerSec,
		PutsBurst:      cfg.WriteQuotaPutsBurst,
		BytesPerSecond: cfg.WriteQuotaBytesPerSec,
		BytesBurst:     cfg.WriteQuotaBytesBurst,
	}
}

func (cfg config) validateCache() error {
	if cfg.CacheMaxBytes > 0 {
		if cfg.CacheMaxBytes > math.MaxInt64 {
			return errors.New("cache max bytes overflows int64")
		}
		if cfg.CacheMaxObjectBytes == 0 || cfg.CacheMaxObjectBytes > cfg.CacheMaxBytes {
			return errors.New("cache max object bytes must be non-zero and at most cache max bytes")
		}
	}
	if !cfg.peersEnabled() {
		if cfg.PeerSelfAddr != "" || cfg.PeerAddrs != "" || cfg.PeerDNS != "" {
			return errors.New("peer settings need --peer-listen-addr")
		}
		return nil
	}
	if cfg.CacheMaxBytes == 0 {
		return errors.New("peer owners need the read cache (--cache-max-bytes)")
	}
	if strings.TrimSpace(cfg.PeerSelfAddr) == "" {
		return errors.New("peer owners need --peer-self-addr")
	}
	if (cfg.PeerAddrs == "") == (cfg.PeerDNS == "") {
		return errors.New("peer owners need exactly one of --peer-addrs and --peer-dns")
	}
	return nil
}

func (cfg config) peersEnabled() bool { return strings.TrimSpace(cfg.PeerListenAddr) != "" }

func (cfg config) peerAddrs() []string {
	var addrs []string
	for _, addr := range strings.Split(cfg.PeerAddrs, ",") {
		if addr = strings.TrimSpace(addr); addr != "" {
			addrs = append(addrs, addr)
		}
	}
	return addrs
}

func run(ctx context.Context, cfg config, logger *log.Logger) error {
	running, err := start(ctx, cfg, logger)
	if err != nil {
		return err
	}
	if cfg.Dev {
		logger.Printf("dev listener ready at %s (PayloadStore + PayloadLifecycle, memory backends)", running.DataAddr())
	} else {
		logger.Printf("data plane ready at %s; control plane ready at %s (%s backend)", running.DataAddr(), running.ControlAddr(), cfg.StorageBackend)
	}
	if cfg.CacheMaxBytes > 0 {
		logger.Printf("read cache on: %d bytes, objects up to %d bytes", cfg.CacheMaxBytes, cfg.CacheMaxObjectBytes)
	}
	for _, name := range []string{"peer", "metrics"} {
		if addr := running.HTTPAddr(name); addr != "" {
			logger.Printf("%s plane ready at %s", name, addr)
		}
	}

	var serveErr error
	select {
	case <-ctx.Done():
		logger.Printf("shutdown requested; draining RPCs for up to %s", gracefulShutdownTimeout)
	case serveErr = <-running.serveErrors:
		if serveErr == nil {
			serveErr = errors.New("gRPC server stopped unexpectedly")
		}
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), gracefulShutdownTimeout)
	defer cancel()
	shutdownErr := running.Shutdown(shutdownCtx)
	if serveErr != nil {
		return errors.Join(serveErr, shutdownErr)
	}
	return shutdownErr
}

type backends struct {
	payload blob.Backend
	pins    core.PinStore
	usage   core.UsageStore
	close   func() error
}

// s3Config is the s3 client configuration. Plaintext http is accepted only
// for a loopback endpoint (a local MinIO or LocalStack), never for R2.
func (cfg config) s3Config() s3client.Config {
	return s3client.Config{
		Endpoint:        cfg.S3Endpoint,
		Region:          cfg.S3Region,
		AccessKeyID:     cfg.S3AccessKeyID,
		SecretAccessKey: cfg.S3SecretAccessKey,
		AllowHTTP:       cfg.S3AllowHTTP || isLoopbackURL(cfg.S3Endpoint),
	}
}

func isLoopbackURL(raw string) bool {
	parsed, err := url.Parse(raw)
	if err != nil {
		return false
	}
	host := parsed.Hostname()
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func openBackends(ctx context.Context, cfg config) (backends, error) {
	if cfg.Dev {
		control := ctlmem.New()
		return backends{payload: blobmem.New(), pins: control, usage: control, close: func() error { return nil }}, nil
	}
	if cfg.StorageBackend == backendS3 {
		return openS3Backends(cfg)
	}
	return openGCSBackends(ctx, cfg)
}

func openS3Backends(cfg config) (backends, error) {
	client, err := s3client.New(cfg.s3Config())
	if err != nil {
		return backends{}, fmt.Errorf("create S3 client: %w", err)
	}
	payload, err := blobs3.New(client, cfg.PayloadBucket)
	if err != nil {
		return backends{}, err
	}
	pins, err := ctls3.New(client, cfg.ControlBucket)
	if err != nil {
		return backends{}, err
	}
	return backends{payload: payload, pins: pins, usage: pins, close: func() error { return nil }}, nil
}

func openGCSBackends(ctx context.Context, cfg config) (backends, error) {
	if cfg.GCSProject != "" {
		// option.WithQuotaProject is rejected by storage.NewClient: the SDK
		// wires its own HTTP client internally, and the API layer declares
		// WithHTTPClient incompatible with QuotaProject. The supported
		// process-level mechanism is the GOOGLE_CLOUD_QUOTA_PROJECT variable,
		// read at credential detection; an explicit --gcs-project wins over
		// any inherited value.
		if err := os.Setenv("GOOGLE_CLOUD_QUOTA_PROJECT", cfg.GCSProject); err != nil {
			return backends{}, fmt.Errorf("set quota project: %w", err)
		}
	}
	clientOptions := make([]option.ClientOption, 0, 1)
	if cfg.GCSCredentials != "" {
		clientOptions = append(clientOptions, option.WithCredentialsFile(cfg.GCSCredentials))
	}
	client, err := storage.NewClient(ctx, clientOptions...)
	if err != nil {
		return backends{}, fmt.Errorf("create GCS client: %w", err)
	}
	payload, err := blobgcs.New(client, cfg.PayloadBucket)
	if err != nil {
		_ = client.Close()
		return backends{}, err
	}
	pins, err := ctlgcs.New(client, cfg.ControlBucket)
	if err != nil {
		_ = client.Close()
		return backends{}, err
	}
	return backends{payload: payload, pins: pins, usage: pins, close: client.Close}, nil
}

// ledgerShutdownFlushTimeout bounds the last stored-bytes ledger flush.
const ledgerShutdownFlushTimeout = 10 * time.Second

type servingPlane struct {
	name     string
	listener net.Listener
	server   *grpc.Server
}

type runningServer struct {
	planes       []servingPlane
	httpPlanes   []httpPlane
	stopPeers    context.CancelFunc
	serveErrors  chan error
	closeBackend func() error
	// flushLedger writes the stored-bytes ledger's last delta after the
	// planes drain; nil when the stored-bytes quota is off.
	flushLedger  func(context.Context) error
	shutdownOnce sync.Once
	shutdownErr  error
}

func start(ctx context.Context, cfg config, logger *log.Logger) (*runningServer, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	opened, err := openBackends(ctx, cfg)
	if err != nil {
		return nil, err
	}
	// The store's certificate is loaded before the read path: the peer
	// client dials with it. Its metrics join the read path's registry.
	var security *listenSecurity
	if !cfg.Dev {
		if security, err = newListenSecurity(cfg, logger); err != nil {
			_ = opened.close()
			return nil, err
		}
	}
	path, err := buildReadPath(ctx, cfg, opened.payload, logger, security)
	if err != nil {
		_ = opened.close()
		return nil, err
	}
	if err := security.register(path.registry); err != nil {
		path.stopClient()
		_ = opened.close()
		return nil, err
	}
	gcWiring, err := buildGC(cfg, opened.pins, path.registry, logger)
	if err != nil {
		path.stopClient()
		_ = opened.close()
		return nil, err
	}
	policy, err := buildWritePolicy(cfg, opened.usage, path.registry, logger)
	if err != nil {
		path.stopClient()
		_ = opened.close()
		return nil, err
	}
	releaseAuth, runReleaseAuthority, err := cfg.releaseAuthConfig(logger, path.registry)
	if err != nil {
		path.stopClient()
		_ = opened.close()
		return nil, err
	}
	logArchivePutAuth(logger, policy.auth.Mode, releaseAuth.Mode)
	archiveTier, err := buildArchive(cfg, opened.payload, path.payload, opened.pins, path.registry, logger)
	if err != nil {
		path.stopClient()
		_ = opened.close()
		return nil, err
	}
	service, err := storegrpc.New(path.payload, storegrpc.Config{
		Limits:           cfg.Limits,
		PinStore:         opened.pins,
		ObjectRecords:    gcWiring.recorder,
		ReleaseAuth:      releaseAuth,
		AuditLogger:      logger,
		WriteAuth:        policy.auth,
		WriteQuota:       policy.quota,
		StoredBytesQuota: policy.stored,
		WriteQuarantine:  policy.quarantine,
		Registerer:       path.registry,
		ReadBackend:      archiveTier.readBackend,
		ArchiveQueue:     archiveTier.queue,
		ArchiveSync:      archiveTier.sync,
	})
	if err != nil {
		path.stopClient()
		_ = opened.close()
		return nil, err
	}

	running := &runningServer{closeBackend: opened.close, flushLedger: policy.flush}
	if cfg.Dev {
		listener, err := net.Listen("tcp", cfg.DataListenAddr)
		if err != nil {
			_ = opened.close()
			return nil, fmt.Errorf("listen on dev address %q: %w", cfg.DataListenAddr, err)
		}
		grpcServer := newDevGRPCServer(cfg.Limits)
		service.Register(grpcServer)
		running.planes = []servingPlane{{name: "dev", listener: listener, server: grpcServer}}
	} else {
		dataListener, err := listenPlane(security, "data", cfg.DataListenAddr)
		if err != nil {
			path.stopClient()
			_ = opened.close()
			return nil, err
		}
		controlListener, err := listenPlane(security, "control", cfg.ControlListenAddr)
		if err != nil {
			_ = dataListener.Close()
			path.stopClient()
			_ = opened.close()
			return nil, err
		}
		dataServer := newDataPlaneGRPCServer(cfg.Limits, security)
		controlServer := newControlPlaneGRPCServer(cfg.Limits, security)
		pb.RegisterPayloadStoreServer(dataServer, service)
		pb.RegisterPayloadLifecycleServer(controlServer, service)
		running.planes = []servingPlane{
			{name: "data", listener: dataListener, server: dataServer},
			{name: "control", listener: controlListener, server: controlServer},
		}
	}

	if err := path.listen(); err != nil {
		for _, plane := range running.planes {
			_ = plane.listener.Close()
		}
		path.stopClient()
		_ = opened.close()
		return nil, err
	}
	running.httpPlanes = path.planes
	peersCtx, stopMembership := context.WithCancel(context.WithoutCancel(ctx))
	running.stopPeers = func() {
		stopMembership()
		path.stopClient()
	}
	if path.membership != nil {
		go path.membership.Run(peersCtx, func(err error) { logger.Printf("peer membership: %v", err) })
	}
	if policy.watch != nil {
		go policy.watch(peersCtx)
	}
	if runReleaseAuthority != nil {
		go runReleaseAuthority(peersCtx)
	}
	if policy.runLedger != nil {
		go policy.runLedger(peersCtx)
	}
	if gcWiring.run != nil {
		go gcWiring.run(peersCtx)
	}
	if archiveTier.run != nil {
		go archiveTier.run(peersCtx)
	}

	running.serveErrors = make(chan error, len(running.planes)+len(running.httpPlanes))
	for _, plane := range running.httpPlanes {
		go serveHTTP(plane, running.serveErrors)
	}
	for index := range running.planes {
		plane := &running.planes[index]
		go func() {
			if err := plane.server.Serve(plane.listener); err != nil {
				running.serveErrors <- fmt.Errorf("%s-plane gRPC serve: %w", plane.name, err)
				return
			}
			running.serveErrors <- nil
		}()
	}
	return running, nil
}

// listenPlane binds a plane's address and wraps it for the plane's
// transport mode (--data-tls-mode, --control-tls-mode).
func listenPlane(security *listenSecurity, plane, addr string) (net.Listener, error) {
	inner, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("listen on %s-plane address %q: %w", plane, addr, err)
	}
	wrapped, err := security.wrap(plane, inner)
	if err != nil {
		_ = inner.Close()
		return nil, err
	}
	return wrapped, nil
}

func newDataPlaneGRPCServer(limits core.Limits, security *listenSecurity) *grpc.Server {
	// --data-tls-mode: plaintext when off, else TLS with snode, member,
	// verifier and voter client identities (listentls.go).
	return grpc.NewServer(append(storegrpc.GRPCServerOptions(limits), security.serverOptions("data")...)...)
}

func newControlPlaneGRPCServer(limits core.Limits, security *listenSecurity) *grpc.Server {
	// --control-tls-mode: plaintext when off, else TLS that admits only voter
	// client identities; mtls requires one (listentls.go). Message caps match
	// the data plane: PinPayloads carries max_batch_refs entries and its
	// result echoes them back.
	return grpc.NewServer(append(storegrpc.GRPCServerOptions(limits), security.serverOptions("control")...)...)
}

func newDevGRPCServer(limits core.Limits) *grpc.Server {
	// Dev is deliberately plaintext and loopback-oriented. Do not expose it.
	return grpc.NewServer(storegrpc.GRPCServerOptions(limits)...)
}

func (running *runningServer) DataAddr() string {
	return running.planes[0].listener.Addr().String()
}

func (running *runningServer) ControlAddr() string {
	if len(running.planes) == 1 {
		return running.DataAddr()
	}
	return running.planes[1].listener.Addr().String()
}

// HTTPAddr is the bound address of the named HTTP plane ("peer" or
// "metrics"), or empty when it is not configured.
func (running *runningServer) HTTPAddr(name string) string {
	for _, plane := range running.httpPlanes {
		if plane.name == name {
			return plane.listener.Addr().String()
		}
	}
	return ""
}

func (running *runningServer) Shutdown(ctx context.Context) error {
	running.shutdownOnce.Do(func() {
		running.stopPeers()
		var httpErrs []error
		var httpMu sync.Mutex
		drained := make(chan struct{})
		go func() {
			var wait sync.WaitGroup
			for _, plane := range running.planes {
				wait.Add(1)
				go func(server *grpc.Server) {
					defer wait.Done()
					server.GracefulStop()
				}(plane.server)
			}
			// Peers that reach a stopping replica fall back to their own
			// backend, so the HTTP planes need no ordering.
			for _, plane := range running.httpPlanes {
				wait.Add(1)
				go func(plane httpPlane) {
					defer wait.Done()
					if err := plane.server.Shutdown(ctx); err != nil {
						httpMu.Lock()
						httpErrs = append(httpErrs, fmt.Errorf("%s-plane shutdown: %w", plane.name, err))
						httpMu.Unlock()
					}
				}(plane)
			}
			wait.Wait()
			close(drained)
		}()

		select {
		case <-drained:
		case <-ctx.Done():
			for _, plane := range running.planes {
				plane.server.Stop()
			}
			for _, plane := range running.httpPlanes {
				_ = plane.server.Close()
			}
			<-drained
			running.shutdownErr = fmt.Errorf("graceful shutdown deadline: %w", ctx.Err())
		}
		httpMu.Lock()
		running.shutdownErr = errors.Join(append([]error{running.shutdownErr}, httpErrs...)...)
		httpMu.Unlock()
		for _, plane := range running.planes {
			if err := plane.listener.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
				running.shutdownErr = errors.Join(running.shutdownErr, err)
			}
		}
		if running.flushLedger != nil {
			// Bounded on its own: the drain may have used up ctx.
			flushCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), ledgerShutdownFlushTimeout)
			err := running.flushLedger(flushCtx)
			cancel()
			if err != nil {
				running.shutdownErr = errors.Join(running.shutdownErr, fmt.Errorf("flush stored-bytes ledger: %w", err))
			}
		}
		if err := running.closeBackend(); err != nil {
			running.shutdownErr = errors.Join(running.shutdownErr, fmt.Errorf("close backend: %w", err))
		}
	})
	return running.shutdownErr
}
