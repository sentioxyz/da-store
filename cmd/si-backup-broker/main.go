// Command si-backup-broker hands SI indexers short-lived Cloudflare R2
// credentials for the storage-integrity backup bucket: write on their own
// owner-<id>/ prefix, or read on the whole bucket, in exchange for a request
// signed by their IndexerRegistry signer key (da/sibackupbroker).
//
// Configuration is by flag or SI_BACKUP_BROKER_* environment variable. The
// parent R2 credential comes only from SI_BACKUP_BROKER_R2_ACCESS_KEY_ID and
// SI_BACKUP_BROKER_R2_SECRET_ACCESS_KEY and has no flag.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/sentioxyz/da-store/da/s3client"
	"github.com/sentioxyz/da-store/da/sibackupbroker"
)

const (
	envPrefix          = "SI_BACKUP_BROKER_"
	envParentKeyID     = envPrefix + "R2_ACCESS_KEY_ID"
	envParentSecret    = envPrefix + "R2_SECRET_ACCESS_KEY"
	shutdownTimeout    = 30 * time.Second
	readyRetryInterval = 5 * time.Second
)

type config struct {
	ListenAddr        string
	MetricsListenAddr string
	NetworkID         string
	AccountID         string
	Bucket            string
	RPCURL            string
	RegistryAddress   string
	Allowlist         string
	WriteTTL          time.Duration
	ReadTTL           time.Duration
	QuotaBytes        uint64
	QuotaPollInterval time.Duration
	WritePerDay       int
	ReadPerDay        int
	RegistryTimeout   time.Duration

	// From the environment only.
	ParentAccessKeyID string
	ParentSecret      string

	owners []uint64
}

func defaultConfig() config {
	return config{
		ListenAddr:        ":8080",
		MetricsListenAddr: ":9090",
		ReadTTL:           sibackupbroker.MaxTTL,
		QuotaPollInterval: 10 * time.Minute,
		WritePerDay:       sibackupbroker.DefaultWritePerDay,
		ReadPerDay:        sibackupbroker.DefaultReadPerDay,
		RegistryTimeout:   sibackupbroker.DefaultRegistryTimeout,
	}
}

func main() {
	logger := log.New(os.Stderr, "si-backup-broker: ", log.LstdFlags|log.LUTC)
	cfg, err := parseConfig(os.Args[1:], os.LookupEnv, os.Stderr)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return
		}
		logger.Printf("configuration error: %v", err)
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, cfg, logger); err != nil {
		logger.Printf("fatal: %v", err)
		os.Exit(1)
	}
}

// credentialFlag matches flag names that would carry the parent credential.
var credentialFlag = regexp.MustCompile(`^--?[^=]*(access-key|secret|session-token)`)

func parseConfig(args []string, lookupEnv func(string) (string, bool), output io.Writer) (config, error) {
	for _, arg := range args {
		if arg == "--" {
			break
		}
		if credentialFlag.MatchString(strings.ToLower(arg)) {
			name, _, _ := strings.Cut(arg, "=")
			return config{}, fmt.Errorf("%s: the parent R2 credential is read only from %s and %s", name, envParentKeyID, envParentSecret)
		}
	}
	cfg := defaultConfig()
	if err := applyEnvironment(&cfg, lookupEnv); err != nil {
		return config{}, err
	}
	flags := flag.NewFlagSet("si-backup-broker", flag.ContinueOnError)
	flags.SetOutput(output)
	flags.StringVar(&cfg.ListenAddr, "listen-addr", cfg.ListenAddr, "credential API listen address: POST /v1/credentials, GET /healthz, GET /readyz (env SI_BACKUP_BROKER_LISTEN_ADDR)")
	flags.StringVar(&cfg.MetricsListenAddr, "metrics-listen-addr", cfg.MetricsListenAddr, "Prometheus /metrics listen address (env SI_BACKUP_BROKER_METRICS_LISTEN_ADDR)")
	flags.StringVar(&cfg.NetworkID, "network-id", cfg.NetworkID, "the network_id every request must name; required (env SI_BACKUP_BROKER_NETWORK_ID)")
	flags.StringVar(&cfg.AccountID, "account-id", cfg.AccountID, "Cloudflare account id (32 hex) of the backup bucket; required (env SI_BACKUP_BROKER_ACCOUNT_ID)")
	flags.StringVar(&cfg.Bucket, "bucket", cfg.Bucket, "R2 backup bucket; required (env SI_BACKUP_BROKER_BUCKET)")
	flags.StringVar(&cfg.RPCURL, "rpc-url", cfg.RPCURL, "JSON-RPC URL of the network's L2, where IndexerRegistry is read at the latest block; required (env SI_BACKUP_BROKER_RPC_URL)")
	flags.StringVar(&cfg.RegistryAddress, "registry-address", cfg.RegistryAddress, "IndexerRegistry contract address; required (env SI_BACKUP_BROKER_REGISTRY_ADDRESS)")
	flags.StringVar(&cfg.Allowlist, "allowlist", cfg.Allowlist, "comma-separated SI owner indexer ids, checked in addition to the registry; required (env SI_BACKUP_BROKER_ALLOWLIST)")
	flags.DurationVar(&cfg.WriteTTL, "write-ttl", cfg.WriteTTL, "write credential lifetime: the backup Job's activeDeadlineSeconds + 30m, at most 12h; required (env SI_BACKUP_BROKER_WRITE_TTL)")
	flags.DurationVar(&cfg.ReadTTL, "read-ttl", cfg.ReadTTL, "read credential lifetime, at most 12h (env SI_BACKUP_BROKER_READ_TTL)")
	flags.Uint64Var(&cfg.QuotaBytes, "quota-bytes", cfg.QuotaBytes, "stored bytes per owner-<id>/ above which write credentials are refused; required (env SI_BACKUP_BROKER_QUOTA_BYTES)")
	flags.DurationVar(&cfg.QuotaPollInterval, "quota-poll-interval", cfg.QuotaPollInterval, "wait between owner prefix listings (env SI_BACKUP_BROKER_QUOTA_POLL_INTERVAL)")
	flags.IntVar(&cfg.WritePerDay, "write-per-day", cfg.WritePerDay, "write credentials per indexer per 24h (env SI_BACKUP_BROKER_WRITE_PER_DAY)")
	flags.IntVar(&cfg.ReadPerDay, "read-per-day", cfg.ReadPerDay, "read credentials per indexer per 24h (env SI_BACKUP_BROKER_READ_PER_DAY)")
	flags.DurationVar(&cfg.RegistryTimeout, "registry-timeout", cfg.RegistryTimeout, "bound on the registry reads of one request (env SI_BACKUP_BROKER_REGISTRY_TIMEOUT)")
	if err := flags.Parse(args); err != nil {
		return config{}, err
	}
	if flags.NArg() != 0 {
		return config{}, fmt.Errorf("unexpected positional arguments: %s", strings.Join(flags.Args(), " "))
	}
	if err := cfg.validate(); err != nil {
		return config{}, err
	}
	return cfg, nil
}

func applyEnvironment(cfg *config, lookupEnv func(string) (string, bool)) error {
	stringVars := map[string]*string{
		"LISTEN_ADDR": &cfg.ListenAddr, "METRICS_LISTEN_ADDR": &cfg.MetricsListenAddr,
		"NETWORK_ID": &cfg.NetworkID, "ACCOUNT_ID": &cfg.AccountID, "BUCKET": &cfg.Bucket,
		"RPC_URL": &cfg.RPCURL, "REGISTRY_ADDRESS": &cfg.RegistryAddress, "ALLOWLIST": &cfg.Allowlist,
		"R2_ACCESS_KEY_ID": &cfg.ParentAccessKeyID, "R2_SECRET_ACCESS_KEY": &cfg.ParentSecret,
	}
	for name, target := range stringVars {
		if value, ok := lookupEnv(envPrefix + name); ok {
			*target = value
		}
	}
	durations := map[string]*time.Duration{
		"WRITE_TTL": &cfg.WriteTTL, "READ_TTL": &cfg.ReadTTL,
		"QUOTA_POLL_INTERVAL": &cfg.QuotaPollInterval, "REGISTRY_TIMEOUT": &cfg.RegistryTimeout,
	}
	for name, target := range durations {
		if raw, ok := lookupEnv(envPrefix + name); ok {
			value, err := time.ParseDuration(raw)
			if err != nil {
				return fmt.Errorf("%s%s: %w", envPrefix, name, err)
			}
			*target = value
		}
	}
	if raw, ok := lookupEnv(envPrefix + "QUOTA_BYTES"); ok {
		value, err := strconv.ParseUint(raw, 0, 64)
		if err != nil {
			return fmt.Errorf("%sQUOTA_BYTES: %w", envPrefix, err)
		}
		cfg.QuotaBytes = value
	}
	for name, target := range map[string]*int{"WRITE_PER_DAY": &cfg.WritePerDay, "READ_PER_DAY": &cfg.ReadPerDay} {
		if raw, ok := lookupEnv(envPrefix + name); ok {
			value, err := strconv.Atoi(raw)
			if err != nil {
				return fmt.Errorf("%s%s: %w", envPrefix, name, err)
			}
			*target = value
		}
	}
	return nil
}

var (
	accountIDPattern = regexp.MustCompile(`^[0-9a-f]{32}$`)
	bucketPattern    = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{1,61}[a-z0-9]$`)
)

func (cfg *config) validate() error {
	switch {
	case cfg.NetworkID == "":
		return errors.New("--network-id is required")
	case !accountIDPattern.MatchString(cfg.AccountID):
		return fmt.Errorf("--account-id %q must be 32 lowercase hex digits", cfg.AccountID)
	case !bucketPattern.MatchString(cfg.Bucket):
		return fmt.Errorf("--bucket %q is not an R2 bucket name", cfg.Bucket)
	case cfg.RPCURL == "":
		return errors.New("--rpc-url is required")
	case !sibackupbroker.AddressPattern.MatchString(strings.ToLower(cfg.RegistryAddress)):
		return fmt.Errorf("--registry-address %q must be 0x + 40 hex", cfg.RegistryAddress)
	case cfg.QuotaBytes == 0:
		return errors.New("--quota-bytes is required")
	case cfg.QuotaPollInterval < time.Second:
		return errors.New("--quota-poll-interval must be at least 1s")
	case cfg.WritePerDay < 1 || cfg.ReadPerDay < 1:
		return errors.New("--write-per-day and --read-per-day must be at least 1")
	case cfg.RegistryTimeout <= 0:
		return errors.New("--registry-timeout must be positive")
	case cfg.ParentAccessKeyID == "" || cfg.ParentSecret == "":
		return fmt.Errorf("%s and %s must be set", envParentKeyID, envParentSecret)
	}
	if err := sibackupbroker.ValidateTTL(cfg.WriteTTL); err != nil {
		return fmt.Errorf("--write-ttl: %w", err)
	}
	if err := sibackupbroker.ValidateTTL(cfg.ReadTTL); err != nil {
		return fmt.Errorf("--read-ttl: %w", err)
	}
	owners, err := parseAllowlist(cfg.Allowlist)
	if err != nil {
		return err
	}
	cfg.owners = owners
	return nil
}

func parseAllowlist(raw string) ([]uint64, error) {
	var owners []uint64
	for _, field := range strings.Split(raw, ",") {
		field = strings.TrimSpace(field)
		if field == "" {
			continue
		}
		id, err := strconv.ParseUint(field, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("--allowlist: %q is not an indexer id", field)
		}
		if !slices.Contains(owners, id) {
			owners = append(owners, id)
		}
	}
	if len(owners) == 0 {
		return nil, errors.New("--allowlist is required")
	}
	return owners, nil
}

func newBroker(cfg config, logger *log.Logger, registry *prometheus.Registry) (*sibackupbroker.Broker, *sibackupbroker.Quota, error) {
	signer := sibackupbroker.LocalSigner{
		AccountID: cfg.AccountID, Bucket: cfg.Bucket,
		ParentAccessKeyID: cfg.ParentAccessKeyID, ParentSecret: cfg.ParentSecret,
	}
	client, err := s3client.New(s3client.Config{
		Endpoint: signer.Endpoint(), AccessKeyID: cfg.ParentAccessKeyID, SecretAccessKey: cfg.ParentSecret,
	})
	if err != nil {
		return nil, nil, err
	}
	quota, err := sibackupbroker.NewQuota(cfg.QuotaBytes, cfg.owners,
		sibackupbroker.S3PrefixSizer{Client: client, Bucket: cfg.Bucket}, logger, registry)
	if err != nil {
		return nil, nil, err
	}
	reader, err := sibackupbroker.NewRPCRegistry(cfg.RPCURL, cfg.RegistryAddress, &http.Client{Timeout: cfg.RegistryTimeout})
	if err != nil {
		return nil, nil, err
	}
	allowlist := map[uint64]bool{}
	for _, owner := range cfg.owners {
		allowlist[owner] = true
	}
	broker, err := sibackupbroker.New(sibackupbroker.Config{
		Verifier:        sibackupbroker.NewVerifier(cfg.NetworkID, nil),
		Registry:        reader,
		Allowlist:       allowlist,
		Quota:           quota,
		Limiter:         sibackupbroker.NewRateLimiter(cfg.WritePerDay, cfg.ReadPerDay),
		Minter:          signer,
		WriteTTL:        cfg.WriteTTL,
		ReadTTL:         cfg.ReadTTL,
		RegistryTimeout: cfg.RegistryTimeout,
		Logger:          logger,
		Registerer:      registry,
	})
	if err != nil {
		return nil, nil, err
	}
	return broker, quota, nil
}

func run(ctx context.Context, cfg config, logger *log.Logger) error {
	registry := prometheus.NewRegistry()
	registry.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	broker, quota, err := newBroker(cfg, logger, registry)
	if err != nil {
		return err
	}
	metricsMux := http.NewServeMux()
	metricsMux.Handle("/metrics", promhttp.HandlerFor(registry, promhttp.HandlerOpts{}))
	servers := []struct {
		name   string
		addr   string
		server *http.Server
	}{
		{"api", cfg.ListenAddr, &http.Server{Handler: broker.Handler(), ReadHeaderTimeout: 10 * time.Second, ReadTimeout: 30 * time.Second, WriteTimeout: 30 * time.Second}},
		{"metrics", cfg.MetricsListenAddr, &http.Server{Handler: metricsMux, ReadHeaderTimeout: 10 * time.Second}},
	}
	listeners := make([]net.Listener, len(servers))
	for i, s := range servers {
		listener, err := net.Listen("tcp", s.addr)
		if err != nil {
			for _, opened := range listeners[:i] {
				_ = opened.Close()
			}
			return fmt.Errorf("listen on %s address %q: %w", s.name, s.addr, err)
		}
		listeners[i] = listener
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go broker.WaitReady(ctx, readyRetryInterval)
	go quota.Run(ctx, cfg.QuotaPollInterval)
	serveErrors := make(chan error, len(servers))
	for i, s := range servers {
		go func() {
			if err := s.server.Serve(listeners[i]); err != nil && !errors.Is(err, http.ErrServerClosed) {
				serveErrors <- fmt.Errorf("%s HTTP serve: %w", s.name, err)
				return
			}
			serveErrors <- nil
		}()
	}
	logger.Printf("serving network %s bucket %s on %s (metrics %s); owners %v, write ttl %s, read ttl %s",
		cfg.NetworkID, cfg.Bucket, listeners[0].Addr(), listeners[1].Addr(), cfg.owners, cfg.WriteTTL, cfg.ReadTTL)

	var serveErr error
	select {
	case <-ctx.Done():
	case serveErr = <-serveErrors:
	}
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer shutdownCancel()
	for _, s := range servers {
		_ = s.server.Shutdown(shutdownCtx)
	}
	return serveErr
}
