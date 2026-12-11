package main

import (
	"errors"
	"log"
	"strings"

	"google.golang.org/grpc/credentials"

	"github.com/sentioxyz/da-store/da/arbitertls"
)

func (cfg config) arbiterTLSConfig(networkID string) arbitertls.Config {
	return arbitertls.Config{
		CAFile:     strings.TrimSpace(cfg.ArbiterTLSCAFile),
		CertFile:   strings.TrimSpace(cfg.ArbiterTLSCertFile),
		KeyFile:    strings.TrimSpace(cfg.ArbiterTLSKeyFile),
		ServerName: strings.TrimSpace(cfg.ArbiterTLSServerName),
		NetworkID:  strings.TrimSpace(networkID),
	}
}

// validateArbiterTLS refuses TLS flags without a CA bundle, a lone
// certificate or key, and TLS flags with no Arbiter follower to apply to.
func (cfg config) validateArbiterTLS() error {
	t := cfg.arbiterTLSConfig("n")
	if !t.Enabled() {
		return nil
	}
	if err := t.Validate(); err != nil {
		return errors.New("--arbiter-tls-*: " + err.Error())
	}
	follows := strings.TrimSpace(cfg.WriteAllowlistArbiter) != "" || strings.TrimSpace(cfg.ReleaseAuthoritySource) == releaseAuthoritySourceFollow
	if !follows {
		return errors.New("--arbiter-tls-* need --write-allowlist-arbiter or --release-authority-source=follow")
	}
	return nil
}

// arbiterCredentials are the transport credentials of one Arbiter follower
// whose answers must name networkID; nil without --arbiter-tls-ca-file
// (plaintext, as before).
func (cfg config) arbiterCredentials(networkID string, logger *log.Logger) (credentials.TransportCredentials, error) {
	t := cfg.arbiterTLSConfig(networkID)
	if !t.Enabled() {
		return nil, nil
	}
	return arbitertls.Credentials(t, func(err error) { logger.Printf("arbiter TLS: reload failed, keeping the last good files: %v", err) })
}
