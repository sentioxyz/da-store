# Security policy

`da-store` authenticates writers, verifies release authority and terminates TLS / mTLS for the Sentio Network payload store. Please report security problems privately.

## Reporting a vulnerability

Email **chen@sentio.xyz**. Do not open a public issue or pull request for a suspected vulnerability.

Please include:

- the affected component (`da-store`, `da-ctl` or `si-backup-broker`) and the version or commit;
- the flags or configuration needed to reproduce it;
- what an attacker gains, and a proof of concept if you have one.

We acknowledge reports and keep you informed while a fix is prepared. Please give us reasonable time to release a fix before disclosing the issue publicly.

## Scope

In scope are flaws in this repository's code, for example bypassing put authentication or quotas, forging or replaying release or archive tokens, bypassing TLS / mTLS identity checks, obtaining si-backup credentials for another indexer, or corrupting or deleting stored payloads.

The security controls are opt-in: `--write-auth`, `--enforcement`, `--data-tls-mode`, `--control-tls-mode` and `--peer-tls-mode` all default to `off`. A deployment that leaves them off is running without those controls by configuration, which is not a vulnerability in itself. See "Inbound transport security" and "Write authentication and quotas" in [docs/operations.md](docs/operations.md) for how to turn them on, and the trust model in [docs/architecture.md](docs/architecture.md) for what each one adds.
