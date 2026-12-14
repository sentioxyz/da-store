# da-store

The payload store of the Sentio Network. It keeps the bytes of every write
statement from the moment a gateway accepts them until the network no longer
needs them, so that verifiers can fetch exactly what was sequenced and replay
it.

`da-store` is one stateless Go service in front of two object-store buckets
(Google Cloud Storage, or any S3-compatible store such as Cloudflare R2). It
implements the `PayloadStore` and `PayloadLifecycle` gRPC services defined in
[arbiter-proto](https://github.com/sentioxyz/arbiter-proto) `proto/da.proto`.

What to expect from it:

- **Content addressed.** A payload is identified by its SHA-256 and length.
  Identical bytes are stored once, and a put is safe to retry.
- **Trusted for availability only.** No read response states a hash. Readers
  check the bytes against the hash the sequencer committed to, so a faulty
  store can withhold data but cannot make a reader accept wrong data.
- **No delete.** There is no delete RPC, and the payload storage interface
  has no delete operation. Retention is governed by pins and an ingest lease.
- **Not a decentralized DA network.** Version 1 is a store that one operator
  runs. It has no erasure coding, sampling or availability proofs. The wire
  contract keeps refs opaque so that a chain DA backend can replace it later.

[docs/architecture.md](docs/architecture.md) explains the design, the trust
model and what runs without the rest of the network.
[docs/operations.md](docs/operations.md) is the operator reference.

## Status

The store runs on the Sentio Network devnet. The wire contract is versioned in
arbiter-proto; flags, metrics and the Go packages in this repository can
change between commits, and there are no tagged releases yet.

The Arbiter, the network's sequencer, is the store's main caller and is not
open source at this time. The store does not need it: see
[Running without the Arbiter](docs/architecture.md#running-without-the-arbiter).

## Quickstart

Build and test:

```sh
go build -o ./bin/da-store ./cmd/da-store
make test
```

Run locally with memory backends. Dev mode serves both gRPC services on one
plaintext listener and needs no cloud account:

```sh
./bin/da-store --dev --data-listen-addr=127.0.0.1:9001
```

Any gRPC client generated from `proto/da.proto` can now put, fetch, pin and
release. The Go stubs are `github.com/sentioxyz/arbiter-proto/gen/pb`.

To run against real buckets, see
[Running against real GCS](docs/operations.md#running-against-real-gcs) and
[Running against Cloudflare R2](docs/operations.md#running-against-cloudflare-r2).

## Security defaults

Every security control is off by default: put authentication
(`--write-auth`), release authority checks (`--enforcement`) and TLS on each
listener (`--data-tls-mode`, `--control-tls-mode`, `--peer-tls-mode`). A store
started with default flags accepts puts, pins and releases from anyone who can
reach its ports, so run it that way only on a network you trust.
[The trust model](docs/architecture.md#trust-model) says what each control
adds. To report a vulnerability, see [SECURITY.md](SECURITY.md).

## Repository layout

- `cmd/da-store` — the server
- `cmd/da-ctl` — operator tool for backfill and disaster recovery
- `cmd/si-backup-broker` — a separate service that issues short-lived R2
  credentials for storage-integrity backups (see
  [si-backup credential broker](docs/operations.md#si-backup-credential-broker))
- `da/server` — gRPC handlers, framing, request validation and admission
- `da/core` — contract semantics (refs, dedupe, fetch, pins and release)
- `da/blob` — immutable payload backends (`gcs`, `s3`, `fs` and `mem`), the
  read cache (`cache`) and object-store latency metrics (`instrument`)
- `da/ctl` — compare-and-swap stores for pins and other control records
  (`gcs`, `s3` and `mem`)
- `da/writeauth`, `da/releaseauth` — put tokens and release tokens, each with
  a reference signer and test vectors
- `da/peer` — owner routing and the peer protocol between replicas for the
  read cache
- `da/archive`, `da/snapshot` — the archive tier and control snapshots
- `da/objects`, `da/usage`, `da/quota`, `da/gc` — object records, the
  stored-bytes ledger, rate quotas and logical GC
- `da/arbiterallowlist`, `da/arbiterauthority`, `da/arbitertls` — the optional
  followers that read configuration from an Arbiter
- `da/s3client` — the S3 client and error classification shared by the `s3`
  backends
- `da/conformance` — a black-box conformance suite for the wire contract,
  independent of the backend

## Testing

`make test` runs against an in-process GCS emulator and an in-process S3 fake
that models R2's commit, precondition and Bucket Lock semantics.

To run the S3 cases against LocalStack too (needs Docker):

```sh
make test-localstack
```

To run them against real R2 you need two test buckets created in advance, the
payload one with an indefinite whole-bucket Bucket Lock, and an Object Read &
Write token scoped to them. Test objects are never deleted. Use the token's S3
credentials: `R2_ACCESS_KEY_ID` is the Access Key ID and
`R2_SECRET_ACCESS_KEY` the 64-hex-digit Secret Access Key, not the API token
value:

```sh
make test-real-r2 R2_ACCOUNT_ID=... R2_ACCESS_KEY_ID=... R2_SECRET_ACCESS_KEY=... \
  R2_PAYLOAD_BUCKET=... R2_CONTROL_BUCKET=...
```

To run the integration tests against real GCS you need Application Default
Credentials that can create and delete buckets in the project. The run creates
temporary `da-store-test-*` buckets and removes them afterwards:

```sh
make test-real-gcs GCS_PROJECT=my-gcp-project
```

## License

Apache License 2.0. See [LICENSE](LICENSE).
