# da-store

Sentio Storage Network payload store / DA layer. It implements the frozen
`PayloadStore` and `PayloadLifecycle` gRPC contract from
[arbiter-proto](https://github.com/sentioxyz/arbiter-proto) `proto/da.proto`.
The v1 architecture is a stateless service backed by two buckets, on GCS or
on an S3-compatible store (Cloudflare R2).

The `s3` backend against Cloudflare R2 is the one deployments run on. The
`gcs` backend stays supported and remains the `--storage-backend` default.

- `da/server` — gRPC handlers, framing, request validation, and admission
- `da/core` — contract semantics (refs, dedupe, fetch, pins, and release)
- `da/blob` — immutable payload backends (`gcs`, `s3`, `fs`, and `mem`), the read cache (`cache`) and object-store latency metrics (`instrument`)
- `da/peer` — owner routing and the peer protocol between replicas for the read cache
- `da/ctl` — CAS pin stores (`gcs`, `s3`, and `mem`)
- `da/s3client` — the S3 client and error classification shared by the `s3` backends
- `da/sibackupbroker` and `cmd/si-backup-broker` — the si-backup credential broker, a separate service (see [si-backup credential broker](#si-backup-credential-broker))
- `da/conformance` — backend-independent black-box conformance suite

## Quickstart

Build and test:

```sh
go build -o ./bin/da-store ./cmd/da-store
make test
```

Regular tests run against an in-process GCS emulator and an in-process S3
fake that models R2's commit, precondition and Bucket Lock semantics. To run
the S3 cases against LocalStack too (needs docker):

```sh
make test-localstack
```

To run them against real R2 (two pre-created test buckets, the payload one
with an indefinite whole-bucket Bucket Lock, and an Object Read & Write token
scoped to them; test objects are never deleted). Use the token's S3
credentials: `R2_ACCESS_KEY_ID` is the Access Key ID and `R2_SECRET_ACCESS_KEY`
the 64-hex-digit Secret Access Key, not the API token value:

```sh
make test-real-r2 R2_ACCOUNT_ID=... R2_ACCESS_KEY_ID=... R2_SECRET_ACCESS_KEY=... \
  R2_PAYLOAD_BUCKET=... R2_CONTROL_BUCKET=...
```

To also run the
integration tests against real GCS (requires Application Default Credentials
with permission to create and delete buckets in the project; the run
provisions temporary `da-store-test-*` buckets and removes them afterwards):

```sh
make test-real-gcs GCS_PROJECT=my-gcp-project
```

Run locally with memory backends. Dev mode serves both gRPC APIs on one
plaintext listener and does not require GCS configuration:

```sh
./bin/da-store --dev --data-listen-addr=127.0.0.1:9001
```

## Running against real GCS

Authenticate with Application Default Credentials and create two buckets —
payload and control MUST be different:

```sh
gcloud auth application-default login
gcloud storage buckets create gs://my-da-payloads gs://my-da-control \
  --project=my-gcp-project --location=asia-northeast1 --uniform-bucket-level-access
```

Start the store:

```sh
./bin/da-store \
  --payload-bucket=my-da-payloads \
  --control-bucket=my-da-control \
  --gcs-project=my-gcp-project
```

`PayloadStore` serves on `:9001` and `PayloadLifecycle` on `:9002`; every flag
also has a `DA_STORE_*` environment fallback (see the flag reference below).

Production registers only `PayloadStore` on the data listener (default
`:9001`) and only `PayloadLifecycle` on the control listener (default `:9002`).
Credentials use Application Default Credentials unless a credentials file is
provided. Both planes are plaintext by default; `--data-tls-mode` and
`--control-tls-mode` turn on TLS and client-certificate checks per plane (see
[Inbound transport security](#inbound-transport-security)). Do not expose a
plaintext plane outside a trusted deployment network. Puts can be
authenticated per request without TLS; see
[Write authentication and quotas](#write-authentication-and-quotas).

`--enforcement` defaults to `off`; `dry_run` and `on` need
`--release-authority-addresses` or `--release-authority-source=follow` (see below). The process also rejects a production configuration that names the same bucket for
payload and control data, an unknown `--storage-backend`, and an `s3`
configuration without endpoint or credentials. SIGINT and SIGTERM trigger a graceful RPC drain with
a 30-second deadline before forced shutdown.

## Running against Cloudflare R2

Create two buckets, payload and control, and put an indefinite whole-bucket
Bucket Lock on the payload bucket. R2 tokens cannot be "write but not
delete", so the lock, not the credential, is what keeps payloads immutable.
Logical GC (`--gc`, see below) never deletes anything and does not change the
lock: collectable objects stay in the bucket and stay fetchable.
Create one Object Read & Write token scoped to the two buckets, then start the
store:

```sh
DA_STORE_S3_ACCESS_KEY_ID=... DA_STORE_S3_SECRET_ACCESS_KEY=... ./bin/da-store \
  --storage-backend=s3 \
  --s3-endpoint=https://<account_id>.r2.cloudflarestorage.com \
  --payload-bucket=my-da-payloads \
  --control-bucket=my-da-control
```

Credentials are read only from `DA_STORE_S3_ACCESS_KEY_ID` and
`DA_STORE_S3_SECRET_ACCESS_KEY`, never from the AWS default chain. The
endpoint must be `https://`; plaintext `http://` is accepted only for a
loopback host (a local LocalStack or MinIO). Object keys match the GCS
backend (`p/<sha256>-<length>`, `pin/<pinkey>`), so a bucket copy moves a
deployment between backends.

## Archive tier

With `--archive=on` the s3 storage backend (`--s3-endpoint`, for example an
in-cluster RustFS) becomes the primary tier. A second S3 endpoint
(`--archive-s3-endpoint`, R2) is the archive tier. What an OK means changes
like this:

- **Every acknowledged put has an outbox entry.** A put creates
  `arcq/<sha256 hex>:<length>` in the control bucket (`If-None-Match`) before
  it returns OK. An enqueue failure is `UNAVAILABLE`. A dedupe hit enqueues
  too, unless the payload already has its archived marker
  (`arcd/<sha256 hex>:<length>`).
- **One replica at a time copies.** It holds the lease `arc/lease`. Each drain
  lists `arcq/`, streams each payload from the primary into the archive
  bucket, checks SHA-256 and length before the commit, writes the archived
  marker, and then deletes the entry. A payload that fails the check is never
  archived, and its entry stays queued.
- **ARCHIVE pins wait for the archive tier.** A pin with purpose ARCHIVE
  copies its payloads into the archive tier before it writes the pin record.
  If the archive tier is unreachable, the pin is `UNAVAILABLE`, so the
  Arbiter does not prune.
- **Read fallback (optional).** With `--archive-read-fallback`, fetch, stat
  and the pin path's existence check try the archive tier when the primary
  misses. This is for cutover and disaster recovery.

- **Control snapshots.** The replica that holds `arc/lease` also writes the pin,
  object and usage records to `snap/<unix_ms>-<records>.jsonl.gz` in
  `--archive-control-bucket` every 5 minutes. Nothing here deletes old
  snapshots: put a lifecycle rule on `snap/`.

The archive tier needs its own credentials, which can write both archive
buckets. The primary control bucket's credentials need `s3:DeleteObject` on
`arcq/*`. These outbox deletes are the store's only deletes; payloads and all
other records are never deleted.

Watch these metrics:

- `da_store_archive_pending` and `da_store_archive_oldest_pending_seconds`:
  alert when the oldest entry is over 15 minutes.
- `da_store_archive_copied_total{path,result}`: alert on any
  `verify_failed`.
- `da_store_archive_control_snapshot_last_success_timestamp_seconds`: alert
  when its maximum over replicas is over 15 minutes old.
- `da_store_archive_control_snapshot_records`: alert on a drop. Control records
  are never deleted, so a drop means some were lost.
- `da_store_archive_copy_seconds`, `da_store_archive_read_fallback_total`
  and `da_store_archive_blob_op_duration_seconds`.

### Recovering the primary tier

`da-ctl` ships in the da-store image and reads the same `DA_STORE_*`
variables. Without `--apply` it only reports. After losing the primary tier, or
only its control bucket:

1. Stop da-store and point the variables at the new, empty buckets.
2. `da-ctl restore-control --from latest --apply` creates the control records.
   It checks the whole snapshot first and never overwrites a record, so it can
   be rerun. `latest` is refused when an earlier snapshot has more records;
   pick one from `da-ctl list-snapshots` instead.
3. `da-ctl reconcile-payloads --apply` compares the two payload buckets. It
   copies back what the primary lacks and queues what the archive lacks, since
   a lost control bucket takes the outbox with it. To start serving before a
   long copy ends, run it with `--only=queue`, start da-store with
   `--archive-read-fallback`, and run `--only=backfill` meanwhile.
4. Start da-store.
5. Send `SIGUSR1` to the Arbiter leader's process. It re-asserts the holds of
   every sealed, unpruned block, which repairs pins and releases newer than the
   snapshot. Do not skip this: a snapshot is not a point in time.

What is lost: payloads that had not reached the archive tier, if the payload
bucket is gone, and control records written since the snapshot that the Arbiter
does not re-assert. The cutover backfill is step 3 with `--only=backfill`.

## Read cache and peer owners

Every fetch reads a payload with one object-store round trip. On top of that
an optional in-memory read cache keeps whole payloads up to
`--cache-max-object-bytes` in a byte-bounded LRU of `--cache-max-bytes`.
Committed puts are written through and the first read of anything else fills
it. Payloads are immutable and content addressed, so an entry can never be
stale; entries are created only from bytes that match the payload's SHA-256
and length, and absence is never cached.

With several replicas, peer owners give each payload one owner replica
(rendezvous hashing over the member set). A replica pushes what it writes to
the owner and asks the owner on a miss, so a payload is read from the object
store about once for the whole cluster. The peer protocol is HTTP on
`--peer-listen-addr` (`GET`/`PUT /v1/blobs/<sha256>-<length>`), cluster
internal: keep the port off any network that untrusted clients reach, or
serve it over TLS (`--peer-tls-mode`, see
[Inbound transport security](#inbound-transport-security)). Every transfer is verified against
the payload's SHA-256, an owner accepts a pushed payload only after its own
object store confirms it holds it, and any peer failure falls back to the
replica's own object-store read. An owner request gets a quarter of
`--fetch-spec-budget`, so a stalled owner leaves the rest for that fallback.
Bytes buffered for whole-object fills, peer transfers and write-through
uploads are bounded together (a quarter of `--cache-max-bytes`, at least one
object); past that, reads stream from the object store uncached and uploads
skip write-through. Membership is either a static list or the A records of a
Kubernetes headless Service:

```sh
./bin/da-store ... \
  --cache-max-bytes=1073741824 \
  --peer-listen-addr=:9003 \
  --peer-self-addr=$POD_IP:9003 \
  --peer-dns=da-store-peers.my-namespace.svc.cluster.local \
  --metrics-listen-addr=:9090
```

`--metrics-listen-addr` serves Prometheus `/metrics`:
`da_store_blob_op_duration_seconds` (object-store latency),
`da_store_cache_*` (lookups, fills, write-through, evictions, size) and
`da_store_peer_*` (requests, pushes dropped, served, members). Everything in
this section is off by default.

## Flag reference

Flags override environment variables. Byte limits are integer byte counts;
duration flags and environment values use Go duration syntax such as `45s` or
`15m`.

| Flag | Default | Environment fallback | Purpose |
|---|---:|---|---|
| `--storage-backend` | `gcs` | `DA_STORE_STORAGE_BACKEND` | `gcs` or `s3`; ignored in dev mode |
| `--payload-bucket` | required in production | `DA_STORE_PAYLOAD_BUCKET` | Immutable payload bucket |
| `--control-bucket` | required in production | `DA_STORE_CONTROL_BUCKET` | Mutable pin/CAS bucket |
| `--gcs-project` | ADC default | `DA_STORE_GCS_PROJECT`, then `GOOGLE_CLOUD_PROJECT` | `gcs`: quota/billing project |
| `--gcs-credentials-file` | ADC default | `DA_STORE_GCS_CREDENTIALS_FILE`, then `GOOGLE_APPLICATION_CREDENTIALS` | `gcs`: service-account JSON file |
| `--s3-endpoint` | required for `s3` | `DA_STORE_S3_ENDPOINT` | `s3`: endpoint URL, e.g. `https://<account_id>.r2.cloudflarestorage.com` |
| `--s3-region` | `auto` | `DA_STORE_S3_REGION` | `s3`: SigV4 signing region (`auto` for R2) |
| `--s3-allow-http` | `false` | `DA_STORE_S3_ALLOW_HTTP` | `s3`: accept a plaintext `http://` endpoint that is not loopback, such as an in-cluster RustFS Service; never for an endpoint reached over the internet |
| — | required for `s3` | `DA_STORE_S3_ACCESS_KEY_ID`, `DA_STORE_S3_SECRET_ACCESS_KEY` | `s3`: static credentials (environment only) |
| `--data-listen-addr` | `:9001` | `DA_STORE_DATA_LISTEN_ADDR` | `PayloadStore` address; shared API address in dev mode |
| `--control-listen-addr` | `:9002` | `DA_STORE_CONTROL_LISTEN_ADDR` | Production `PayloadLifecycle` address |
| `--data-tls-mode` | `off` | `DA_STORE_DATA_TLS_MODE` | `PayloadStore` transport: `off`, `dual`, `tls` or `mtls`; admits `snode`, `member`, `verifier`, `voter` and `observer` certificates (see [Inbound transport security](#inbound-transport-security)) |
| `--control-tls-mode` | `off` | `DA_STORE_CONTROL_TLS_MODE` | `PayloadLifecycle` transport: `off`, `dual`, `tls` or `mtls`; admits `voter` certificates only |
| `--listen-tls-cert-file`, `--listen-tls-key-file` | required with a TLS mode | `DA_STORE_LISTEN_TLS_CERT_FILE`, `DA_STORE_LISTEN_TLS_KEY_FILE` | Server certificate chain and key of both TLS planes (the store's `da` identity) |
| `--listen-tls-ca-file` | required with a TLS mode | `DA_STORE_LISTEN_TLS_CA_FILE` | Network CA bundle client certificates are verified against |
| `--listen-tls-network-id` | required with a TLS mode | `DA_STORE_LISTEN_TLS_NETWORK_ID` | The network every client certificate must name |
| `--peer-tls-mode` | `off` | `DA_STORE_PEER_TLS_MODE` | Peer cache plane transport: `off`, `dual`, `tls` or `mtls`; admits `da` certificates only (needs `--peer-listen-addr`) |
| `--peer-tls-dial` | `plaintext` | `DA_STORE_PEER_TLS_DIAL` | How this replica dials the other owners: `plaintext` or `tls`, verifying a `da` identity of the network |
| `--enforcement` | `off` | `DA_STORE_ENFORCEMENT` | `ReleasePins` authority verification: `off`, `dry_run` or `on` (alias `enforce`) (see below) |
| `--release-authority-source` | `static` | `DA_STORE_RELEASE_AUTHORITY_SOURCE` | Where the release authority list comes from with `--enforcement=dry_run` or `on`: `static` (`--release-authority-addresses`) or `follow` (the Arbiter's committed operational set; see below) |
| `--release-authority-addresses` | required with `static` and `--enforcement=dry_run` or `on` | `DA_STORE_RELEASE_AUTHORITY_ADDRESSES` | Comma-separated Arbiter authority addresses an `authority_jws` must recover to. Mutually exclusive with `follow` |
| `--release-authority-arbiter` | required with `follow` | `DA_STORE_RELEASE_AUTHORITY_ARBITER` | Comma-separated Arbiter voter data-plane gRPC addresses serving `ConsensusHistoryService` |
| `--release-authority-network-id` | required with `follow` | `DA_STORE_RELEASE_AUTHORITY_NETWORK_ID` | The network the followed consensus history must name |
| `--release-authority-poll-interval` | `15s` | `DA_STORE_RELEASE_AUTHORITY_POLL_INTERVAL` | Wait between consensus history polls with `follow` |
| `--release-auth-max-skew` | `5m` | `DA_STORE_RELEASE_AUTH_MAX_SKEW` | Largest accepted skew between an `authority_jws` `iat` and the store clock |
| `--dev` | `false` | `DA_STORE_DEV` | Use memory backends and one shared listener |
| `--max-inline-bytes` | `2097152` (2 MiB) | `DA_STORE_MAX_INLINE_BYTES` | Unary put limit |
| `--max-chunk-bytes` | `262144` (256 KiB) | `DA_STORE_MAX_CHUNK_BYTES` | Stream chunk limit |
| `--max-batch-refs` | `1024` | `DA_STORE_MAX_BATCH_REFS` | Refs/specs per batch |
| `--max-payload-bytes` | `268435456` (256 MiB) | `DA_STORE_MAX_PAYLOAD_BYTES` | Payload size limit |
| `--ingest-lease-ms` | `600000` | `DA_STORE_INGEST_LEASE_MS` | Ingest-lease duration granted/refreshed by every successful put (see below) |
| `--max-concurrent-puts-global` | `32` | `DA_STORE_MAX_CONCURRENT_PUTS_GLOBAL` | Process-wide put admission |
| `--max-concurrent-puts-peer` | `8` | `DA_STORE_MAX_CONCURRENT_PUTS_PEER` | Per-peer put admission |
| `--max-concurrent-fetches-global` | `64` | `DA_STORE_MAX_CONCURRENT_FETCHES_GLOBAL` | Process-wide fetch admission |
| `--max-concurrent-fetches-peer` | `16` | `DA_STORE_MAX_CONCURRENT_FETCHES_PEER` | Per-peer fetch admission |
| `--fetch-spec-budget` | `30s` | `DA_STORE_FETCH_SPEC_BUDGET` | Max wait for one backend read (stall detector, not a whole-spec deadline) |
| `--put-no-progress-timeout` | `45s` | `DA_STORE_PUT_NO_PROGRESS_TIMEOUT` | Stream receive idle deadline |
| `--put-max-duration` | `15m` | `DA_STORE_PUT_MAX_DURATION` | Total streamed-put deadline |
| `--cache-max-bytes` | `0` (off) | `DA_STORE_CACHE_MAX_BYTES` | Read cache memory budget |
| `--cache-max-object-bytes` | `8388608` (8 MiB) | `DA_STORE_CACHE_MAX_OBJECT_BYTES` | Largest cached payload; at most `--cache-max-bytes` |
| `--peer-listen-addr` | empty (off) | `DA_STORE_PEER_LISTEN_ADDR` | Peer protocol address; needs the read cache |
| `--peer-self-addr` | required for peers | `DA_STORE_PEER_SELF_ADDR` | This replica's `host:port` as the other replicas reach it |
| `--peer-addrs` | — | `DA_STORE_PEER_ADDRS` | Static membership, comma-separated `host:port` (or `--peer-dns`) |
| `--peer-dns` | — | `DA_STORE_PEER_DNS` | Membership from this name's A records, on the `--peer-self-addr` port, refreshed every 10s |
| `--metrics-listen-addr` | empty (off) | `DA_STORE_METRICS_LISTEN_ADDR` | Prometheus `/metrics` address |
| `--write-auth` | `off` | `DA_STORE_WRITE_AUTH` | Put authentication: `off`, `dry_run` or `enforce` (see below); Arbiter archive puts verify against the release authority list, so they need `--enforcement=dry_run\|on` |
| `--write-allowlist-file` | this or `--write-allowlist-arbiter` unless `--write-auth=off` | `DA_STORE_WRITE_ALLOWLIST_FILE` | JSON allowlist of writers |
| `--write-allowlist-reload` | `30s` | `DA_STORE_WRITE_ALLOWLIST_RELOAD` | Allowlist re-read interval |
| `--write-allowlist-arbiter` | — | `DA_STORE_WRITE_ALLOWLIST_ARBITER` | Comma-separated Arbiter voter gRPC addresses; the allowlist follows the TableRegistry `si_indexers`. Mutually exclusive with `--write-allowlist-file` |
| `--write-allowlist-arbiter-max-recv-bytes` | `268435456` (256 MiB) | `DA_STORE_WRITE_ALLOWLIST_ARBITER_MAX_RECV_BYTES` | Largest TableRegistry message accepted |
| `--write-network-id` | required with `--write-allowlist-arbiter` | `DA_STORE_WRITE_NETWORK_ID` | Network every put token must name; with a file it must match the file's `network_id` |
| `--write-auth-max-skew` | `5m` | `DA_STORE_WRITE_AUTH_MAX_SKEW` | Largest accepted `\|now - iat\|` of a put token |
| `--write-quota` | `off` | `DA_STORE_WRITE_QUOTA` | Per-writer put rate quota: `off`, `dry_run` or `enforce`; needs `--write-auth`, `enforce` needs `--write-auth=enforce` |
| `--write-quota-puts-per-sec` | `200` | `DA_STORE_WRITE_QUOTA_PUTS_PER_SEC` | Per-writer put rate |
| `--write-quota-puts-burst` | `2000` | `DA_STORE_WRITE_QUOTA_PUTS_BURST` | Per-writer put burst |
| `--write-quota-bytes-per-sec` | `67108864` (64 MiB) | `DA_STORE_WRITE_QUOTA_BYTES_PER_SEC` | Per-writer rate of new payload bytes |
| `--write-quota-bytes-burst` | `1073741824` (1 GiB) | `DA_STORE_WRITE_QUOTA_BYTES_BURST` | Per-writer burst of new payload bytes; at least `--max-payload-bytes` |
| `--write-stored-bytes-quota` | `off` | `DA_STORE_WRITE_STORED_BYTES_QUOTA` | Per-writer cap on payload bytes stored first: `off`, `dry_run` or `enforce`; a lifetime cap unless `--gc=on` reclaims collectable objects; needs `--write-auth`, `enforce` needs `--write-auth=enforce` |
| `--write-stored-bytes-limit` | `1099511627776` (1 TiB) | `DA_STORE_WRITE_STORED_BYTES_LIMIT` | Per-writer stored-bytes cap; at least `--max-payload-bytes` |
| `--write-quarantine` | `off` | `DA_STORE_WRITE_QUARANTINE` | Puts by indexers in the Arbiter's `quarantined_indexers`: `off`, `dry_run` (counted) or `enforce` (`PERMISSION_DENIED`); needs `--write-allowlist-arbiter`, `enforce` needs `--write-auth=enforce` |
| `--object-records` | `off` | `DA_STORE_OBJECT_RECORDS` | `off` or `on`: every successful put writes or refreshes a control record `obj/<sha256 hex>:<length>` (owner, `owner_since_ms`, `last_put_ms`), making the ingest lease durable (see below) |
| `--gc` | `off` | `DA_STORE_GC` | Logical GC: `off`, `dry_run` (sweep and export metrics, write nothing) or `on` (overwrite the stored-bytes ledger with the recomputed value); needs `--object-records=on` and `--write-stored-bytes-quota` not `off` |
| `--gc-interval` | `1h` | `DA_STORE_GC_INTERVAL` | Time between sweeps |
| `--gc-grace` | `1h` | `DA_STORE_GC_GRACE` | Margin added to the ingest lease before an unpinned object is collectable; also the delay before an object's ownership can transfer, used even with `--gc=off` |
| `--gc-sweeper-lease` | `15m` | `DA_STORE_GC_SWEEPER_LEASE` | Duration of one acquisition or renewal of the `gc/sweeper` lease; keep it well above one sweep step |
| `--archive` | `off` | `DA_STORE_ARCHIVE` | Archive tier, `off` or `on` (see "Archive tier" above); `on` needs `--storage-backend=s3` |
| `--archive-s3-endpoint` | | `DA_STORE_ARCHIVE_S3_ENDPOINT` | Archive tier S3 endpoint (R2); credentials only from `DA_STORE_ARCHIVE_S3_ACCESS_KEY_ID` and `DA_STORE_ARCHIVE_S3_SECRET_ACCESS_KEY` |
| `--archive-s3-region` | `auto` | `DA_STORE_ARCHIVE_S3_REGION` | Archive tier SigV4 signing region |
| `--archive-payload-bucket` | | `DA_STORE_ARCHIVE_PAYLOAD_BUCKET` | Archive tier payload bucket (the R2 bucket with the Bucket Lock) |
| `--archive-control-bucket` | | `DA_STORE_ARCHIVE_CONTROL_BUCKET` | Archive tier bucket for control snapshots; required with `--archive=on`; not the payload bucket, whose Bucket Lock would keep every snapshot |
| `--archive-control-snapshot-interval` | `5m` | `DA_STORE_ARCHIVE_CONTROL_SNAPSHOT_INTERVAL` | Time between control snapshots; at least `1s` |
| `--archive-read-fallback` | `false` | `DA_STORE_ARCHIVE_READ_FALLBACK` | Fetch, stat and the pin path's existence check read the archive tier when the primary misses; puts never do |
| `--archive-concurrency` | `8` | `DA_STORE_ARCHIVE_CONCURRENCY` | Copies in flight in one archiver drain or one ARCHIVE pin |
| `--archive-interval` | `5s` | `DA_STORE_ARCHIVE_INTERVAL` | Pause between archiver drains |
| `--archive-lease` | `1m` | `DA_STORE_ARCHIVE_LEASE` | Duration of one acquisition or renewal of the `arc/lease` lease; at least `1s` |
| `--write-stored-bytes-flush` | `5s` | `DA_STORE_WRITE_STORED_BYTES_FLUSH` | How often each replica folds new stored bytes into the control-bucket ledger; at least `1s` |

Two flags carry contract semantics beyond plain sizing:

- `--enforcement` gates verification of the `authority_jws` field on
  `ReleasePins`, the one destructive RPC (releasing a pin grants the store
  permission to collect). The control plane otherwise trusts the gRPC
  channel, and every `authority_jws` is written verbatim to the audit log.
  The token is an ES256K compact JWS (the Arbiter authority-token
  convention) whose payload is
  `{"purpose":"arbiter-payload-release","cmd_hash":"0x…","iat":…,"release_seq":…}`
  plus the optional, unchecked `network_id`, `genesis_snapshot_id` and
  `authority_epoch`; `cmd_hash` must be
  `CanonicalDigest("arbiter-payload-release-v1", {"holder_id","purpose","scope_key"})`
  of the released key (`purpose` is the `PinPurpose` number; `da/releaseauth`
  holds the reference signer, vectors generated by housegate's
  `pkg/replay.CanonicalDigest`, and a copy of the Arbiter's own release-token
  vectors), the signer must recover to an address on the release authority
  list, and `iat` must be within `--release-auth-max-skew`.

  **The release authority list.** The Arbiter leader signs releases with its
  online key, which must be in the Arbiter's committed **operational set**:
  `operations_authority_addresses` once that consensus parameter is set
  (governance and operations keys are then disjoint),
  `authority_addresses` before.
  - `--release-authority-source=static` (default): the list is
    `--release-authority-addresses`. Set it to the operational set. After a
    governance update that revokes an operations key, update the list and
    restart every replica; until then the store still accepts the revoked
    key's tokens.
  - `--release-authority-source=follow`: every replica polls
    `ConsensusHistoryService.GetConsensusHistory` on `--release-authority-arbiter`
    every `--release-authority-poll-interval` and installs the operational set
    of the latest committed consensus update (the bootstrap authority set
    while none has committed), so a revocation reaches the store within one
    poll. It uses arbiter-proto only (`da/arbiterauthority`). The store serves
    at once: until the first answer every token is `unavailable`, which
    `dry_run` counts and still releases, and `on` refuses (the Arbiter retries
    on its next custody pass). Afterwards an unreachable or lagging Arbiter
    keeps the last list; an answer for another network, an older epoch or an
    empty set is refused. Metrics: `da_store_release_authority_ready`,
    `_epoch`, `_addresses`, `_last_poll_timestamp_seconds`,
    `_errors_total{kind}`.

    **Threat note.** `follow` **trusts the data-plane answer**: it does not
    verify the governance signatures on the consensus updates (that needs the
    Arbiter's canonical hash of the whole update, which lives in arbiter-core).
    Whoever can answer as a configured Arbiter address, or tamper with the
    plaintext data-plane connection, chooses the release signers: it can list
    its own key and release pins early (a GC window once collection exists), or
    list no usable key and stop every release. This is the trust model the put
    allowlist already has with `--write-allowlist-arbiter`, and it relies on
    the same transport controls: a NetworkPolicy limiting who can reach and
    impersonate the Arbiter data plane and Arbiter transport
    TLS (`--arbiter-tls-*`, below). A release still needs a valid token by a
    listed key for the exact key, a fresh `iat` and a `release_seq` above the
    key's watermark. If that trust is not acceptable, keep `static`.

    **Arbiter transport TLS.** `--arbiter-tls-ca-file` (the network CA
    bundle) makes both Arbiter followers dial over TLS and accept a voter only
    when its certificate chains to the bundle, is valid for the dialled name
    (or `--arbiter-tls-server-name`) and names exactly one identity,
    `spiffe://sentio-network/<network>/voter/<id>`, of the follower's network
    (`--write-network-id`, `--release-authority-network-id`).
    `--arbiter-tls-cert-file` / `--arbiter-tls-key-file` present the store's
    own `da` certificate, required once the Arbiter data plane runs `mtls`.
    The files are re-read when they change (certificate renewal and CA
    rotation need no restart). With TLS the trust narrows from "whoever can
    reach or impersonate the data plane" to "a holder of a voter certificate
    from the network CA" (a voter, or the CA's operator); removing that trust
    too needs the governance signatures verified, which the follower does not
    do. The identity check is a copy of arbiter-core's `transport`
    check and runs the same test vectors (`da/arbitertls/testdata`).

  The anti-replay watermark is kept **per pin key**, in the key's pin record
  (`release_seq`, `release_token_sha256`), and survives re-pins: a token whose
  `release_seq` is at or below the key's watermark is stale, except the
  byte-identical token last accepted for that key. A release of an absent key
  writes a released tombstone with the watermark. Because the watermark is
  per key, releases never contend on one shared object; the cost is that a
  signed but undelivered token stays usable until the same key's next
  accepted release or until its `iat` leaves the skew window, so keep the
  skew short.

  - `dry_run` verifies every token, counts `da_store_release_auth_total{result}`
    (`ok`, `missing`, `malformed`, `wrong_purpose`, `digest_mismatch`,
    `not_allowed`, `stale`, `unavailable`, `seq_missing`, `seq_stale`,
    `identical_retry`),
    appends `release_auth=<result>` to the audit line and advances the
    watermark on an accepted seq, but releases exactly as `off` would and
    never refuses.
  - `on` refuses with `RELEASE_CODE_UNAUTHORIZED` a release whose token fails
    verification, has no `release_seq`, or is stale; the identical retry
    returns OK without effect.
  - `da_store_release_watermark_writes_total{result}` counts the conditional
    writes authorised releases make (`release`, `watermark`, `tombstone`).

  Run `dry_run` until every Arbiter voter signs releases and
  `result!="ok"` stays at 0 across a leader change before switching to
  `on`. A binary from before the watermark ignores the new record fields
  and drops them on a re-pin, so do not roll back below it once `on` has
  been used. `PinPayloads` has no authority slot and stays
  channel-trusted; it only adds holds.
- `--ingest-lease-ms` is the ingest lease advertised as
  `StoreLimits.ingest_lease_ms`. Every successful put — including a dedupe
  hit — grants or refreshes a lease of this duration on the payload's content
  identity; `PutPayloadResult.lease_expires_unix_ms` reports the new expiry.
  The lease protects the window between a put and the first durable pin:
  garbage collection is permitted only when a ref has zero pins AND an
  expired lease, so writers whose follow-up (e.g. `SubmitStatement`) stalls
  re-put the same bytes before expiry to extend protection. Once a pin is
  durable the lease clock is irrelevant. By default (`--object-records=off`)
  the lease is advisory and in memory: nothing consults it. With
  `--object-records=on` it becomes durable: every successful put writes or
  refreshes the control record `obj/<sha256 hex>:<length>` with `owner`,
  `owner_since_ms` and `last_put_ms`, and the lease is `last_put_ms` plus
  this duration. A put without writer identity never owns an object and does
  not refresh an owned record. Callers should size their re-put cadence from
  the advertised value either way.
- `--object-records`, `--gc`, `--gc-interval`, `--gc-grace` and
  `--gc-sweeper-lease` control logical GC; see **Logical GC** under the
  stored-bytes quota.

## Inbound transport security

The data plane (`PayloadStore`, `--data-listen-addr`) and the control plane
(`PayloadLifecycle`, `--control-listen-addr`) each take a transport mode.
The listener is arbiter-core's `transport` package, the same
one the Arbiter's own planes use:

| Mode | Plaintext client | TLS client without a certificate | TLS client with a certificate |
|---|---|---|---|
| `off` (default) | served | refused (not TLS) | refused (not TLS) |
| `dual` | served | served, anonymous | role-checked |
| `tls` | closed | served, anonymous | role-checked |
| `mtls` | closed | handshake refused | role-checked |

`dual` tells plaintext and TLS apart by the first byte on one port, so a
plane moves from `off` to `mtls` without downtime and without a second port.
TLS is 1.3 only. The server presents `--listen-tls-cert-file` (the store's
`spiffe://sentio-network/<network>/da/<id>` certificate, valid for the DNS
name clients dial). A client certificate must chain to `--listen-tls-ca-file`
and name exactly one `spiffe://sentio-network/<network>/<role>/<id>`
identity of `--listen-tls-network-id`, or the handshake fails. The
certificate, key and CA bundle are re-read when they change (checked at most
every 10s on a handshake), so cert-manager renewal and CA rotation need no
restart; a file that fails to load keeps the last good material.

Each plane then admits only some roles; a certificate of another role is
refused `PERMISSION_DENIED` on every RPC:

- data plane: `snode` (indexers put and fetch), `member`, `verifier`,
  `voter` (Arbiter history-archive puts and fetches) and `observer` (the
  history-verify job's fetches);
- control plane: `voter` only (the Arbiter leader's `PinPayloads` and
  `ReleasePins`).

The transport check is in addition to the per-request checks: put tokens
(`--write-auth`) and `ReleasePins` `authority_jws` (`--enforcement`) are still
verified as before.

Metrics, registered only when a plane serves TLS:

- `da_store_listener_connections_total{plane,kind}`: connections delivered,
  `kind` = `plaintext` or `tls`;
- `da_store_listener_refused_total{plane,reason}`: connections closed before
  delivery (`first_byte`, `handshake`, `plaintext`, `pending_cap`,
  `per_ip_cap`);
- `da_store_transport_rpcs_total{plane,security,role,result}`: RPCs by
  caller (`role` is `anonymous` without a certificate), `result` = `ok` or
  `denied`.

Rollout per plane: issue the store's `da` certificate and mount it with the
network CA; switch the plane to `dual`; move every client to TLS with its own
certificate (Arbiter voters on `:9002`; SNodes, members, verifiers and voters
on `:9001`) until `da_store_listener_connections_total{kind="plaintext"}` and
`da_store_transport_rpcs_total{role="anonymous"}` stop growing and
`result="denied"` stays at 0; then switch to `mtls`. Going back is the
reverse (`mtls` → `dual`).

**Peer cache plane.** The peer protocol (`--peer-listen-addr`) takes the
same modes with `--peer-tls-mode` and the same `--listen-tls-*` files. Only
another store's `da` certificate is admitted; any other role is refused
`403`, and a request without a certificate is anonymous in `dual`/`tls`
and cannot handshake in `mtls`. `--peer-tls-dial=tls` makes this replica
dial the other owners over HTTPS with its `da` certificate. Replicas dial
each other by pod IP, which no certificate names, so the owner is verified
by identity rather than host name: the chain against the CA bundle,
server-auth usage, and exactly one `da` identity of
`--listen-tls-network-id`. Peer requests are counted in the same metrics
with `plane="peer"`. Roll out with every replica on `--peer-tls-mode=dual`,
then `--peer-tls-dial=tls`, then `mtls`. da-store refuses `tls`/`mtls`
while the same replica still dials plaintext. A peer request that fails falls
back to the replica's own object-store read, so a mixed state costs cache
hits, never a read.

## Write authentication and quotas

By default any caller that reaches the data plane can put. `--write-auth`
attributes every put to an enrolled indexer instead, `--write-quota`
rate-limits each indexer, and `--write-stored-bytes-quota` caps the bytes each
indexer has stored. Reads (`FetchPayloads`, `StatPayloads`,
`GetStoreLimits`) and the control plane are unchanged.

**Put token.** A writer sends one token per put RPC in the gRPC metadata key
`sentio-da-put-auth`: an ES256K compact JWS (keccak256 over the JWS signing
input, 65-byte `r||s||v` signature with `v = 27 + recovery id`, the same
convention as the Arbiter's authority and SNode tokens) signed by the
indexer's enrolled secp256k1 signer (its `si_indexers[i].signer`). The
payload is

```json
{"purpose":"da-put-v1","network_id":"…","indexer_id":0,"snode_node_id":"…",
 "payload_hash":"0x…","payload_length":123,"iat":1731234567}
```

The store recovers the signer, looks up `indexer_id` in the allowlist,
requires the signer, `snode_node_id` and `network_id` to match and `iat` to be
within `--write-auth-max-skew` of its clock, and requires `payload_hash` and
`payload_length` to equal the put's header (the unary request, or the first
frame of a stream). A token therefore authorises only one content address: a
replayed token can only re-put the same bytes, which dedupes. In `enforce`
mode a missing, malformed or stale token is `UNAUTHENTICATED`; a writer that
is not allowlisted, or a token for other content, is `PERMISSION_DENIED`.
`da/writeauth` holds the reference signer and a test vector that writer
implementations must reproduce.

**Archive put token.** From arbiter v0.18.16 the Arbiter leader archives
pruned consensus history to the store: one archive object per prune, pinned
under `PIN_PURPOSE_ARCHIVE` (holder `arbiter`, scope
`history:<network_id>:<through_block_seq>`). The Arbiter is not an
`si_indexers` writer, so it sends a second token kind in the same metadata
key, the same ES256K JWS, signed by an Arbiter authority key:

```json
{"purpose":"da-archive-put-v1","network_id":"…","holder_id":"arbiter",
 "pin_purpose":3,"scope_key":"history:<network_id>:<through_block_seq>",
 "payload_hash":"0x…","payload_length":123,"iat":1731234567}
```

The store dispatches on `purpose`; a `da-put-v1` token is handled exactly as
above. An archive token must name the store's network (the allowlist's
`network_id`), holder `arbiter`, pin purpose 3 and a scope
`history:<that network>:<positive decimal, no leading zeros>`; it binds
`payload_hash` and `payload_length` like `da-put-v1` and its `iat` must be
within `--write-auth-max-skew`. The signer must recover to an address on the
**release authority list** — the list `ReleasePins` verifies against, static
(`--release-authority-addresses`) or followed
(`--release-authority-source=follow`: `operations_authority_addresses` once
set, the authority set before) — so archive puts need `--enforcement=dry_run`
or `on`; it does not need the write allowlist to be loaded. A verified
archive put is attributed to `indexer="arbiter_archive"` with its own
concurrency bucket, and is exempt from the rate quota, the stored-bytes
ledger and the quarantine (it is not an indexer). Under `enforce`: a store
without a release authority list (`--enforcement=off`) refuses archive tokens
`PERMISSION_DENIED` ("archive puts need a release authority list"); a
followed list not loaded yet is `UNAVAILABLE` (retryable, refused reason
`release_authority_unavailable`); a signer not on the list, a wrong network,
holder, pin purpose or scope, or a token for other content is
`PERMISSION_DENIED`; a malformed or stale token is `UNAUTHENTICATED`. In
`dry_run` every check is counted and a failing archive put proceeds as
`anonymous`. Results are counted in `da_store_write_auth_total{result}` with
an `archive_` prefix (`archive_ok`, `archive_malformed`,
`archive_wrong_scope`, `archive_no_authority`, `archive_unavailable`,
`archive_not_allowed`, `archive_stale`, `archive_payload_mismatch`).
`da/writeauth` holds the reference signer and a byte-for-byte copy of the
Arbiter's archive put vectors (arbiter-core `authority`). The Arbiter attaches
the token from the release that signs archive puts (arbiter-core with
`SignDAArchivePut`); an older Arbiter sends no token, so keep
`--write-auth=dry_run` (or `off`) on a pruning network until every voter runs
it, and watch `da_store_write_auth_total{result="archive_ok"}`.

**Threat note (archive puts).** With `--release-authority-source=follow`
the list is the data-plane answer, trusted and not verified (see the
release authority threat note above): whoever can impersonate the Arbiter data
plane (with `--arbiter-tls-ca-file`: whoever holds a voter certificate from
the network CA) can list its own key and then write archive-scoped objects. The token
still binds the content, the network's history scope and a fresh `iat`, and
such objects are only ingest-leased until something pins them (pinning is
the unchanged control-plane `PinPayloads`), so they are collectable once GC
exists unless ARCHIVE-pinned. Operators who do not accept this keep
`--release-authority-source=static`.

**Allowlist.** The allowlist comes from one of two sources.

`--write-allowlist-file` is JSON, normally a mounted ConfigMap
rendered from the same values as the Arbiter's `si_indexers`:

```json
{"network_id":"my-network","writers":[
  {"indexer_id":0,"signer":"0x…","snode_node_id":"snode-a"}]}
```

It is re-read every `--write-allowlist-reload`; a file that fails to parse
keeps the previous allowlist, and the network id cannot change without a
restart. The identity is the `si_indexers` entry, the same one a transport
certificate will name once mTLS lands
(`spiffe://sentio-network/<network_id>/snode/<snode_node_id>`).

`--write-allowlist-arbiter` follows the Arbiter instead, so enrolling an
indexer or rotating its signer is one consensus update with nothing to edit
on the store. The store calls `TableRegistry.GetTableRegistry` and then keeps
a `WatchTableRegistry` stream (with deltas) open, and installs the
snapshot's `si_indexers` (`indexer_id`, `signer`, `snode_node_id`) as the
allowlist; the network is `--write-network-id`, since the registry does not
carry it. A NotLeader answer redirects to the leader's address; any other
failure or a stream end keeps the current allowlist and reconnects to the
next voter, resuming from the last version seen. A snapshot with no
`si_indexers` (before the signed-claims activation) or an invalid entry is
refused and keeps the current allowlist.

The store does not wait for the Arbiter at startup: it serves reads and the
control plane at once, and until the first snapshot arrives an `enforce`-mode
put is `UNAVAILABLE` (retryable; `dry_run` admits it and counts
`da_store_write_auth_total{result="unavailable"}`). So a cold start of the
whole network never deadlocks on the Arbiter and the store waiting for each
other.

**Quota.** Each authenticated indexer has a put bucket and a byte bucket
(token buckets with the rates and bursts above). Every put spends one put;
only content not yet stored spends bytes — the existence check happens before
any payload byte is read, so dedupe hits (lease refreshes, the SNode's re-put
of a payload the ingress already stored) cost no byte quota. Expect roughly
three puts per write statement (ingress put, SNode re-put, lease refreshes)
when sizing the put rate. A refused put is `RESOURCE_EXHAUSTED` with a
`retry-after-ms` trailer and stores nothing; it is retryable back-pressure.
Buckets are per replica: with N replicas behind one Service the effective
limit is up to N times the configured one. Put concurrency
(`--max-concurrent-puts-peer`) is keyed by the authenticated indexer instead
of the connection whenever a put authenticates.

**Stored-bytes quota.** Content is deduplicated, so a payload is charged
once, to the authenticated indexer whose upload committed it (the first
writer); dedupe hits, including a re-put of content another indexer stored,
cost nothing. Each indexer's total lives in the control bucket under
`usage/<indexer_id>` (`stored_bytes`, `objects`), updated by CAS like pins.
Each replica counts its own commits at once and folds them into the record
every `--write-stored-bytes-flush` (and once more on shutdown), and reads
the other replicas' commits on the same cadence. So the cap can be overshot
by about one flush interval of the indexer's byte rate, and a replica that
dies loses up to one interval of its count. Bytes stored before the quota
was turned on are not attributed: the ledger starts at zero.

The check runs before any payload byte is read. A put that would take the
indexer over `--write-stored-bytes-limit` is `RESOURCE_EXHAUSTED` with the
message `stored-bytes quota exhausted …` and **no** `retry-after-ms`
trailer: it is not back-pressure, and retrying does not help until the limit
is raised. If the ledger cannot be read, the put is admitted and
`da_store_stored_bytes_ledger_errors_total{op="load"}` counts it.

The store never deletes payload bytes, so without GC stored bytes only grow
and the cap is a **lifetime** budget per indexer: once reached, that indexer
can only re-put existing content until an operator raises the limit. With
`--gc=on` the ledger is recomputed from live objects (below), so the cap
bounds live bytes instead.

**Logical GC.** GC here is accounting only: nothing is ever deleted, the R2
Bucket Lock is unchanged, and collectable objects stay stored and fetchable.
It changes who is charged for what.

- `--object-records=on` makes every successful put write or refresh a control
  record `obj/<sha256 hex>:<length>` with `{owner, owner_since_ms,
  last_put_ms}`, which makes the ingest lease durable. Charge follows the
  record: the first Create, or an ownership transfer, charges the putting
  writer. Only the owner's re-put refreshes `last_put_ms`. An authenticated
  re-put by a different writer neither refreshes nor transfers the record
  while the owner's lease plus `--gc-grace` is fresh, so another writer
  cannot keep someone else's object alive; once it has expired, the re-put
  transfers ownership. An authenticated re-put of an unowned object takes
  ownership at once. Puts without writer identity never own an object,
  refresh an unowned record and leave an owned one alone. Objects stored
  before `--object-records=on` have no record and stay uncharged until they
  are re-put.
- `--gc=dry_run|on` elects one sweeper replica through a CAS lease on
  `gc/sweeper` (`--gc-sweeper-lease`, renewed every third of its length
  while a sweep runs) and sweeps once a jittered 1–2 minutes after start,
  then every `--gc-interval`: it
  announces a cutoff on the usage records, builds the held set from active
  pins, scans `obj/` and counts an object live if it is held or its lease plus
  `--gc-grace` is still fresh, then merges `StoredBytes = live +
  delta-after-cutoff` into `usage/<indexer_id>`. Everything else is
  collectable: counted, never removed. `dry_run` only exports metrics and
  writes no ledger. `--gc` needs `--object-records=on` and
  `--write-stored-bytes-quota` not `off`. A control record under a valid
  name whose body is not valid JSON is skipped by the listing (counted by
  the store's corrupt-record counter) rather than failing the sweep; I/O and
  auth errors still fail it.
- Metrics: `da_store_object_record_writes_total{op,result}`,
  `da_store_gc_live_bytes{indexer}`, `da_store_gc_collectable_bytes{indexer}`,
  `da_store_gc_held_refs`, `da_store_gc_objects_scanned`,
  `da_store_gc_sweep_duration_seconds`, `da_store_gc_sweeps_total{result}`,
  `da_store_gc_ledger_drift_bytes{indexer}` and
  `da_store_gc_owners_skipped_total`. In `dry_run` no delta after the cutoff
  is kept, so the drift gauge reads slightly negative, by about one sweep's
  worth of new writes; read it as approximate.
- Rollout order: `--object-records=on`; after at least `--ingest-lease-ms`
  plus `--gc-grace`, `--gc=dry_run`; compare `da_store_gc_ledger_drift_bytes`
  for a day; `--gc=on`; only then consider `--write-stored-bytes-quota=enforce`.
  While `--object-records=on` runs with `--gc=off` (or replicas run mixed
  flags during a rolling deploy), re-putting an object stored before the
  rollout creates its record and charges it again in the lifetime ledger;
  the first `--gc=on` sweep corrects the total. Rolling back is a flag
  change at every step; that holds for flags only: downgrading the binary
  to one without GC drops the cutoff fields on its next ledger write, and
  they stay missing until the next sweep of a GC-aware binary.

**Quarantine.** With `--write-allowlist-arbiter`, `--write-quarantine`
also installs each registry snapshot's `quarantined_indexers`: the indexers
whose host must refuse its own tables, because they are quarantined or were
released with rejected parts not yet cleaned. The Arbiter already refuses
their statements and their hosts refuse their writes, so a put from one of
them stores bytes no statement will reference. In `enforce` a put
authenticated to a listed indexer is `PERMISSION_DENIED` (reason
`quarantined`) before any payload byte is read; in `dry_run` it is only
counted in `da_store_write_quarantined_total`. The refusal lasts until the
Arbiter drops the indexer from the list, which a release alone does not do
while rejected parts remain. The list is empty before the tracks activation,
and the file source has none, so the flag needs the Arbiter source. Start in
`dry_run`: a statement admitted just before a quarantine can still make its
SNode re-put the payload, which `enforce` would refuse.

**Modes.** `dry_run` evaluates everything and refuses nothing: a put that
fails authentication proceeds as `anonymous`, and a put over quota is only
counted. `--write-quota` needs `--write-auth` (it keys on the authenticated
writer), and `--write-quota=enforce` needs `--write-auth=enforce`; the same
holds for `--write-stored-bytes-quota` and `--write-quarantine`.

**Metrics** (on `--metrics-listen-addr`; `indexer` is an allowlisted id,
`arbiter_archive` or `anonymous`): `da_store_put_total{indexer,outcome}`,
`da_store_put_bytes_total{indexer,kind}`,
`da_store_write_auth_total{result}`,
`da_store_put_refused_total{indexer,reason}`,
`da_store_write_quota_exceeded_total{indexer,dimension}` (`puts`, `bytes`,
`stored_bytes`), `da_store_write_quarantined_total{indexer}`, `da_store_stored_bytes{indexer}` (lifetime stored bytes as
the replica sees them), `da_store_stored_bytes_ledger_errors_total{op}`,
`da_store_write_allowlist_writers`, and for the file source
`da_store_write_allowlist_reload_errors_total`. The Arbiter source exports
`da_store_write_allowlist_ready`,
`da_store_write_allowlist_registry_version`,
`da_store_write_allowlist_registry_last_message_timestamp_seconds` (the
Arbiter sends at least one message per heartbeat, so `time()` minus it is the
allowlist's age), `da_store_write_allowlist_registry_connected`,
`da_store_write_allowlist_registry_errors_total{kind}` and, with
`--write-quarantine`, `da_store_write_quarantined_indexers`.

**Rollout.**

1. Deploy with `--write-auth=dry_run --write-quota=dry_run` and the allowlist
   before any writer sends tokens; nothing changes for writers.
2. Upgrade the writers to send tokens, then watch
   `da_store_put_total{indexer="anonymous"}` and the non-`ok` results of
   `da_store_write_auth_total` go to zero.
3. Size the quota from a week of `da_store_put_total` /
   `da_store_put_bytes_total{kind="new"}` and
   `da_store_write_quota_exceeded_total`.
4. `--write-auth=enforce`, then `--write-quota=enforce`. Rolling back is a
   flag change at every step.
5. Stored-bytes quota: start with `--write-stored-bytes-quota=dry_run` and
   watch `da_store_stored_bytes` grow. Turn on `enforce` only with a limit
   well above any indexer's expected lifetime volume unless `--gc=on` is
   recomputing the ledger (see **Logical GC**); otherwise leave it in
   `dry_run` as an accounting and alerting signal.

Moving a store from the file to the Arbiter source is a flag change too:
replace `--write-allowlist-file` with `--write-allowlist-arbiter` and
`--write-network-id`, check `da_store_write_allowlist_ready` and
`da_store_write_allowlist_writers` (ideally in `dry_run` first), and switch
back the same way.

Run `./bin/da-store --help` for the executable's canonical flag help.

## si-backup credential broker

`cmd/si-backup-broker` is a separate service (its own image, `--target
si-backup-broker`, pushed as `ghcr.io/sentioxyz/da-store/si-backup-broker`)
that hands SI indexers short-lived R2 credentials for the storage-integrity
backup bucket.

`POST /v1/credentials` takes `{"request":"<compact JWS>"}`, an ES256K request
signed by the indexer's IndexerRegistry signer key. In order, the broker
checks the JWS, its purpose, `network_id`, `iat` within 5 minutes and an
unused nonce; `isActiveIndexer` and `isIndexerSigner` at the latest L2 block;
the static SI owner allowlist; for `write`, the owner's stored bytes under
`owner-<id>/` against `--quota-bytes`; and the per-indexer daily rate limit.
It then mints, by local signing with the parent R2 credential, either
`object-read-write` on `owner-<id>/` for `--write-ttl` or `object-read-only`
on the whole bucket for `--read-ttl` (both at most 12 h). Refusals are
`{"error":"<code>"}`: 400 `malformed`; 403 `purpose`, `network`, `skew`,
`replay`, `not_signer`, `inactive`, `not_si_owner`, `quota`; 429
`rate_limited`; 503 `registry_unavailable`.

The parent credential (an R2 token with Object Read & Write on the backup
bucket) comes only from `SI_BACKUP_BROKER_R2_ACCESS_KEY_ID` and
`SI_BACKUP_BROKER_R2_SECRET_ACCESS_KEY`; there is no flag for it. Every other
setting is a flag or the matching `SI_BACKUP_BROKER_*` variable (`--help`):

```sh
si-backup-broker --network-id=<network> --account-id=<32 hex> --bucket=<bucket> \
  --rpc-url=<L2 JSON-RPC> --registry-address=<IndexerRegistry> \
  --allowlist=0,1,2 --write-ttl=<Job activeDeadlineSeconds + 30m> --quota-bytes=<bytes>
```

`GET /healthz` is up; `GET /readyz` turns ready once the registry has
answered. `/metrics` (`--metrics-listen-addr`, default `:9090`) carries
`si_backup_broker_decisions_total{access,outcome}`, the polled
`si_backup_broker_owner_bytes{indexer_id}`, `si_backup_broker_quota_known`
(0 until the first complete prefix listing; writes are allowed meanwhile) and
`si_backup_broker_quota_poll_errors_total`. One log line per decision gives
the indexer id, access, outcome and TTL, never a secret, token or request.
