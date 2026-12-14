# Architecture

This document explains what `da-store` does in the Sentio Network, how it
stores data, whom it trusts and for what, and which parts run without the rest
of the network. The operator reference is [operations.md](operations.md).

## Role in the network

The Sentio Network executes write statements and then lets independent
verifiers replay them. A statement's bytes can be large, so the sequencer
orders a reference to them and not the bytes. `da-store` holds the bytes
behind that reference from ingest until every party that may need them has
finished.

Four kinds of callers use the store:

- **Gateways and indexers** put payload bytes before they submit a statement.
- **The Arbiter**, the network's sequencer, decides how long each payload is
  kept. It pins payloads and later releases the pins.
- **Verifiers** fetch the bytes of a sealed block and replay them.
- **Operators** place archive holds and run recovery tools.

```mermaid
sequenceDiagram
    participant W as Gateway / indexer
    participant S as da-store
    participant A as Arbiter
    participant V as Verifier
    W->>S: put bytes
    S-->>W: payload_ref, ingest lease
    W->>A: submit statement (payload_ref, hash, length)
    A->>S: pin (SEQUENCED), then acknowledge the statement
    A->>S: at block seal: pin (REPLAY), then release (SEQUENCED)
    V->>S: fetch payload_ref
    S-->>V: bytes
    Note over V: check bytes against the sequenced hash and length, then replay
    A->>S: after quorum replay: pin (AUDIT), then release (REPLAY)
    A->>S: after the audit window: release (AUDIT)
```

The store is a passive server. Every caller dials it. It dials no other
network service unless an operator turns on one of the optional Arbiter
followers described below.

## Data model

**Content identity.** A payload is identified by the pair (SHA-256, byte
length). The store mints exactly one ref per identity, so two puts of the same
bytes return the same ref, concurrent puts converge, and a retry is harmless.
Callers treat the ref as an opaque string.

**Two buckets.** All durable state lives in an object store. The service keeps
no durable state of its own, so replicas are interchangeable.

| Bucket | Contents | How it changes |
|---|---|---|
| Payload | One object per payload, `p/<sha256>-<length>` | Created once with a create-only precondition. Never overwritten or deleted. |
| Control | Pin records (`pin/…`), and optionally object records (`obj/…`), per-writer usage (`usage/…`), leases and the archive outbox | Compare-and-swap on the object store's own preconditions. |

The two buckets must be different. The payload bucket can then carry a
retention lock (an R2 Bucket Lock, for example) that even the store's own
credentials cannot bypass.

**Ingest lease.** Every successful put, including a duplicate, grants or
refreshes a lease on the content identity. The lease covers the time between
the put and the first pin. It has no owner, so another caller's put can only
extend it.

**Pins.** A pin is keyed by (holder, purpose, scope) and holds a set of refs.
Pinning is add-only: pinning the same key again adds refs. A release names the
whole key and never a single ref. The purposes follow a statement's life:
`SEQUENCED`, `REPLAY`, `AUDIT`, and `ARCHIVE` for holds that last until
someone releases them explicitly.

**Custody chain.** A payload may be collected only when it has no pin and its
lease has expired. The Arbiter always makes the next hold durable before it
releases the previous one, and it pins a statement's payload before it
acknowledges the statement. From that acknowledgement on, a sequenced payload
is always covered by at least one pin, whatever the lease clock says and
however long a leader failover takes.

**Collection.** The wire contract permits a store to collect unheld payloads
but never requires it. This implementation never deletes payload bytes. Its
garbage collector is accounting only: it recomputes how many live bytes each
writer is charged for. A released payload stays stored and fetchable.

## Service planes

| Plane | Default port | Service | Callers |
|---|---|---|---|
| Data | `:9001` | `PayloadStore`: put, fetch, stat, limits | Gateways, indexers, verifiers, the Arbiter's history archive |
| Control | `:9002` | `PayloadLifecycle`: pin, release | The Arbiter leader, operator tooling |
| Peer (optional) | none | HTTP read-cache protocol between replicas | Other `da-store` replicas |
| Metrics (optional) | none | Prometheus `/metrics` | Monitoring |

Optional parts, all off by default:

- **Read cache and peer owners.** An in-memory cache of whole payloads. With
  several replicas, each payload has one owner replica, so the object store is
  read about once per payload for the whole cluster.
- **Archive tier.** A second S3 endpoint receives a verified copy of every
  payload, and periodic snapshots of the control records. `da-ctl` rebuilds a
  lost primary tier from it.
- **Write authentication and quotas.** Signed put tokens, per-writer rate
  limits and a per-writer cap on stored bytes.
- **Transport security.** TLS or mutual TLS on each plane, with a role check
  on the client certificate.

`si-backup-broker` is a separate service in this repository. It issues
short-lived R2 credentials to indexers for storage-integrity backups and
shares no state with `da-store`.

## Trust model

### What readers trust the store for

Readers trust the store for **availability only**, never for integrity.

- No fetch or stat response states a hash or a length. A reader already holds
  the hash and length from the sequenced statement and must check the bytes
  against them before using them.
- The store does check a put against its declared hash and length before it
  commits the object. That check catches a corrupted upload early. It is not a
  promise to readers.

So a faulty or malicious store can refuse to serve, or serve bytes that fail
the reader's check. It cannot make a correct reader accept different bytes.

### What keeps data available

Availability rests on the operator and on the object store. Nothing here
proves availability to a third party.

- The service has no code path that deletes a payload, and a retention lock
  on the payload bucket removes that ability from its credentials too.
- Whoever administers the object-store account can still remove a lock or a
  bucket. That party is trusted.
- With the archive tier on, a put is acknowledged once it is committed to the
  primary tier and queued for the archive. Payloads that have not been copied
  yet are lost if the primary payload bucket is lost.

### Writers

By default anyone who can reach the data plane can put. A writer can never
overwrite or change an existing payload, because objects are immutable and
addressed by content. What an unauthenticated writer can do is consume
storage.

With `--write-auth=enforce` each put carries a token signed by an enrolled
writer key. The token names one content identity, so replaying a captured
token can only re-put the same bytes. Rate and stored-bytes quotas then bound
each writer.

Reads carry no per-request credential. Restrict who can read with network
policy or with mutual TLS on the data plane. Payloads are stored as received;
the store does not encrypt them.

### Lifecycle callers

- **Pin** is trusted from the channel. It only adds holds, so a caller that
  should not have pinned can at worst keep data longer.
- **Release** is the one call that removes protection. With
  `--enforcement=on` a release must carry a token that is signed by a key on
  the release authority list, names the exact pin key, is recent, and has a
  sequence number above the last one accepted for that key. In this
  implementation a release changes accounting only, because nothing is
  deleted. The check matters most for a backend that does collect.

### Where the authority lists come from

The store has to learn which writer keys and which release keys are valid.

| Source | Flags | Trust |
|---|---|---|
| Static | `--write-allowlist-file`, `--release-authority-addresses` | The operator who writes the configuration. |
| Followed from an Arbiter | `--write-allowlist-arbiter`, `--release-authority-source=follow` | Whoever can answer as the configured Arbiter address. The store does not verify the governance signatures behind the answer. |
| Followed over TLS | the above plus `--arbiter-tls-ca-file` | A holder of a voter certificate from the network CA. |

Following removes a manual step when keys rotate, at the price of trusting
the answer. An operator who does not accept that keeps the static lists.

### Transport

Each plane is plaintext by default and can be moved to TLS or mutual TLS
without downtime. A client certificate must chain to the network CA and name
one identity of the form `spiffe://sentio-network/<network>/<role>/<id>`. The
data plane admits `snode`, `member`, `verifier`, `voter` and `observer`
certificates. The control plane admits `voter` only. The peer plane admits
other stores (`da`) only.

Replicas verify every payload they receive from a peer against its SHA-256, so
a peer cannot poison the read cache.

### Summary of defaults

Every control above is off by default. A store started with default flags
trusts everyone who can reach its ports to put, pin and release. Turn the
controls on before exposing any plane beyond a trusted network.

## Running without the Arbiter

The Arbiter service is not open source at this time. Its wire contract
([arbiter-proto](https://github.com/sentioxyz/arbiter-proto)) and its shared
library ([arbiter-core](https://github.com/sentioxyz/arbiter-core)) are. Of
the network's modules, `da-store` imports only those two.

Everything in this repository builds and passes its tests without an Arbiter.
The store also runs without one:

| Capability | Without an Arbiter |
|---|---|
| Dev mode with memory backends | Yes |
| GCS and S3-compatible backends (R2, MinIO, LocalStack) | Yes |
| Put, fetch, stat, pin and release from your own gRPC client | Yes |
| Read cache and peer owners | Yes |
| Archive tier, control snapshots, `da-ctl` recovery | Yes. After a restore you re-assert pins yourself; in the network the Arbiter does it. |
| Write authentication, quotas, object records, logical GC | Yes, with `--write-allowlist-file`. `da/writeauth` has the reference token signer. |
| Release authority checks | Yes, with `--release-authority-addresses`. `da/releaseauth` has the reference token signer. |
| TLS and mutual TLS on every plane | Yes, with your own CA that issues the identity form above. |
| `--write-allowlist-arbiter`, `--release-authority-source=follow`, `--write-quarantine`, `--arbiter-tls-*` | No. These read configuration from an Arbiter. |
| The custody chain | No. The Arbiter decides when to pin and release. Standalone, your own client drives `PayloadLifecycle`. |
| `si-backup-broker` | Does not use the Arbiter. It needs the network's `IndexerRegistry` contract on an L2 JSON-RPC endpoint. |

In short, `da-store` on its own is a content-addressed, write-once blob store
with pin-based retention and a gRPC API. The retention policy that makes it
the payload layer of the Sentio Network lives in the Arbiter.
