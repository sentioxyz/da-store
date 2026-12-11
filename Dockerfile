# syntax=docker/dockerfile:1

# Build stage — runs natively on the builder's architecture and cross-compiles
# to the target architecture (no QEMU). Modules come from the public Go proxy
# (every dependency, arbiter-proto included, is public) and are verified
# against go.sum.
FROM --platform=$BUILDPLATFORM golang:1.26.10 AS builder
ENV GOTOOLCHAIN=local \
    CGO_ENABLED=0
ARG TARGETOS
ARG TARGETARCH
WORKDIR /src
# Download modules into their own layer (not a cache mount) so CI's exported
# layer cache (type=gha) reuses them across runs until go.mod/go.sum change.
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN GOOS=${TARGETOS} GOARCH=${TARGETARCH} \
    go build -trimpath -ldflags="-s -w" -o /out/ ./cmd/da-store ./cmd/da-ctl ./cmd/si-backup-broker

# si-backup credential broker (cmd/si-backup-broker): build with
# --target si-backup-broker. It stays before the da-store stage so a build
# without --target still produces da-store.
FROM gcr.io/distroless/static-debian12 AS si-backup-broker
LABEL org.opencontainers.image.source=https://github.com/sentioxyz/da-store
LABEL org.opencontainers.image.description="Sentio Network si-backup credential broker (short-lived R2 credentials for SI backups)"
COPY --from=builder /out/si-backup-broker /usr/local/bin/si-backup-broker
# credential API :8080 and /metrics :9090
EXPOSE 8080 9090
USER nonroot:nonroot
ENTRYPOINT ["/usr/local/bin/si-backup-broker"]

# Runtime stage — distroless static already ships ca-certificates (needed for
# the GCS TLS handshake) and tzdata, so there is no RUN to emulate: the final
# image is pure file copies and works for any target arch without QEMU.
FROM gcr.io/distroless/static-debian12 AS da-store
LABEL org.opencontainers.image.source=https://github.com/sentioxyz/da-store
LABEL org.opencontainers.image.description="Sentio Network DA payload store (PayloadStore + PayloadLifecycle)"
COPY --from=builder /out/da-store /usr/local/bin/da-store
# operator tool for backfill and disaster recovery; it reads the same DA_STORE_*
# environment as da-store
COPY --from=builder /out/da-ctl /usr/local/bin/da-ctl
# data plane (PayloadStore) :9001 and control plane (PayloadLifecycle) :9002
EXPOSE 9001 9002
ENTRYPOINT ["/usr/local/bin/da-store"]
