# The Go toolchain to use; go.mod names the minimum version. GOTOOLCHAIN=local
# keeps the build on the installed toolchain instead of downloading one.
GO ?= go
export GOTOOLCHAIN=local

.PHONY: build test test-real-gcs test-localstack test-real-r2 vet tidy
build:
	$(GO) build ./...
vet:
	$(GO) vet ./...
test: build vet
	$(GO) test ./...
# Integration tests against real GCS: creates (and deletes) temporary
# buckets in GCS_PROJECT via Application Default Credentials.
# Usage: make test-real-gcs GCS_PROJECT=<project-id>
test-real-gcs:
ifndef GCS_PROJECT
	$(error set GCS_PROJECT, e.g. make test-real-gcs GCS_PROJECT=my-project)
endif
	DA_REAL_GCS_PROJECT=$(GCS_PROJECT) $(GO) test -count=1 -race -timeout 15m -run RealGCS ./da/...
# S3 backend tests against LocalStack (a pinned image; MinIO no longer
# publishes public images). Starts a throwaway container, runs every test
# that has a real-endpoint case, then removes the container.
LOCALSTACK_IMAGE ?= localstack/localstack:4.4.0
LOCALSTACK_PORT ?= 14566
LOCALSTACK_NAME ?= da-store-localstack
test-localstack:
	@docker container rm --force $(LOCALSTACK_NAME) >/dev/null 2>&1 || true
	docker run -d --name $(LOCALSTACK_NAME) -p 127.0.0.1:$(LOCALSTACK_PORT):4566 -e SERVICES=s3 $(LOCALSTACK_IMAGE) >/dev/null
	@for i in $$(seq 1 60); do curl -sf http://127.0.0.1:$(LOCALSTACK_PORT)/_localstack/health | grep -q '"s3": "\(available\|running\)"' && break; sleep 1; done
	curl -sf -X PUT http://127.0.0.1:$(LOCALSTACK_PORT)/da-test-payload >/dev/null
	curl -sf -X PUT http://127.0.0.1:$(LOCALSTACK_PORT)/da-test-control >/dev/null
	DA_S3_TEST_ENDPOINT=http://127.0.0.1:$(LOCALSTACK_PORT) DA_S3_TEST_REGION=us-east-1 \
	DA_S3_TEST_ACCESS_KEY_ID=test DA_S3_TEST_SECRET_ACCESS_KEY=test \
	DA_S3_TEST_PAYLOAD_BUCKET=da-test-payload DA_S3_TEST_CONTROL_BUCKET=da-test-control \
	$(GO) test -count=1 -race -timeout 15m ./... ; status=$$?; docker container rm --force $(LOCALSTACK_NAME) >/dev/null; exit $$status
# S3 backend tests against real Cloudflare R2. Needs two pre-created test
# buckets (the payload one with an indefinite whole-bucket Bucket Lock) and
# an Object Read & Write token scoped to them. Objects are never deleted;
# each test isolates itself under a random prefix.
# R2_SECRET_ACCESS_KEY is the token's "Secret Access Key" (64 hex digits, the
# SHA-256 of the token value), not the token value itself. The recipe is not
# echoed, so the secret stays out of the terminal.
# Usage: make test-real-r2 R2_ACCOUNT_ID=... R2_ACCESS_KEY_ID=... \
#   R2_SECRET_ACCESS_KEY=... R2_PAYLOAD_BUCKET=... R2_CONTROL_BUCKET=...
test-real-r2:
ifndef R2_ACCOUNT_ID
	$(error set R2_ACCOUNT_ID, R2_ACCESS_KEY_ID, R2_SECRET_ACCESS_KEY, R2_PAYLOAD_BUCKET and R2_CONTROL_BUCKET)
endif
	@echo '$(R2_SECRET_ACCESS_KEY)' | grep -Eq '^[0-9a-f]{64}$$' || { echo 'R2_SECRET_ACCESS_KEY must be the 64-hex-digit Secret Access Key, not the API token value' >&2; exit 2; }
	@echo "go test -race ./... against https://$(R2_ACCOUNT_ID).r2.cloudflarestorage.com ($(R2_PAYLOAD_BUCKET), $(R2_CONTROL_BUCKET))"
	@DA_S3_TEST_ENDPOINT=https://$(R2_ACCOUNT_ID).r2.cloudflarestorage.com DA_S3_TEST_REGION=auto \
	DA_S3_TEST_ACCESS_KEY_ID=$(R2_ACCESS_KEY_ID) DA_S3_TEST_SECRET_ACCESS_KEY=$(R2_SECRET_ACCESS_KEY) \
	DA_S3_TEST_PAYLOAD_BUCKET=$(R2_PAYLOAD_BUCKET) DA_S3_TEST_CONTROL_BUCKET=$(R2_CONTROL_BUCKET) \
	DA_S3_TEST_LOCKED=1 \
	$(GO) test -count=1 -race -timeout 15m ./...
tidy:
	$(GO) mod tidy
