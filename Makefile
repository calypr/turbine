SHELL := /bin/bash
.DEFAULT_GOAL := build
OPENAPI ?= ga4gh/workflow-execution-service-schemas/openapi/workflow_execution_service.openapi.yaml
OAPI_CODEGEN ?= go run github.com/oapi-codegen/oapi-codegen/v2/cmd/oapi-codegen@v2.8.0
REDOCLY_IMAGE ?= redocly/cli:latest
YQ_IMAGE ?= mikefarah/yq:latest
MKDOCS_IMAGE ?= squidfunk/mkdocs-material:latest
OPENAPI_DIR ?= apigen/openapi
CODEGEN_CONFIG_DIR ?= apigen/codegen

# Path to the GA4GH schemas git submodule (the canonical OpenAPI source of truth).
SCHEMAS_SUBMODULE ?= ga4gh/workflow-execution-service-schemas

AUTO_INIT_SUBMODULE ?= 0
GOCACHE ?= $(PWD)/.gocache
REMOTE ?= origin
VERSION ?=
DRY_RUN ?= 0
RUN_TESTS ?= 1
APIGEN_TAG_PREFIX ?= apigen
CLIENT_TAG_PREFIX ?= client

OAPI_WES_FIBER_CONFIG ?= $(CODEGEN_CONFIG_DIR)/oapi-wes.yaml
CLIENT_OAPI_WES_CONFIG ?= $(CODEGEN_CONFIG_DIR)/client-oapi-wes.yaml


.PHONY: init-schemas
init-schemas:
	@git submodule update --init --recursive --depth 1 "$(SCHEMAS_SUBMODULE)"

GIT_VERSION ?= $(shell git describe --tags --always --match 'v[0-9]*' --dirty='-dirty' 2>/dev/null || echo dev)
GIT_COMMIT  ?= $(shell git rev-parse --short HEAD 2>/dev/null || echo unknown)
GIT_BRANCH  ?= $(shell git rev-parse --abbrev-ref HEAD 2>/dev/null || echo unknown)
BUILD_DATE  ?= $(shell date -u +%Y-%m-%dT%H:%M:%SZ)
GIT_UPSTREAM ?= $(shell git rev-parse --abbrev-ref --symbolic-full-name @{u} 2>/dev/null || echo unknown)
LDFLAGS     := -X github.com/calypr/turbine/internal/version.Version=$(GIT_VERSION) \
               -X github.com/calypr/turbine/internal/version.GitCommit=$(GIT_COMMIT) \
               -X github.com/calypr/turbine/internal/version.GitBranch=$(GIT_BRANCH) \
               -X github.com/calypr/turbine/internal/version.BuildDate=$(BUILD_DATE) \
               -X github.com/calypr/turbine/internal/version.GitUpstream=$(GIT_UPSTREAM)

.PHONY: build
build:
	CGO_ENABLED=1 GOCACHE="$(GOCACHE)" go build -ldflags "$(LDFLAGS)" -o turbine .

.PHONY: install
install:
	@GOCACHE="$(GOCACHE)" go install -ldflags "$(LDFLAGS)" ./...

.PHONY: gen
gen:
	@set -euo pipefail; \
	mkdir -p .tmp; \
	spec="$(OPENAPI)"; \
	if [[ ! -f "$$spec" ]]; then \
		  if [[ "$(AUTO_INIT_SUBMODULE)" == "1" ]]; then \
		    echo "OpenAPI spec '$$spec' not found. Initializing submodule..."; \
		    git submodule update --init --recursive --depth 1 "$(SCHEMAS_SUBMODULE)"; \
		  fi; \
	fi; \
	if [[ ! -f "$$spec" ]]; then \
	  echo "ERROR: OpenAPI spec '$$spec' not found."; \
	  echo "Run: make init-schemas"; \
	  echo "Or: make gen AUTO_INIT_SUBMODULE=1"; \
	  exit 1; \
	fi; \
	if ! command -v docker >/dev/null 2>&1; then \
	  echo "ERROR: docker is required for 'make gen'."; \
	  exit 1; \
	fi; \
	echo "Bundling canonical OpenAPI spec with Redocly..."; \
	docker run --rm \
	  --user "$$(id -u):$$(id -g)" \
	  -v "$(PWD):/local" \
	  $(REDOCLY_IMAGE) bundle /local/$$spec --output /local/.tmp/wes.base.yaml --ext yaml; \
	mkdir -p "$(OPENAPI_DIR)" apigen; \
	cp .tmp/wes.base.yaml "$(OPENAPI_DIR)/openapi.yaml"; \
	docker run --rm \
	  --user "$$(id -u):$$(id -g)" \
	  -v "$(PWD):/local" \
	  $(YQ_IMAGE) eval '.components.parameters.Checksum."x-go-name" = "ChecksumParameter"' -i /local/$(OPENAPI_DIR)/openapi.yaml; \
	echo "Bundled canonical WES OpenAPI spec into ./$(OPENAPI_DIR)/openapi.yaml"; \
	$(MAKE) gen-server; \
	$(MAKE) gen-client

.PHONY: gen-server
gen-server:
	@set -euo pipefail; \
	mkdir -p apigen/server/wes ; \
	echo "Generating standard-library strict server bindings for Fiber v3 with oapi-codegen..."; \
	$(OAPI_CODEGEN) -config "$(OAPI_WES_FIBER_CONFIG)" "$(OPENAPI_DIR)/openapi.yaml" > apigen/server/wes/wes.gen.go; \
	echo "Generated Fiber v3-compatible strict server bindings into ./apigen/server/wes/wes.gen.go";

.PHONY: gen-client
gen-client:
	@set -euo pipefail; \
	mkdir -p apigen/client/wes ; \
	if [[ ! -f "$(CLIENT_OAPI_WES_CONFIG)" ]]; then \
	  echo "ERROR: client oapi-codegen config '$(CLIENT_OAPI_WES_CONFIG)' not found."; \
	  exit 1; \
	fi; \
	echo "Generating separate client bindings with oapi-codegen..."; \
	$(OAPI_CODEGEN) -config "$(CLIENT_OAPI_WES_CONFIG)" "$(OPENAPI_DIR)/openapi.yaml" > apigen/client/wes/wes.gen.go; \
	echo "Generated WES client bindings into ./apigen/client/wes/wes.gen.go";

.PHONY: test
test:
	GOCACHE="$(GOCACHE)" go clean -testcache
	CGO_ENABLED=1 GOCACHE="$(GOCACHE)" go test -v ./...

.PHONY: test-runner
test-runner:
	@python3 test/test-runner.py test $(ARGS)

.PHONY: test-runner-launch
test-runner-launch:
	@python3 test/test-runner.py launch $(ARGS)

.PHONY: test-runner-stop
test-runner-stop:
	@python3 test/test-runner.py stop $(ARGS)

.PHONY: test-unit
test-unit:
	GOCACHE="$(GOCACHE)" go clean -testcache
	@PKGS=$$(go list ./... | grep -Ev '/cmd/server$$|/tests/endpoints$$'); \
	  CGO_ENABLED=1 GOCACHE="$(GOCACHE)" go test -v -count=1 $$PKGS

.PHONY: coverage
coverage:
	chmod +x ./scripts/run_coverage.sh
	./scripts/run_coverage.sh

.PHONY: coverage-meaningful
coverage-meaningful:
	chmod +x ./scripts/run_coverage.sh
	COVERAGE_SCOPE=meaningful ./scripts/run_coverage.sh

.PHONY: coverage-full
coverage-full:
	chmod +x ./scripts/run_coverage.sh
	COVERAGE_SCOPE=full ./scripts/run_coverage.sh

.PHONY: serve
serve:
	go run . serve $(ARGS)

.PHONY: docs
docs:
	docker run --rm \
	  -v "$(PWD):/docs" \
	  --user "$$(id -u):$$(id -g)" \
	  $(MKDOCS_IMAGE) \
	  build --strict

.PHONY: docs-serve
docs-serve:
	docker run --rm $$(test -t 0 && echo -it) \
	  -v "$(PWD):/docs" \
	  --user "$$(id -u):$$(id -g)" \
	  -p 8000:8000 \
	  $(MKDOCS_IMAGE) \
	  serve -a 0.0.0.0:8000

.PHONY: release-plan
release-plan:
	@set -euo pipefail; \
	if [[ -z "$(VERSION)" ]]; then \
	  echo "ERROR: VERSION is required (example: make release-apigen VERSION=v0.1.0)"; \
	  exit 1; \
	fi; \
	echo "remote:      $(REMOTE)"; \
	echo "version:     $(VERSION)"; \
	echo "apigen tag:  $(APIGEN_TAG_PREFIX)/$(VERSION)"; \
	echo "client tag:  $(CLIENT_TAG_PREFIX)/$(VERSION)"; \
	echo "dry run:     $(DRY_RUN)"

.PHONY: release-check-version
release-check-version:
	@set -euo pipefail; \
	if [[ -z "$(VERSION)" ]]; then \
	  echo "ERROR: VERSION is required (example: VERSION=v0.1.0)"; \
	  exit 1; \
	fi; \
	if [[ ! "$(VERSION)" =~ ^v[0-9]+\.[0-9]+\.[0-9]+([-.].+)?$$ ]]; then \
	  echo "ERROR: VERSION must look like vX.Y.Z (got: $(VERSION))"; \
	  exit 1; \
	fi

.PHONY: release-check-clean
release-check-clean:
	@set -euo pipefail; \
	if [[ -n "$$(git status --porcelain)" ]]; then \
	  if [[ "$(DRY_RUN)" == "1" ]]; then \
	    echo "WARN: git tree is dirty (dry run continuing)"; \
	    git status --short; \
	    exit 0; \
	  fi; \
	  echo "ERROR: git tree is dirty. Commit/stash changes before releasing."; \
	  git status --short; \
	  exit 1; \
	fi

.PHONY: release-check-clean-apigen
release-check-clean-apigen:
	@set -euo pipefail; \
	dirty="$$(git status --porcelain -- apigen)"; \
	if [[ -n "$$dirty" ]]; then \
	  if [[ "$(DRY_RUN)" == "1" ]]; then \
	    echo "WARN: apigen tree is dirty (dry run continuing)"; \
	    printf "%s\n" "$$dirty"; \
	    exit 0; \
	  fi; \
	  echo "ERROR: apigen tree is dirty. Commit/stash apigen changes before releasing apigen."; \
	  printf "%s\n" "$$dirty"; \
	  exit 1; \
	fi

.PHONY: release-check-clean-client
release-check-clean-client:
	@set -euo pipefail; \
	# The client bindings live in apigen/client (no separate Go module), so scope the
	# clean-tree check to that directory.
	dirty="$$(git status --porcelain -- apigen/client)"; \
	if [[ -n "$$dirty" ]]; then \
	  if [[ "$(DRY_RUN)" == "1" ]]; then \
	    echo "WARN: client tree is dirty (dry run continuing)"; \
	    printf "%s\n" "$$dirty"; \
	    exit 0; \
	  fi; \
	  echo "ERROR: client tree is dirty. Commit/stash client changes before releasing client."; \
	  printf "%s\n" "$$dirty"; \
	  exit 1; \
	fi

.PHONY: release-check-apigen-tag
release-check-apigen-tag: release-check-version
	@set -euo pipefail; \
	tag="$(APIGEN_TAG_PREFIX)/$(VERSION)"; \
	if git rev-parse "$$tag" >/dev/null 2>&1; then \
	  if [[ "$(DRY_RUN)" == "1" ]]; then \
	    echo "WARN: tag already exists locally (dry run continuing): $$tag"; \
	    exit 0; \
	  fi; \
	  echo "ERROR: tag already exists locally: $$tag"; \
	  exit 1; \
	fi

.PHONY: release-check-client-tag
release-check-client-tag: release-check-version
	@set -euo pipefail; \
	tag="$(CLIENT_TAG_PREFIX)/$(VERSION)"; \
	if git rev-parse "$$tag" >/dev/null 2>&1; then \
	  if [[ "$(DRY_RUN)" == "1" ]]; then \
	    echo "WARN: tag already exists locally (dry run continuing): $$tag"; \
	    exit 0; \
	  fi; \
	  echo "ERROR: tag already exists locally: $$tag"; \
	  exit 1; \
	fi

.PHONY: release-test-apigen
release-test-apigen:
	@set -euo pipefail; \
	if [[ "$(RUN_TESTS)" != "1" ]]; then \
	  echo "Skipping apigen tests (RUN_TESTS=$(RUN_TESTS))"; \
	  exit 0; \
	fi; \
	cd apigen; \
	CGO_ENABLED=1 GOCACHE="$(GOCACHE)" go test ./...

.PHONY: release-test-client
release-test-client:
	@set -euo pipefail; \
	if [[ "$(RUN_TESTS)" != "1" ]]; then \
	  echo "Skipping client tests (RUN_TESTS=$(RUN_TESTS))"; \
	  exit 0; \
	fi; \
	# Client bindings live in apigen/client within the root module.
	CGO_ENABLED=1 GOCACHE="$(GOCACHE)" go test ./apigen/client/...

.PHONY: release-apigen
release-apigen: release-check-clean-apigen release-check-apigen-tag release-test-apigen
	@set -euo pipefail; \
	tag="$(APIGEN_TAG_PREFIX)/$(VERSION)"; \
	if [[ "$(DRY_RUN)" == "1" ]]; then \
	  echo "[DRY RUN] git tag -a $$tag -m \"Release $$tag\""; \
	  echo "[DRY RUN] git push $(REMOTE) $$tag"; \
	  exit 0; \
	fi; \
	git tag -a "$$tag" -m "Release $$tag"; \
	git push "$(REMOTE)" "$$tag"; \
	echo "Released $$tag"

.PHONY: release-client
release-client: release-check-clean-client release-check-client-tag release-test-client
	@set -euo pipefail; \
	tag="$(CLIENT_TAG_PREFIX)/$(VERSION)"; \
	if [[ "$(DRY_RUN)" == "1" ]]; then \
	  echo "[DRY RUN] git tag -a $$tag -m \"Release $$tag\""; \
	  echo "[DRY RUN] git push $(REMOTE) $$tag"; \
	  exit 0; \
	fi; \
	git tag -a "$$tag" -m "Release $$tag"; \
	git push "$(REMOTE)" "$$tag"; \
	echo "Released $$tag"

.PHONY: build-local-auth-plugin
build-local-auth-plugin:
	cd plugins/local_auth && go build -o ../../bin/local_auth_plugin .

.PHONY: build-gen3-auth-plugin
build-gen3-auth-plugin:
	cd plugins/gen3_auth && go build -o ../../bin/gen3_auth_plugin .

.PHONY: build-plugins
build-plugins: build-local-auth-plugin build-gen3-auth-plugin

# =============================================================================
# Workflow runners
#
# The Nextflow runner image runs a Nextflow pipeline through the GA4GH TES
# executor (nf-ga4gh plugin) against a TES endpoint (typically Funnel). See
# runners/nextflow/README.md for the full environment contract.
# =============================================================================
RUNNER_NF_DIR ?= runners/nextflow
RUNNER_NF_IMAGE ?= quay.io/calypr/turbine-nextflow
RUNNER_NF_TAG ?= local
RUNNER_NF_BASE ?= nextflow/nextflow
RUNNER_NF_VERSION ?= 25.10.0
RUNNER_TEST_WORKSPACE ?= $(PWD)/.runner-test

.PHONY: runner-nextflow
runner-nextflow:
	@set -euo pipefail; \
	if ! command -v docker >/dev/null 2>&1; then \
	  echo "ERROR: docker is required for 'make runner-nextflow'."; \
	  exit 1; \
	fi; \
	echo "Building Nextflow runner image $(RUNNER_NF_IMAGE):$(RUNNER_NF_TAG) (base $(RUNNER_NF_BASE):$(RUNNER_NF_VERSION))..."; \
	docker build \
	  --build-arg BASE_IMAGE="$(RUNNER_NF_BASE)" \
	  --build-arg NEXTFLOW_VERSION="$(RUNNER_NF_VERSION)" \
	  -t "$(RUNNER_NF_IMAGE):$(RUNNER_NF_TAG)" \
	  "$(RUNNER_NF_DIR)"; \
	echo "Built $(RUNNER_NF_IMAGE):$(RUNNER_NF_TAG)"

# End-to-end test: the runner pulls a Nextflow pipeline (s3://) and its input
# file (s3://) from the local S2 S3 server, runs the checksum pipeline through
# the TES executor against local Funnel, and asserts the emitted checksums match
# the precomputed digests of the uploaded input. The image is built on demand
# (rebuild it with 'make runner-nextflow' after changing the Dockerfile/entrypoint).
.PHONY: runner-nextflow-local
runner-nextflow-local:
	@set -euo pipefail; \
	if ! docker image inspect "$(RUNNER_NF_IMAGE):$(RUNNER_NF_TAG)" >/dev/null 2>&1; then \
	  $(MAKE) runner-nextflow; \
	fi; \
	echo "Running Nextflow runner end-to-end (S3 pipeline + input) against a local Funnel TES server..."; \
	python3 test/test-runner.py \
	  --runner-image "$(RUNNER_NF_IMAGE):$(RUNNER_NF_TAG)" \
	  --workdir "$(RUNNER_TEST_WORKSPACE)" \
	  test nextflow

.PHONY: runner-nextflow-clean
runner-nextflow-clean:
	@set -euo pipefail; \
	echo "Cleaning Nextflow runner artifacts..."; \
	docker image rm "$(RUNNER_NF_IMAGE):$(RUNNER_NF_TAG)" >/dev/null 2>&1 || true; \
	rm -rf "$(RUNNER_TEST_WORKSPACE)"; \
	docker rm -f turbine-runner-nextflow-test >/dev/null 2>&1 || true; \
	echo "Cleaned runner image, test workspace, and any test container"

# =============================================================================
# Echo runner
#
# A trivial, dependency-free runner for client/API testing. It does NOT run a
# workflow engine or talk to a TES/Funnel backend: it simply echoes back the
# inputs it was handed (workflow type, engine, params, tags) to its output dir
# and exits. It is the reference "no-op executor" for exercising the request
# submission / status polling / output retrieval plumbing. See
# runners/echo/README.md for the full environment contract.
# =============================================================================
RUNNER_ECHO_DIR ?= runners/echo
RUNNER_ECHO_IMAGE ?= quay.io/calypr/turbine-echo
RUNNER_ECHO_TAG ?= local
RUNNER_ECHO_BASE ?= alpine:3.20

.PHONY: runner-echo
runner-echo:
	@set -euo pipefail; \
	if ! command -v docker >/dev/null 2>&1; then \
	  echo "ERROR: docker is required for 'make runner-echo'."; \
	  exit 1; \
	fi; \
	echo "Building echo runner image $(RUNNER_ECHO_IMAGE):$(RUNNER_ECHO_TAG) (base $(RUNNER_ECHO_BASE))..."; \
	docker build \
	   --build-arg BASE_IMAGE="$(RUNNER_ECHO_BASE)" \
	   -t "$(RUNNER_ECHO_IMAGE):$(RUNNER_ECHO_TAG)" \
	   "$(RUNNER_ECHO_DIR)"; \
	echo "Built $(RUNNER_ECHO_IMAGE):$(RUNNER_ECHO_TAG)"

.PHONY: runner-echo-local
runner-echo-local:
	@set -euo pipefail; \
	echo "Running echo runner end-to-end (direct docker run, no Funnel)..."; \
	RUNNER_IMAGE="$(RUNNER_ECHO_IMAGE):$(RUNNER_ECHO_TAG)" \
	bash "$(RUNNER_ECHO_DIR)/local-test.sh"

.PHONY: runner-echo-clean
runner-echo-clean:
	@set -euo pipefail; \
	echo "Cleaning echo runner artifacts..."; \
	docker image rm "$(RUNNER_ECHO_IMAGE):$(RUNNER_ECHO_TAG)" >/dev/null 2>&1 || true; \
	rm -rf "$(RUNNER_TEST_WORKSPACE)"; \
	echo "Cleaned echo runner image and test workspace"

# =============================================================================
# Sprocket runner
#
# A WDL 1.3 runner built FROM the official Sprocket image. It runs a workflow
# (fetched by URL at runtime) through Sprocket's TES executor against a TES
# endpoint (typically Funnel). See runners/sprocket/README.md for the full
# environment contract. Unlike the Nextflow runner, Sprocket natively executes
# every task step via its TES backend — no per-step plugin is required.
# =============================================================================
RUNNER_SPROCKET_DIR ?= runners/sprocket
RUNNER_SPROCKET_IMAGE ?= quay.io/calypr/turbine-sprocket
RUNNER_SPROCKET_TAG ?= local
RUNNER_SPROCKET_BASE ?= ghcr.io/stjude-rust-labs/sprocket
RUNNER_SPROCKET_VERSION ?= v0.31.0

.PHONY: runner-sprocket
runner-sprocket:
	@set -euo pipefail; \
	if ! command -v docker >/dev/null 2>&1; then \
	  echo "ERROR: docker is required for 'make runner-sprocket'."; \
	  exit 1; \
	fi; \
	echo "Building Sprocket runner image $(RUNNER_SPROCKET_IMAGE):$(RUNNER_SPROCKET_TAG) (base $(RUNNER_SPROCKET_BASE):$(RUNNER_SPROCKET_VERSION))..."; \
	docker build \
	  --build-arg BASE_IMAGE="$(RUNNER_SPROCKET_BASE)" \
	  --build-arg SPROCKET_VERSION="$(RUNNER_SPROCKET_VERSION)" \
	  -t "$(RUNNER_SPROCKET_IMAGE):$(RUNNER_SPROCKET_TAG)" \
	  "$(RUNNER_SPROCKET_DIR)"; \
	echo "Built $(RUNNER_SPROCKET_IMAGE):$(RUNNER_SPROCKET_TAG)"

.PHONY: runner-sprocket-clean
runner-sprocket-clean:
	@set -euo pipefail; \
	echo "Cleaning Sprocket runner artifacts..."; \
	docker image rm "$(RUNNER_SPROCKET_IMAGE):$(RUNNER_SPROCKET_TAG)" >/dev/null 2>&1 || true; \
	rm -rf "$(RUNNER_TEST_WORKSPACE)"; \
	echo "Cleaned runner image and test workspace"

# =============================================================================
# Funnel (native, non-docker)
#
# SHARED funnel launching framework, centralized in ./test so every workflow
# runner can use it. Fetch or build a Funnel TES server and run it NATIVELY
# (as a host process) so local testing of task deployment does not require
# docker-in-docker. Funnel is a Go program (module github.com/ohsu-comp-bio/funnel);
# its "local" compute driver still shells out to the host `docker` CLI to run
# step containers, which is normal host docker — not di-d.
#
#   make funnel            # ensure a funnel binary is available (default: fetch)
#   make funnel-fetch      # download a Funnel release binary
#   make funnel-build      # build Funnel from source with Go
#   make funnel-run        # start Funnel natively in the foreground (with local S3)
#   make funnel-clean      # stop local S2 and remove the working directories
#
# Local S3 (S2) backend — Funnel is connected to a local S3-compatible server
# (S2) by default so runners' `s3://` inputs/outputs work in local testing. Set
# S3_ENABLED=0 to run a pure local-storage Funnel. S2 is built from mojatter/s2
# mainline plus a local patch (test/s2-dirmarker-fix.patch, applied
# automatically) for directory-marker key support — see repo memory.
#   make s2                 # ensure an s2-server binary is available
#   make s2-ensure          # build s2-server from source (or use S2_BUILD)
#   make s2-run             # start s2-server in the foreground
#   make s2-status          # report whether the S2 S3 API port is up
#   make s2-clean           # stop a running instance and remove the working dir
#
# =============================================================================
# Shared test tooling directory (centralized funnel launching framework).
TEST_DIR ?= test
FUNNEL_VERSION ?= v0.11.14
FUNNEL_WORKDIR ?= $(PWD)/.funnel
FUNNEL_BIN ?= $(FUNNEL_WORKDIR)/bin/funnel
FUNNEL_GET ?= fetch
FUNNEL_HOST ?= 127.0.0.1
FUNNEL_HTTP_PORT ?= 8000
FUNNEL_RPC_PORT ?= 9090
FUNNEL_ALLOWED_DIRS ?= $(FUNNEL_WORKDIR)

# --- local S3 (S2) backend ---
S3_ENABLED ?= 1
S2_WORKDIR ?= $(PWD)/.s2
S2_BIN ?= $(S2_WORKDIR)/bin/s2-server
S2_PORT ?= 9000
S2_USER ?= s2user
S2_PASSWORD ?= s2pass
S2_BUCKET ?= funnel
S2_ROOT ?= $(S2_WORKDIR)/data
S2_REPO ?= https://github.com/mojatter/s2
# Pinned to a mojatter/s2 mainline commit; test/s2-dirmarker-fix.patch is
# applied on top automatically for directory-marker (trailing-slash S3 key)
# support. Override S2_REPO / S2_COMMIT to build a different ref.
S2_COMMIT ?= 1bc16db1bea752a0876659731a8f3cd65ddd1f02
S2_SRC ?= $(S2_WORKDIR)/src
S2_BUILD ?=
S3_ENDPOINT_HOST ?= 127.0.0.1

# The full Funnel/S3/S2 environment shared by the Python harness (test-runner.py)
# so funnel ensure/run/stop and its S2 subprocess agree on where the local S3
# backend lives.
FUNNEL_ENV := S3_ENABLED="$(S3_ENABLED)" \
	S2_WORKDIR="$(S2_WORKDIR)" S2_BIN="$(S2_BIN)" \
	S2_PORT="$(S2_PORT)" S2_USER="$(S2_USER)" S2_PASSWORD="$(S2_PASSWORD)" \
	S2_BUCKET="$(S2_BUCKET)" S2_ROOT="$(S2_ROOT)" S2_REPO="$(S2_REPO)" \
	S2_COMMIT="$(S2_COMMIT)" S2_SRC="$(S2_SRC)" S2_BUILD="$(S2_BUILD)" \
	S3_ENDPOINT_HOST="$(S3_ENDPOINT_HOST)"

.PHONY: funnel
funnel:
	@$(FUNNEL_ENV) \
	FUNNEL_WORKDIR="$(FUNNEL_WORKDIR)" FUNNEL_BIN="$(FUNNEL_BIN)" \
	FUNNEL_GET="$(FUNNEL_GET)" \
	python3 "$(TEST_DIR)/test-runner.py" funnel ensure

.PHONY: funnel-fetch
funnel-fetch:
	@$(FUNNEL_ENV) \
	FUNNEL_WORKDIR="$(FUNNEL_WORKDIR)" FUNNEL_BIN="$(FUNNEL_BIN)" \
	FUNNEL_COMMIT="$(FUNNEL_VERSION)" FUNNEL_GET="$(FUNNEL_GET)" \
	python3 "$(TEST_DIR)/test-runner.py" funnel ensure

.PHONY: funnel-build
funnel-build:
	@$(FUNNEL_ENV) \
	FUNNEL_WORKDIR="$(FUNNEL_WORKDIR)" FUNNEL_BIN="$(FUNNEL_BIN)" \
	FUNNEL_COMMIT="$(FUNNEL_VERSION)" FUNNEL_GET=build \
	python3 "$(TEST_DIR)/test-runner.py" funnel ensure

.PHONY: funnel-run
funnel-run:
	@$(FUNNEL_ENV) \
	FUNNEL_WORKDIR="$(FUNNEL_WORKDIR)" FUNNEL_BIN="$(FUNNEL_BIN)" \
	FUNNEL_HOST="$(FUNNEL_HOST)" FUNNEL_HTTP_PORT="$(FUNNEL_HTTP_PORT)" \
	FUNNEL_RPC_PORT="$(FUNNEL_RPC_PORT)" \
	python3 "$(TEST_DIR)/test-runner.py" funnel run

.PHONY: funnel-version
funnel-version:
	@FUNNEL_WORKDIR="$(FUNNEL_WORKDIR)" FUNNEL_BIN="$(FUNNEL_BIN)" \
	python3 "$(TEST_DIR)/test-runner.py" funnel version

.PHONY: funnel-clean
funnel-clean:
	@$(FUNNEL_ENV) \
	FUNNEL_WORKDIR="$(FUNNEL_WORKDIR)" FUNNEL_BIN="$(FUNNEL_BIN)" \
	python3 "$(TEST_DIR)/test-runner.py" funnel clean

# =============================================================================
# S2 — local S3-compatible server (standalone lifecycle)
#
# Managed by test/test-runner.py s2. Build from source at a pinned commit
# (mojatter/s2 mainline plus a local directory-marker patch) or use S2_BUILD.
# =============================================================================
.PHONY: s2
s2: s2-ensure

.PHONY: s2-ensure
s2-ensure:
	@S2_WORKDIR="$(S2_WORKDIR)" S2_BIN="$(S2_BIN)" S2_REPO="$(S2_REPO)" \
	S2_COMMIT="$(S2_COMMIT)" S2_SRC="$(S2_SRC)" S2_BUILD="$(S2_BUILD)" \
	python3 test/test-runner.py s2 ensure

.PHONY: s2-run
s2-run:
	@S2_WORKDIR="$(S2_WORKDIR)" S2_BIN="$(S2_BIN)" S2_PORT="$(S2_PORT)" \
	S2_USER="$(S2_USER)" S2_PASSWORD="$(S2_PASSWORD)" S2_BUCKET="$(S2_BUCKET)" \
	S2_ROOT="$(S2_ROOT)" S2_REPO="$(S2_REPO)" S2_COMMIT="$(S2_COMMIT)" \
	S2_SRC="$(S2_SRC)" S2_BUILD="$(S2_BUILD)" \
	python3 test/test-runner.py s2 run

.PHONY: s2-start
s2-start:
	@S2_WORKDIR="$(S2_WORKDIR)" S2_BIN="$(S2_BIN)" S2_PORT="$(S2_PORT)" \
	S2_USER="$(S2_USER)" S2_PASSWORD="$(S2_PASSWORD)" S2_BUCKET="$(S2_BUCKET)" \
	S2_ROOT="$(S2_ROOT)" S2_REPO="$(S2_REPO)" S2_COMMIT="$(S2_COMMIT)" \
	S2_SRC="$(S2_SRC)" S2_BUILD="$(S2_BUILD)" \
	python3 test/test-runner.py s2 launch

.PHONY: s2-stop
s2-stop:
	@S2_WORKDIR="$(S2_WORKDIR)" S2_BIN="$(S2_BIN)" \
	python3 test/test-runner.py s2 stop

.PHONY: s2-status
s2-status:
	@S2_WORKDIR="$(S2_WORKDIR)" S2_BIN="$(S2_BIN)" S2_PORT="$(S2_PORT)" \
	python3 test/test-runner.py s2 status

.PHONY: s2-clean
s2-clean:
	@S2_WORKDIR="$(S2_WORKDIR)" S2_BIN="$(S2_BIN)" \
	python3 test/test-runner.py s2 clean
