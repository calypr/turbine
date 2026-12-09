SHELL := /bin/bash
.DEFAULT_GOAL := build
OAPI_CODEGEN ?= go run github.com/oapi-codegen/oapi-codegen/v2/cmd/oapi-codegen@v2.8.0
REDOCLY_IMAGE ?= redocly/cli@sha256:7c66f62d9416d49a348f50abfe573328a679ab725d5d64187bc8a0c61bc24f67
CODEGEN_CONFIG_DIR ?= api/wes/codegen
WES_SCHEMA_DIR := api/wes/workflow-execution-service-schemas
WES_SCHEMA_FILE := openapi/workflow_execution_service.openapi.yaml
AUTO_INIT_SUBMODULE ?= 0

GOCACHE ?= $(PWD)/.gocache
GOLANGCI_LINT ?= golangci-lint
ACTIONLINT ?= go run github.com/rhysd/actionlint/cmd/actionlint@v1.7.12
GOVULNCHECK ?= go run golang.org/x/vuln/cmd/govulncheck@v1.10.0
REMOTE ?= origin
VERSION ?=
DRY_RUN ?= 0
RUN_TESTS ?= 1
APIGEN_TAG_PREFIX ?= apigen
CLIENT_TAG_PREFIX ?= client

OAPI_WES_FIBER_CONFIG ?= $(CODEGEN_CONFIG_DIR)/oapi-wes.yaml
CLIENT_OAPI_WES_CONFIG ?= $(CODEGEN_CONFIG_DIR)/client-oapi-wes.yaml

.PHONY: build
build:
	CGO_ENABLED=1 GOCACHE="$(GOCACHE)" go build -o turbine .

.PHONY: install
install:
	@CGO_ENABLED=1 GOCACHE="$(GOCACHE)" go install ./...

.PHONY: init-schemas
init-schemas:
	git submodule update --init --depth 1 -- "$(WES_SCHEMA_DIR)"

$(WES_SCHEMA_DIR)/$(WES_SCHEMA_FILE):
	@if [[ "$(AUTO_INIT_SUBMODULE)" != 1 ]]; then \
	  echo "WES schema submodule is missing. Run make init-schemas." >&2; \
	  exit 1; \
	fi
	@$(MAKE) init-schemas

.PHONY: gen gen-client gen-server gen-wes-check
gen-client: WES_BINDINGS := client
gen-server: WES_BINDINGS := server
gen gen-wes-check: WES_BINDINGS := client server
gen gen-client gen-server gen-wes-check: $(WES_SCHEMA_DIR)/$(WES_SCHEMA_FILE)
	@set -euo pipefail; \
	schema=$$(docker run --rm -v "$(CURDIR)/$(WES_SCHEMA_DIR):/schema:ro" "$(REDOCLY_IMAGE)" \
	  bundle "/schema/$(WES_SCHEMA_FILE)" --ext yaml); \
	mkdir -p .tmp; \
	tmp=$$(mktemp -d "$(CURDIR)/.tmp/wes.XXXXXX"); \
	trap 'rm -rf "$$tmp"' EXIT; \
	for kind in $(WES_BINDINGS); do \
	  case "$$kind" in \
	    client) config="$(CLIENT_OAPI_WES_CONFIG)" ;; \
	    server) config="$(OAPI_WES_FIBER_CONFIG)" ;; \
	  esac; \
	  printf '%s\n' "$$schema" | $(OAPI_CODEGEN) -config "$$config" /dev/stdin > "$$tmp/$$kind.gen.go"; \
	done; \
	for kind in $(WES_BINDINGS); do \
	  output="pkg/$$kind/generated/wes/wes.gen.go"; \
	  if [[ "$@" == gen-wes-check ]]; then \
	    if ! git ls-files --error-unmatch -- "$$output" >/dev/null || ! cmp -s "$$output" "$$tmp/$$kind.gen.go"; then \
	      echo "$$output must be tracked and match the pinned WES schema. Run make gen-$$kind and commit the result." >&2; \
	      exit 1; \
	    fi; \
	  else \
	    mkdir -p "$$(dirname "$$output")"; \
	    mv "$$tmp/$$kind.gen.go" "$$output"; \
	  fi; \
	done

.PHONY: gen-ent gen-ent-check
gen-ent:
	@set -e; echo "Regenerating the ent client for the Postgres schema..."; \
	go generate ./pkg/storage/postgres; \
	echo "Generated the ent client into ./pkg/storage/postgres/generated/ent (schema: pkg/storage/postgres/schema)"; \
	echo "Note: schema changes also need a goose migration in pkg/storage/postgres/migrations - ent's auto-migration is not used.";

gen-ent-check: gen-ent
	@set -e; \
	changed=$$(git diff --name-status -- go.mod go.sum pkg/storage/postgres/generated/ent); \
	untracked=$$(git ls-files --others --exclude-standard -- pkg/storage/postgres/generated/ent); \
	if [[ -n "$$changed" || -n "$$untracked" ]]; then \
	  echo "Ent generation changed the following files. Run make gen-ent and include its output."; \
	  printf "%s\n" "$$changed" "$$untracked"; \
	  exit 1; \
	fi

.PHONY: fmt
fmt:
	gofmt -l -w .

.PHONY: fmt-check
fmt-check:
	@set -eo pipefail; \
	files=$$(git ls-files -z --cached --others --exclude-standard -- '*.go' | xargs -0 gofmt -l); \
	if [[ -n "$$files" ]]; then \
	  echo "Files not formatted with gofmt:"; \
	  printf "%s\n" "$$files"; \
	  exit 1; \
	fi

.PHONY: lint lint-contracts lint-s2-pin lint-workflows vulncheck
lint: fmt-check
	CGO_ENABLED=1 GOCACHE="$(GOCACHE)" $(GOLANGCI_LINT) run ./...

lint-contracts: gen-wes-check gen-ent-check lint-s2-pin

lint-s2-pin:
	python3 test/lint-s2-pin.py

lint-workflows:
	GOCACHE="$(GOCACHE)" $(ACTIONLINT)

vulncheck:
	CGO_ENABLED=1 GOCACHE="$(GOCACHE)" $(GOVULNCHECK) ./...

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
	@set -euo pipefail; \
	PKGS=$$(CGO_ENABLED=1 GOCACHE="$(GOCACHE)" go list ./... | grep -v '/cmd/server$$'); \
	CGO_ENABLED=1 GOCACHE="$(GOCACHE)" go test -v -count=1 $$PKGS

.PHONY: coverage
coverage:
	CGO_ENABLED=1 GOCACHE="$(GOCACHE)" go test -cover ./...

.PHONY: serve
serve:
	CGO_ENABLED=1 GOCACHE="$(GOCACHE)" go run . serve $(ARGS)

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
	dirty="$$(git status --porcelain -- api/wes pkg/client/generated/wes pkg/server/generated/wes)"; \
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
	dirty="$$(git status --porcelain -- pkg/client/generated/wes)"; \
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
	CGO_ENABLED=1 GOCACHE="$(GOCACHE)" go test ./pkg/client/generated/wes ./pkg/server/generated/wes

.PHONY: release-test-client
release-test-client:
	@set -euo pipefail; \
	if [[ "$(RUN_TESTS)" != "1" ]]; then \
	  echo "Skipping client tests (RUN_TESTS=$(RUN_TESTS))"; \
	  exit 0; \
	fi; \
	CGO_ENABLED=1 GOCACHE="$(GOCACHE)" go test ./pkg/client/generated/wes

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

# =============================================================================
# Workflow runners
#
# The Nextflow runner image runs a Nextflow pipeline through the GA4GH TES
# executor (nf-ga4gh plugin) against a TES endpoint (typically Funnel). See
# runner_images/nextflow/README.md for the full environment contract.
# =============================================================================
RUNNER_NF_DIR ?= runner_images/nextflow
RUNNER_NF_IMAGE ?= quay.io/calypr/turbine-nextflow
RUNNER_NF_TAG ?= local
RUNNER_NF_BASE ?= nextflow/nextflow
RUNNER_NF_VERSION ?= 26.10.7
# Nextflow docker is currently only built on amd64.
RUNNER_NF_ARCH ?= linux/amd64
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
	  --platform "$(RUNNER_NF_ARCH)" \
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
	  test nextflow-checksum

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
# runner_images/echo/README.md for the full environment contract.
# =============================================================================
RUNNER_ECHO_DIR ?= runner_images/echo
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
# endpoint (typically Funnel). See runner_images/sprocket/README.md for the full
# environment contract. Unlike the Nextflow runner, Sprocket natively executes
# every task step via its TES backend — no per-step plugin is required.
# =============================================================================
RUNNER_SPROCKET_DIR ?= runner_images/sprocket
RUNNER_SPROCKET_IMAGE ?= quay.io/calypr/turbine-sprocket
RUNNER_SPROCKET_TAG ?= local
RUNNER_SPROCKET_BASE ?= ghcr.io/stjude-rust-labs/sprocket
RUNNER_SPROCKET_VERSION ?= v0.34.1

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
# Toil runner
#
# A CWL runner built FROM a python:3.12 base with Toil 9 + the TES batch system
# plugin (toil-batch-system-tes). It runs a CWL workflow (fetched by URL at
# runtime) through `toil-cwl-runner --batchSystem tes` against a TES endpoint
# (typically Funnel). See runner_images/toil/README.md for the full environment
# contract. Unlike Nextflow/Sprocket, the Toil runner image name is baked into
# the image (TOIL_APPLIANCE_SELF) so Funnel runs the nested step workers from a
# local image — the build tag MUST match that name.
# =============================================================================
RUNNER_TOIL_DIR ?= runner_images/toil
RUNNER_TOIL_IMAGE ?= quay.io/calypr/turbine-toil
RUNNER_TOIL_TAG ?= local
RUNNER_TOIL_BASE ?= python:3.12-slim

.PHONY: runner-toil
runner-toil:
	@set -euo pipefail; \
	if ! command -v docker >/dev/null 2>&1; then \
	  echo "ERROR: docker is required for 'make runner-toil'."; \
	  exit 1; \
	fi; \
	echo "Building Toil runner image $(RUNNER_TOIL_IMAGE):$(RUNNER_TOIL_TAG) (base $(RUNNER_TOIL_BASE))..."; \
	docker build \
	  --build-arg BASE_IMAGE="$(RUNNER_TOIL_BASE)" \
	  --build-arg TOIL_IMAGE="$(RUNNER_TOIL_IMAGE):$(RUNNER_TOIL_TAG)" \
	  -t "$(RUNNER_TOIL_IMAGE):$(RUNNER_TOIL_TAG)" \
	  "$(RUNNER_TOIL_DIR)"; \
	echo "Built $(RUNNER_TOIL_IMAGE):$(RUNNER_TOIL_TAG)"

# End-to-end test: the runner runs a CWL hello-world through `toil-cwl-runner
# --batchSystem tes` against a local Funnel TES server and asserts the emitted
# output. The image is built on demand (rebuild it with 'make runner-toil'
# after changing the Dockerfile/entrypoint).
.PHONY: runner-toil-local
runner-toil-local:
	@set -euo pipefail; \
	if ! docker image inspect "$(RUNNER_TOIL_IMAGE):$(RUNNER_TOIL_TAG)" >/dev/null 2>&1; then \
	  $(MAKE) runner-toil; \
	fi; \
	echo "Running Toil runner end-to-end (CWL hello-world via TES) against a local Funnel TES server..."; \
	TURBINE_TOIL_RUNNER_IMAGE="$(RUNNER_TOIL_IMAGE):$(RUNNER_TOIL_TAG)" python3 test/test-runner.py \
	  --workdir "$(RUNNER_TEST_WORKSPACE)" \
	  test toil-helloworld

.PHONY: runner-toil-clean
runner-toil-clean:
	@set -euo pipefail; \
	echo "Cleaning Toil runner artifacts..."; \
	docker image rm "$(RUNNER_TOIL_IMAGE):$(RUNNER_TOIL_TAG)" >/dev/null 2>&1 || true; \
	rm -rf "$(RUNNER_TEST_WORKSPACE)"; \
	docker rm -f turbine-runner-toil-test >/dev/null 2>&1 || true; \
	echo "Cleaned runner image, test workspace, and any test container"

runner-images: runner-echo runner-sprocket runner-nextflow runner-toil
