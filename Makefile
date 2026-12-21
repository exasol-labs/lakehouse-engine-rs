SHELL := /bin/bash

# docker-db is amd64-only, so arm64 hosts run the multi-arch Exasol Nano image instead.
HOST_ARCH := $(shell uname -m)
ifneq ($(filter arm64 aarch64,$(HOST_ARCH)),)
EXASOL_IMAGE     ?= exasol/nano:2026.2.0-nano.8
else
EXASOL_IMAGE     ?= exasol/docker-db:2025.1.16
endif
EXASOL_FLAVOR    ?= $(if $(findstring exasol/nano,$(EXASOL_IMAGE)),nano,docker-db)
# Both images' built-in SYS default; neither has a password env var.
EXASOL_SYS_PASSWORD ?= exasol

export EXASOL_IMAGE
export EXASOL_FLAVOR
export EXASOL_SYS_PASSWORD

LAKEHOUSE_ENGINE_DIR := $(abspath $(dir $(lastword $(MAKEFILE_LIST))))

# MUST match the SLC toolchain and glibc (Trixie = 2.41): the SDK fingerprint
# embeds the rustc hash, so a host-built .so is rejected by the SLC at load time.
UDF_BUILDER_IMAGE ?= rust:1.100.1-trixie

# Real-file target so E2E targets never run against a stale binary.
VS_SO   := target/release/liblakehouse_engine.so
VS_SRCS := $(shell find crates/lakehouse-engine/src crates/lakehouse-catalog/src crates/lakehouse-catalog-write/src crates/vs-expression/src -name '*.rs') \
           crates/lakehouse-engine/Cargo.toml \
           crates/lakehouse-catalog/Cargo.toml \
           crates/lakehouse-catalog-write/Cargo.toml \
           crates/vs-expression/Cargo.toml \
           Cargo.toml \
           .cargo/config.toml \
           Cargo.lock

UDF_CARGO_VOL ?= lakehouse-engine-rs-udf-cargo-registry
UDF_CARGO_GIT_VOL ?= lakehouse-engine-rs-udf-cargo-git
# Outside target/: rust-cache's cleanup empties every non-profile directory there.
UDF_TOOLS_DIR := .udf-tools

# CI's E2E jobs download the .so and set REBUILD_SO=0, so a missing or stale .so
# fails the job instead of hiding a ~15 min rebuild (#341).
REBUILD_SO ?= 1

# Runs as the host UID:GID so target/release/** is host-owned (root-owned
# artifacts break a host `cargo clean`). The registry and git volumes may hold
# root-owned content, so they are chowned to the host user first.
$(VS_SO): $(VS_SRCS)
ifeq ($(REBUILD_SO),0)
	@echo "ERROR: $@ is missing or older than its sources, and REBUILD_SO=0 forbids rebuilding it" >&2; exit 1
else
	docker run --rm -v $(UDF_CARGO_VOL):/usr/local/cargo/registry \
	  -v $(UDF_CARGO_GIT_VOL):/usr/local/cargo/git \
	  $(UDF_BUILDER_IMAGE) chown -R $(shell id -u):$(shell id -g) /usr/local/cargo/registry /usr/local/cargo/git
	docker run --rm \
	  -v $(LAKEHOUSE_ENGINE_DIR):/build/lakehouse-engine \
	  -v $(UDF_CARGO_VOL):/usr/local/cargo/registry \
	  -v $(UDF_CARGO_GIT_VOL):/usr/local/cargo/git \
	  -w /build/lakehouse-engine \
	  --user $(shell id -u):$(shell id -g) \
	  -e HOME=/tmp \
	  $(UDF_BUILDER_IMAGE) \
	  sh -c 'cargo build --release -p lakehouse-engine \
	    && cargo install cargo-exasol-udf --version "=$(SLC_VERSION)" --locked --quiet --root $(UDF_TOOLS_DIR) \
	    && PATH="$$PWD/$(UDF_TOOLS_DIR)/bin:$$PATH" cargo exasol-udf validate $@'
endif

cross-udf-build: $(VS_SO)

test:
	cargo test

# Gitignored per-checkout overrides, e.g. `LH_STACK_SLOT := 1` in a second worktree.
-include local.mk

# Slot N runs a second local stack beside slot 0: every host port shifts by 100×N, and the
# Compose project, network and /16 get their own names. Slot 0 keeps docker-compose.yml's defaults.
LH_STACK_SLOT ?= 0
ifeq ($(filter 0 1 2 3 4 5 6 7 8 9,$(LH_STACK_SLOT)),)
$(error LH_STACK_SLOT must be a digit 0-9; got '$(LH_STACK_SLOT)')
endif
lh_port = $(shell echo $$(($(1) + 100 * $(LH_STACK_SLOT))))

# bench/run.sh overrides EXASOL_HOST to target a remote cluster.
EXASOL_HOST        ?= localhost
LH_EXASOL_PORT     ?= $(call lh_port,28563)
LH_BUCKETFS_PORT   ?= $(call lh_port,22581)
LH_SEAWEEDFS_PORT  ?= $(call lh_port,19000)
LH_REST_PORT       ?= $(call lh_port,18181)
LH_KEYCLOAK_PORT   ?= $(call lh_port,28080)
LH_LAKEKEEPER_PORT ?= $(call lh_port,28181)
LH_UNITY_PORT      ?= $(call lh_port,18080)
LH_OPA_PORT        ?= $(call lh_port,28191)
LH_SUBNET_PREFIX   ?= 10.$(shell echo $$((84 + $(LH_STACK_SLOT))))
ifneq ($(LH_STACK_SLOT),0)
LH_NETWORK           ?= lakehouse-engine-$(LH_STACK_SLOT)
COMPOSE_PROJECT_NAME ?= lakehouse-engine-$(LH_STACK_SLOT)
export LH_NETWORK
export COMPOSE_PROJECT_NAME
endif

export LH_EXASOL_PORT
export LH_BUCKETFS_PORT
export LH_SEAWEEDFS_PORT
export LH_REST_PORT
export LH_KEYCLOAK_PORT
export LH_LAKEKEEPER_PORT
export LH_UNITY_PORT
export LH_OPA_PORT
export LH_SUBNET_PREFIX

# The stack slot's settings as shell exports, for a script that runs Compose or a test binary
# outside make: `eval "$$(make -s print-stack-env)"`.
print-stack-env:
	@env | grep -E '^(LH_[A-Z_]+|COMPOSE_PROJECT_NAME)=' | sed 's/^/export /'

# No test-e2e* target starts its stack, so CI can compile the suite between
# `<stack>-start` and `<stack>-wait` while Exasol boots.
E2E_STACKS := e2e lakekeeper azure unity glue

# No stack or action name holds a hyphen, so a target splits into the script's two arguments.
E2E_STACK_TARGETS := $(foreach s,$(E2E_STACKS),$(addprefix $(s)-,start wait up logs down))
$(E2E_STACK_TARGETS):
	./scripts/e2e-stack.sh $(subst -, ,$@)

# `E2E_CARGO_FLAGS=--no-run` compiles a suite without running it, so CI builds it while Exasol boots.
E2E_CARGO_FLAGS ?=
# Arguments for the test binary, such as name filters or `--exact`, to run only the affected tests:
# `make test-e2e-lakekeeper E2E_TEST_ARGS='opa::supported_row_filter opa::an_unsupported'`.
E2E_TEST_ARGS ?=

# E2E suites FAIL (not skip) when their stack is unavailable, and run serially
# because all tests share one VS. `--workspace` keeps dependency features identical to the
# plain workspace build, so a suite compiles only lakehouse-e2e; `-p lakehouse-e2e` rebuilds deps.
# Requires: make e2e-up
test-e2e: cross-udf-build
	cargo test --workspace --features lakehouse-e2e/exasol-e2e --test e2e_local $(E2E_CARGO_FLAGS) -- --test-threads=1 $(E2E_TEST_ARGS)

# Requires: make lakekeeper-up
test-e2e-lakekeeper: cross-udf-build
	cargo test --workspace --features lakehouse-e2e/lakekeeper-e2e --test e2e_lakekeeper_test $(E2E_CARGO_FLAGS) -- --test-threads=1 $(E2E_TEST_ARGS)

# Requires: make azure-up, plus real Azure Blob Storage credentials from ./test.env or the environment.
# Sourcing and cargo MUST stay on one recipe line: each line runs in its own shell.
test-e2e-azure: cross-udf-build
	if [ -f ./test.env ]; then set -a; . ./test.env; set +a; fi; cargo test --workspace --features lakehouse-e2e/azure-e2e --test e2e_azure_test $(E2E_CARGO_FLAGS) -- --test-threads=1 $(E2E_TEST_ARGS)

# Requires: make glue-up, plus a real AWS Glue Data Catalog and S3 fixture bucket
# (GLUE_* in ./test.env or the environment).
# Sourcing and cargo MUST stay on one recipe line: each line runs in its own shell.
test-e2e-glue: cross-udf-build
	if [ -f ./test.env ]; then set -a; . ./test.env; set +a; fi; cargo test --workspace --features lakehouse-e2e/glue-e2e --test e2e_glue_test $(E2E_CARGO_FLAGS) -- --test-threads=1 $(E2E_TEST_ARGS)

# Manual equivalent of the E2E harness's in-process `setup_e2e` SLC install.
# Set BUCKETFS_WRITE_PASS to skip extracting it from EXAConf via docker exec.
SLC_VERSION ?= $(shell sed -n 's/^exasol-udf-sdk[[:space:]]*=.*version[[:space:]]*=[[:space:]]*"\([^"]*\)".*/\1/p' Cargo.toml)
ARCH ?= $(HOST_ARCH)
ARCH_NORMALIZED := $(if $(filter arm64,$(ARCH)),aarch64,$(ARCH))
ifeq ($(ARCH_NORMALIZED),x86_64)
SLC_ARCH_SUFFIX :=
else ifeq ($(ARCH_NORMALIZED),aarch64)
SLC_ARCH_SUFFIX := -aarch64
else
$(error ARCH must be 'x86_64' or 'aarch64'; got '$(ARCH)')
endif
SLC_RELEASE_URL ?= https://github.com/exasol-labs/language-container-rs/releases/download/v$(SLC_VERSION)/lc-rust-$(SLC_VERSION)$(SLC_ARCH_SUFFIX).tar.gz
# The Compose project, and so the container name, varies by checkout; the SQL port does not.
EXASOL_CONTAINER ?= $(shell docker ps --filter label=com.docker.compose.service=exasol --filter publish=$(LH_EXASOL_PORT) --format '{{.Names}}' | head -1)
# Nano has no BucketFS HTTP endpoint: it serves each bucket from a directory, and `docker cp`
# creates no missing parent, so uploads stage their whole directory tree.
NANO_BUCKETFS_ROOT := /exa/bucketfs/bfsdefault

# Single owner of the SLC version expression; bench/run.sh consumes it.
print-slc-version:
	@echo $(SLC_VERSION)

install-slc:
	@echo "=== install-slc: downloading SLC rootfs lc-rust-$(SLC_VERSION)$(SLC_ARCH_SUFFIX).tar.gz ==="
	curl -fsSL "$(SLC_RELEASE_URL)" -o /tmp/lakehouse-rustslc.tar.gz
	@test -s /tmp/lakehouse-rustslc.tar.gz || (echo "ERROR: SLC tarball not downloaded"; exit 1)
ifeq ($(EXASOL_FLAVOR),nano)
	@echo "=== install-slc: unpacking SLC into Nano's BucketFS directory ==="
	rm -rf /tmp/lakehouse-bfs-stage && mkdir -p /tmp/lakehouse-bfs-stage/default/slc/lakehouse-rustslc
	docker cp /tmp/lakehouse-bfs-stage/. $(EXASOL_CONTAINER):$(NANO_BUCKETFS_ROOT)/
	docker cp - $(EXASOL_CONTAINER):$(NANO_BUCKETFS_ROOT)/default/slc/lakehouse-rustslc < /tmp/lakehouse-rustslc.tar.gz
else
	@echo "=== install-slc: extracting BucketFS write password ==="
	$(eval BFSPASS := $(shell \
	  if [ -n "$$BUCKETFS_WRITE_PASS" ]; then \
	    echo "$$BUCKETFS_WRITE_PASS"; \
	  else \
	    docker exec $(EXASOL_CONTAINER) bash -c \
	      "awk '/\[\[Bucket.*default\]\]/{f=1} f&&/WritePasswd/{print \$$3;exit}' \
	       /exa/etc/EXAConf | base64 -d" 2>/dev/null; \
	  fi))
	@test -n "$(BFSPASS)" || (echo "ERROR: could not extract BucketFS write password"; exit 1)
	@echo "=== install-slc: uploading SLC to BucketFS ==="
	curl -sf -u "w:$(BFSPASS)" \
	    -T /tmp/lakehouse-rustslc.tar.gz \
	    "https://$(EXASOL_HOST):$(LH_BUCKETFS_PORT)/default/slc/lakehouse-rustslc.tar.gz" \
	    --insecure
endif
	@echo "=== install-slc: registering RUST language alias (clean replace) ==="
	@set -e; \
	CURRENT=$$(exapump sql \
	  "SELECT SYSTEM_VALUE FROM EXA_PARAMETERS WHERE PARAMETER_NAME='SCRIPT_LANGUAGES'" \
	  -d "exasol://sys:$(EXASOL_SYS_PASSWORD)@$(EXASOL_HOST):$(LH_EXASOL_PORT)?validateservercertificate=0" \
	  2>&1 | grep -v '^\[' | grep -v '^SYSTEM_VALUE' | grep -v '^[0-9]' | grep -v '^$$' | grep -v 'Error' | head -1); \
	RUST_DEF="RUST=localzmq+protobuf:///bfsdefault/default/slc/lakehouse-rustslc?lang=rust#buckets/bfsdefault/default/slc/lakehouse-rustslc/exaudf/exaudfclient"; \
	NEW=$$(echo "$$CURRENT $$RUST_DEF" | awk '{sep=""; for(i=1;i<=NF;i++){if($$i ~ /^RUST=/ && i<NF) continue; printf "%s%s",sep,$$i; sep=" "}}'); \
	echo "Setting SCRIPT_LANGUAGES = $$NEW"; \
	exapump sql \
	  "ALTER SYSTEM SET SCRIPT_LANGUAGES = '$$NEW'" \
	  -d "exasol://sys:$(EXASOL_SYS_PASSWORD)@$(EXASOL_HOST):$(LH_EXASOL_PORT)?validateservercertificate=0"
	@echo "=== install-slc: done ==="

# Referenced from the CREATE SCRIPT body via %udf_object.
SO_BUCKETFS_PATH := /default/udf/liblakehouse_engine.so

bucketfs-upload-so: $(VS_SO)
ifeq ($(EXASOL_FLAVOR),nano)
	@echo "=== bucketfs-upload-so: copying liblakehouse_engine.so into Nano's BucketFS directory ==="
	rm -rf /tmp/lakehouse-bfs-stage && mkdir -p /tmp/lakehouse-bfs-stage$(dir $(SO_BUCKETFS_PATH))
	cp $(VS_SO) /tmp/lakehouse-bfs-stage$(SO_BUCKETFS_PATH)
	docker cp /tmp/lakehouse-bfs-stage/. $(EXASOL_CONTAINER):$(NANO_BUCKETFS_ROOT)/
else
	@echo "=== bucketfs-upload-so: extracting BucketFS write password ==="
	$(eval BFSPASS := $(shell \
	  if [ -n "$$BUCKETFS_WRITE_PASS" ]; then \
	    echo "$$BUCKETFS_WRITE_PASS"; \
	  else \
	    docker exec $(EXASOL_CONTAINER) bash -c \
	      "awk '/\[\[Bucket.*default\]\]/{f=1} f&&/WritePasswd/{print \$$3;exit}' \
	       /exa/etc/EXAConf | base64 -d" 2>/dev/null; \
	  fi))
	@test -n "$(BFSPASS)" || (echo "ERROR: could not extract BucketFS write password"; exit 1)
	@echo "=== bucketfs-upload-so: uploading liblakehouse_engine.so ==="
	curl -sf -u "w:$(BFSPASS)" \
	    -T $(VS_SO) \
	    "https://$(EXASOL_HOST):$(LH_BUCKETFS_PORT)$(SO_BUCKETFS_PATH)" \
	    --insecure
endif
	@echo "=== bucketfs-upload-so: done ==="

fmt:
	cargo fmt

# CI's lint job runs `make fmt-check lint`, so these recipes are the lint gate.
fmt-check:
	cargo fmt --all -- --check

# `--all-features` reaches the E2E targets, which `required-features` hides otherwise. It also
# enables vs-expression's `test-support`, which only adds the test builders to its library.
lint:
	cargo clippy --workspace --all-targets --all-features -- -D warnings

# MUST stay flag-identical to the `cargo llvm-cov` step in ci.yml's unit-tests
# job, which is the authority. Not a prerequisite of `test`: llvm-cov relinks
# every target and link time dominates this workspace.
# Prereqs: cargo install cargo-llvm-cov --version 0.8.7; rustup component add llvm-tools-preview
coverage:
	cargo llvm-cov --workspace --lcov --output-path lcov-unit.info

# Bash 3.2 is the floor install.sh promises (stock macOS). The image keeps bash in
# /usr/local/bin, so link /bin/bash for the suite's nested `make` (SHELL := /bin/bash).
INSTALL_TEST_BASH_IMAGE ?= bash:3.2.57

test-install:
	docker run --rm -v "$(CURDIR):/w" -w /w $(INSTALL_TEST_BASH_IMAGE) \
	  sh -c 'ln -sf /usr/local/bin/bash /bin/bash && apk add --no-cache -q jq make python3 && bash deploy/scripts/tests/install.test.sh'

lint-install:
	@command -v shellcheck >/dev/null 2>&1 \
	  && shellcheck -s bash deploy/scripts/install.sh deploy/scripts/tests/install.test.sh \
	  || echo "shellcheck not installed locally — skipping (CI enforces it)"

lint-lakekeeper-scripts:
	@if command -v shellcheck >/dev/null 2>&1; then \
	  shellcheck -s bash deploy/scripts/lakekeeper-provision.sh deploy/scripts/lakekeeper-up.sh \
	       deploy/scripts/lakekeeper-down.sh; \
	else \
	  echo "shellcheck not installed locally — skipping (no CI job runs it for these scripts)"; \
	fi

# Reads a gitignored bench/.env (see bench/.env.example); a stray one silently
# targets a remote cluster.
bench: cross-udf-build
	./bench/run.sh

# Requires: make unity-up
test-e2e-unity: cross-udf-build
	cargo test --workspace --features lakehouse-e2e/unity-e2e --test e2e_unity_test $(E2E_CARGO_FLAGS) -- --test-threads=1 $(E2E_TEST_ARGS)

.PHONY: cross-udf-build print-stack-env test test-e2etest-e2e-lakekeeper test-e2e-azure test-e2e-glue install-slc print-slc-version bucketfs-upload-so fmt fmt-check lint coverage bench test-install lint-install test-e2e-unity lint-lakekeeper-scripts \
	$(E2E_STACK_TARGETS)
