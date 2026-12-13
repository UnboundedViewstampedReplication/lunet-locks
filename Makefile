# Single entrypoint for every workflow. See CONVENTIONS.md.

LUAJIT_DIR ?= $(shell brew --prefix luajit 2>/dev/null || echo /usr/local)
LUAROCKS   ?= luarocks --lua-version=5.1 --lua-dir=$(LUAJIT_DIR) --tree=.rocks
CYAN       ?= .rocks/bin/cyan
TESTED     ?= .rocks/bin/tested
CERU       ?= .rocks/bin/ceru
include packaging/runtime.mk
LUNET_ROOT := .lunet/$(LUNET_VERSION)
LUNET_RUN := $(LUNET_ROOT)/lunet-run
LUNET_OS := $(shell uname -s)
LUNET_ARCH := $(shell uname -m)

ifeq ($(LUNET_OS),Darwin)
LUNET_ARCHIVE := $(LUNET_MACOS_ARCHIVE)
LUNET_SHA256 := $(LUNET_MACOS_SHA256)
else ifeq ($(LUNET_OS)-$(LUNET_ARCH),Linux-x86_64)
LUNET_ARCHIVE := $(LUNET_LINUX_AMD64_ARCHIVE)
LUNET_SHA256 := $(LUNET_LINUX_AMD64_SHA256)
else ifeq ($(LUNET_OS)-$(LUNET_ARCH),Linux-aarch64)
LUNET_ARCHIVE := $(LUNET_LINUX_ARM64_ARCHIVE)
LUNET_SHA256 := $(LUNET_LINUX_ARM64_SHA256)
else
$(error Unsupported Lunet runtime platform $(LUNET_OS)/$(LUNET_ARCH); v0.21.6 ships macOS, Linux amd64, and Linux arm64 archives; use windows/package.ps1 on Windows)
endif

LUNET_URL := https://github.com/lua-lunet/lunet/releases/download/$(LUNET_VERSION)/$(LUNET_ARCHIVE)
LUNET_ARCHIVE_PATH := $(LUNET_ROOT)/$(LUNET_ARCHIVE)
# Every tracked .tl in the tree is gate source: src, tests, tools, and
# console — one cyan check gate covers them all (`cyan build` alone does
# not reach outside its source_dir, and no .tl may sit outside a gate).
# tests/fixtures is test DATA, not source: two fixtures are deliberately
# type-broken, and their failing check output is what
# tests/teal_learning_test.tl asserts — the directory stays out of the gate.
TEAL_SOURCES = $(filter-out tests/fixtures/%,$(shell git ls-files '*.tl'))
# POSIX bin helpers carry no logic and still get the discipline: shellcheck
# plus the client-signal behavioural smoke.
SIGNAL_BIN := examples/lease-sequencer/bin
# The example crate's bench feature shape (the flight-recorder rig
# lane). The lint gate runs the example crate in BOTH shapes.
BENCH_DIR := examples/lease-sequencer
BENCH_FEATURES := flight-recorder
.PHONY: init deps build uvr-capi uvr-roundtrip check test teal-suite smoke simulation simulation-test lunet-runtime docs clean ext ext-check ext-test example-check fmt lint hooks sh-check sh-smoke docker-build docker-simulation sanity release-images build-proof package package-verify bench

init:
	@command -v mise >/dev/null 2>&1 || { echo "ERROR: mise is not on PATH. Install it from https://mise.jdx.dev and try again."; exit 1; }
	mise install
	$(MAKE) deps

deps:
	# The versions are load-bearing pins: tested 0.4.0 changed its API to
	# instance methods (the suite calls module-level `tested.test`), and
	# cerulean 1.9.1 changed the formatting rules the tree is formatted to.
	$(LUAROCKS) install cyan 0.4.1-1
	$(LUAROCKS) install tested 0.3.0-1
	$(LUAROCKS) install cerulean 1.9.0-1
	# tl (Teal) for the LuaJIT 5.1 ABI: the tooling loader and the
	# `tl check` gate over tools/lib. A 5.5-tree tl is invisible under
	# LuaJIT, so the Lua version is pinned here like everywhere else.
	@$(LUAROCKS) list tl 2>/dev/null | grep -q "^tl$$" || $(LUAROCKS) install tl
	# luasocket: the tooling's TCP client. The Debian luarocks package
	# happens to pull lua-socket system-wide; brew's does not, so the
	# project tree owns the rock and every runner resolves it locally.
	$(LUAROCKS) install luasocket

fmt:
	$(CERU) src tests tools console

lint:
	$(CERU) --check src tests tools console

hooks:
	git config core.hooksPath .githooks

build: ext
	$(CYAN) build --prune
	# Cyan's --prune deletes every non-Cyan artifact under build/, including
	# the uvr capi dylib, so it is (re)linked after the prune (no-op when
	# the static lib is already built).
	$(MAKE) uvr-capi

# The uvr C ABI cdylib for tests/integration/superblock_roundtrip_test.tl.
# The test resolves, in order: $UVR_LIB, build/libuvr.dylib, then the cargo
# target layouts under ext/. This target produces the shared library by
# having the vendored Zig store in the sibling uvr-core checkout emit it
# directly (zig build-lib -dynamic with TB's pinned Zig 0.14.1): a plain
# link from the static archive misses Zig's own support objects
# (__zig_probe_stack), so the dynamic emit IS the build. The same flags as
# the sibling zig/build.sh, which the demo also builds from. UVR_ROOT
# defaults to the sibling checkout; override it for a uvr-core tree
# elsewhere on disk. If the default Command Line Tools SDK is unusable (a
# malformed libSystem.tbd), export SDKROOT pointing at a working macOS SDK.
UVR_ROOT ?= ../uvr-core
UVR_ZIG := $(UVR_ROOT)/zig/toolchain/zig/zig
.PHONY: uvr-capi
# The capi shared library needs the sibling uvr-core checkout (CI clones
# one at the pinned rev into the default UVR_ROOT, with the TB toolchain
# tree its zig/build.sh bootstraps); a tree without it skips the build
# instead of failing it. The round-trip test resolves its own artifact and
# is picked up by the default suite walk (the file name matches tested's
# *_test.tl pattern), where it skips cleanly when no artifact loads.
uvr-capi:
	@if [ ! -x "$(UVR_ROOT)/zig/build.sh" ]; then \
		echo "uvr-capi: no uvr-core checkout at $(UVR_ROOT), skipping"; \
	else \
		$(MAKE) $(UVR_ZIG) && mkdir -p build; \
		if [ "$$(uname -s)" = "Darwin" ]; then \
			UVR_OUT=build/libuvr.dylib; \
		else \
			UVR_OUT=build/libuvr.so; \
		fi; \
		(cd "$(UVR_ROOT)" && "$(CURDIR)/$(UVR_ZIG)" build-lib -dynamic -lc \
			-O ReleaseSafe --dep stdx -Mroot=zig/root.zig \
			-Mstdx=zig/stdx/stdx.zig \
			-femit-bin="$(CURDIR)/build/$${UVR_OUT#build/}"); \
	fi

# The pinned Zig 0.14.1 toolchain, installed by the download script vendored
# (and tracked) in the sibling uvr-core checkout at zig/toolchain/. Nothing
# else is needed: the dynamic emit compiles uvr-core's own vendored zig/
# strip, and the zig store test suite is NOT run here — its tests do
# O_DIRECT file IO that docker-overlay CI runners refuse.
$(UVR_ZIG):
	(cd "$(UVR_ROOT)/zig/toolchain" && bash download.sh)

# The named lane for the superblock round-trip integration test: build the
# uvr C ABI dylib first (skipping cleanly without the sibling uvr-core
# checkout), then run the test file explicitly. Belt and braces beside the
# default suite walk, which also picks the file up — the walk covers every
# tree, this lane names the artifact dependency and runs the phases for
# real wherever the sibling checkout exists.
uvr-roundtrip: uvr-capi
	$(TESTED) tests/integration/superblock_roundtrip_test.tl

sh-check:
	shellcheck $(SIGNAL_BIN)/*.sh

sh-smoke:
	$(SIGNAL_BIN)/client-signal-smoke.sh

# The Teal suite, a prerequisite of `check` rather than a lane beside it, so
# a test file that rots turns the gate red. `LUA_PATH` carries the compiled
# production modules and the repository root, and the repository root is
# where the tooling libraries are addressed from (`tools.lib.<name>`).
# Nothing puts `tools/lib/` itself on the path: tested's Teal handler calls
# `tl.loader()`, which installs its searcher ahead of the plain-Lua one, so
# a `tools/lib/?.tl` entry would let a tooling module shadow the production
# module that shares its name.
teal-suite: build lunet-runtime
	LUNET_RUN=$(abspath $(LUNET_RUN)) LUA_PATH="$(abspath build)/?.lua;$(CURDIR)/?.tl;;" $(TESTED) tests

check: build lint ext-test teal-suite example-check example-test sh-check sh-smoke
	$(CYAN) check $(TEAL_SOURCES)

# The gate under its validation name. The suite runs once, as `check`'s
# prerequisite.
test: check

# Official, project-local Lunet runtime. Do not substitute a host installation:
# all service/smoke work must use this exact release and its adjacent `types/` docs.
lunet-runtime: $(LUNET_RUN)

$(LUNET_RUN):
	@mkdir -p $(LUNET_ROOT)
	curl --fail --location --retry 3 --output $(LUNET_ARCHIVE_PATH) $(LUNET_URL)
	@actual=$$(shasum -a 256 $(LUNET_ARCHIVE_PATH) | awk '{print $$1}'); \
		test "$$actual" = "$(LUNET_SHA256)" || { \
			echo "ERROR: $(LUNET_ARCHIVE) SHA-256 mismatch: $$actual" >&2; \
			rm -f $(LUNET_ARCHIVE_PATH); exit 1; \
		}
	tar -xzf $(LUNET_ARCHIVE_PATH) -C $(LUNET_ROOT)
	@test -x $(LUNET_RUN)

smoke: lunet-runtime
	LUNET_RUN=$(abspath $(LUNET_RUN)) CYAN=$(abspath $(CYAN)) tools/smoke.lua

# A real TCP-NDJSON three-replica failover demonstration. It uses only the
# pinned project-local runtime, never a host `lunet-run` on PATH.
SIM_DURATION ?= 30
SIM_BIN := .tmp/lease-failover-sim

$(SIM_BIN): tools/lease_failover_sim.rs
	@mkdir -p .tmp
	rustc --edition=2021 -O -o $(SIM_BIN) tools/lease_failover_sim.rs

simulation-test: tools/lease_failover_sim.rs
	rustc --edition=2021 --test -o .tmp/lease-failover-sim-test tools/lease_failover_sim.rs
	.tmp/lease-failover-sim-test

# Slow lane, deliberately outside `check`: a green run boots three real
# nodes over TCP (2.6s boot stagger) and then drives wall-clock chaos
# (kills every 3s, takeover deadlines), so the minimum green run is tens
# of seconds — the fast gate keeps only the driver's unit lane
# (`simulation-test`) as a separate target.
simulation: lunet-runtime build $(SIM_BIN)
	tools/check_stale.lua cdylib
	SIM_ROOT=$(CURDIR) LUNET_RUN=$(abspath $(LUNET_RUN)) $(SIM_BIN) --duration $(SIM_DURATION)

# The on-the-bench harness (docs/src/bench-harness.md): the
# flight-recorder rig, three forked nodes on real UDP, the force-fed
# store, and the CAS-chain oracle. The flight build wants a clean tree;
# the bench's tapes are development artefacts, not release evidence, so
# the target carries the override (the tapes stamp dirty and every
# reader annotates it). Release evidence stays the clean-commit
# softball run.
bench:
	cd $(BENCH_DIR) && FLIGHT_RECORDER_ALLOW_DIRTY=1 cargo build \
		--features "$(BENCH_FEATURES)" \
		--bin lease-sequencer --bin skaffold_bench_driver
	$(BENCH_DIR)/target/debug/skaffold_bench_driver \
		--node-bin $(abspath $(BENCH_DIR)/target/debug/lease-sequencer) \
		--run-dir $(CURDIR)/.tmp/bench-run

DOCKER_IMAGE ?= lunet-advisory-lock
DOCKER_PLATFORM ?= native
docker-build: build lunet-runtime
	@context=$$(mktemp -d "$(CURDIR)/.tmp/docker-context.XXXXXX"); \
	tools/docker_prepare_context.sh "$$context" || exit 1; \
	server=$$(docker version --format '{{.Server.Os}}/{{.Server.Arch}}'); \
	[ "$(DOCKER_PLATFORM)" = native ] || [ "$$server" = "$(DOCKER_PLATFORM)" ] || { \
		echo "ERROR: docker daemon is $$server; cross-platform builds are not supported" >&2; exit 1; \
	}; \
	docker build --platform "$$server" \
		--build-arg LUNET_LOCKS_HEAD=$$(git rev-parse HEAD) \
		-f "$$context/docker/Dockerfile" -t $(DOCKER_IMAGE) "$$context"; \
	image=$$(docker image inspect --format '{{.Os}}/{{.Architecture}}' $(DOCKER_IMAGE)); \
	[ "$$image" = "$$server" ] || { \
		echo "ERROR: built image is $$image, expected native $$server" >&2; exit 1; \
	}

# The three-container lane: builds the image, boots the genesis trio with the
# server CLI (numeric --cluster 0 + --descriptor /app/docker/cluster.jsonl,
# the shape tools/lib/smoke.tl's start() and tools/lease_failover_sim.rs boot),
# then drives the external-stable clients through the published ports.
# CI STATUS, recorded honestly: ci.yml's docker-simulation job is gated on
# `github.ref_type == 'tag'` — it runs ONLY on tagged builds and shows as
# skipped on every branch push and PR, so ordinary CI traffic never proves
# this lane. Until a tag build exercises it, the lane's proof is static:
# shellcheck on tests/docker_simulation.sh (NOTE: `make sh-check` covers only
# examples/lease-sequencer/bin/*.sh, NOT tests/), docker/cluster.jsonl parsed
# by the real cluster_config grammar, and the flags accepted by
# build/server.lua (verified locally up to the peer bind, which only exists
# inside the docker network).
docker-simulation: docker-build $(SIM_BIN)
	tools/check_stale.lua image $(DOCKER_IMAGE)
	SIM_BIN=$(abspath $(SIM_BIN)) DOCKER_IMAGE=$(DOCKER_IMAGE) DOCKER_PLATFORM=$(DOCKER_PLATFORM) SIM_DURATION=$(SIM_DURATION) tests/docker_simulation.sh

# The build-confirmation gate: MANDATORY before every cloud test run
# (see docs/src/testing-on-cloud.md and docs/src/build-and-tests.md).
# (1) The tree is clean and the work is a commit at HEAD — no run ever
# ships from a dirty tree. (2) The fastbuild sanity payload runs inside
# colima: `cargo check` for BOTH linux triples (aarch64 native + x86
# cross-built natively by rustc — there is no emulated RUN step and no
# binfmt registration anywhere), every crate, the prod and
# flight-recorder shapes, against the classic manifests-first deps
# layer cache (no BuildKit; there are no volume mounts — artifacts leave
# via `docker create` + `docker cp` when a stage produces them).
# This is a build confirmation, not a deployment and not testing:
# nothing is deployed and nothing from the image is run — the build IS
# the proof that the commit does not rely on the laptop. The verdict and
# the commit hash print last; tee them into the run dir.

sanity:
	@test -z "$$(git status --porcelain)" || { \
		echo "ERROR: the tree is dirty. Commit the work first (the gate ships HEAD, never the working tree):" >&2; \
		git status --short >&2; exit 1; \
	}; \
	docker version >/dev/null 2>&1 || { \
		echo "ERROR: docker daemon not reachable. On macOS start colima first (colima start; docker context use colima)." >&2; exit 1; \
	}; \
	env DOCKER_BUILDKIT=0 docker build \
		--build-arg LUNET_LOCKS_HEAD=$$(git rev-parse HEAD) \
		--target check -t lunet-locks:sanity \
		-f docker/Dockerfile.fastbuild . && \
	echo "SANITY: cargo check green on colima for aarch64-unknown-linux-gnu + x86_64-unknown-linux-gnu (cdylib + rig crates, prod and flight-recorder shapes; paxe-core prod and kat shapes) at commit $$(git rev-parse --short=12 HEAD). Nothing deployed, nothing run from the image — the build is the proof."

# The RELEASE dual-arch image gate (docs/src/build-and-release.md):
# both linux architecture images built from the committed tree, each
# carrying BOTH binaries (prod and flight-recorder), with the native
# cross mechanics inside the fastbuild stages: the x86 binaries are
# built natively by rustc in the aarch64 container, and the amd64 IMAGE
# is assembled COPY-only on the amd64 base image — no amd64 code ever
# runs at build time, no qemu, no emulation, no BuildKit. This replaces
# the old emulated x86 image build as the release proof; `make sanity`
# (above) remains the pre-cloud gate.
build-proof:
	tools/release_images.sh local

# The full release flow (docs/src/build-and-release.md): a clean tree at
# the tag, the gate + flight builds, the dual-arch images, and the
# ghcr.io push via gh (RELEASE_PUSH=--push or no credentials, the flow
# does everything short of the push).
TAG ?=
release-images:
	@test -n "$(TAG)" || { echo "ERROR: usage: make release-images TAG=vX.Y.Z [RELEASE_PUSH=--push]" >&2; exit 64; }; \
	tools/release_images.sh $(TAG) $(RELEASE_PUSH)

# Native extensions: one Rust crate per directory under ext/.
ext: ext-test
	cargo build --release --manifest-path ext/advisory_lock/Cargo.toml
	cargo build --release --manifest-path ext/tbio-core/Cargo.toml
	cargo build --release --manifest-path ext/paxe-core/Cargo.toml
	cargo build --release --manifest-path ext/lock_feed/Cargo.toml

ext-check:
	cargo fmt --manifest-path ext/advisory_lock/Cargo.toml -- --check
	cargo clippy --manifest-path ext/advisory_lock/Cargo.toml --all-targets -- -D warnings
	cargo fmt --manifest-path ext/tbio-core/Cargo.toml -- --check
	cargo clippy --manifest-path ext/tbio-core/Cargo.toml --all-targets -- -D warnings
	mise exec -- zig fmt --check ext/tbio-core/zig/src
	cargo fmt --manifest-path ext/paxe-core/Cargo.toml -- --check
	cargo clippy --manifest-path ext/paxe-core/Cargo.toml --all-targets -- -D warnings
	cargo fmt --manifest-path ext/lock_feed/Cargo.toml -- --check
	cargo clippy --manifest-path ext/lock_feed/Cargo.toml --all-targets -- -D warnings

# The example crate is gated like the ext crates, in BOTH its feature
# shapes: the default build and the flight-recorder bench build. The
# bench shape's flight-recorder feature trips the AOF crate's clean-commit
# guard on a development tree, so the line carries the bench target's
# override (a clean CI checkout never trips the guard).
example-check:
	cargo fmt --manifest-path $(BENCH_DIR)/Cargo.toml -- --check
	cargo clippy --manifest-path $(BENCH_DIR)/Cargo.toml --all-targets -- -D warnings
	FLIGHT_RECORDER_ALLOW_DIRTY=1 cargo clippy --manifest-path $(BENCH_DIR)/Cargo.toml --all-targets --features "$(BENCH_FEATURES)" -- -D warnings

# The example crate's tests run in the gate like every other crate's: the
# config-parse gate lives here (the descriptors are this crate's), and the
# chase-payload contract test rides the same lane. Before 2026-10-09 no
# lane ran them at all.
example-test:
	cargo test --manifest-path $(BENCH_DIR)/Cargo.toml

ext-test: ext-check
	# The advisory crate's suite runs serialized: the WAL tests' stores
	# open kernel rings, the rings lock memory, and a parallel runner's
	# Nth concurrent setup can be refused transiently on the CI runners —
	# the engine's honest open refusal, not a defect. One ring at a time
	# is the environment the contract prices; the crate's remaining
	# targets are deterministic under either threading.
	RUST_TEST_THREADS=1 cargo test --manifest-path ext/advisory_lock/Cargo.toml
	cargo test --manifest-path ext/tbio-core/Cargo.toml
	cd ext/tbio-core/zig && mise exec -- zig build test $(ZIG_TEST_FLAGS)
	cargo test --manifest-path ext/paxe-core/Cargo.toml
	cargo test --manifest-path ext/lock_feed/Cargo.toml

# The vendored checksum asserts AES hardware at comptime (vsr/checksum.zig);
# Linux arm64 CI resolves a generic CPU baseline that lacks the feature, so
# the arm64 build carries the flag explicitly — every deployment target
# carries ARMv8 AES (the runners are Ampere Altra, the cloud VMs Graviton).
ifeq ($(shell uname -m),aarch64)
ZIG_TEST_FLAGS := -Dcpu=baseline+aes
else
ZIG_TEST_FLAGS :=
endif

# Release packaging (tagged CI builds). Target keys match the CI matrix;
# the archive layout is documented in tests/package_release.sh.
PACKAGE_TARGET := $(shell if [ "$(LUNET_OS)" = Darwin ]; then echo macos; \
	elif [ "$(LUNET_OS)-$(LUNET_ARCH)" = Linux-x86_64 ]; then echo linux-amd64; \
	elif [ "$(LUNET_OS)-$(LUNET_ARCH)" = Linux-aarch64 ]; then echo linux-arm64; \
	else echo unknown; fi)
PACKAGE_ARCHIVE ?= lunet-locks-$(PACKAGE_TARGET).tar.gz

package: build
	tests/package_release.sh $(PACKAGE_TARGET) $(PACKAGE_ARCHIVE)

package-verify: lunet-runtime
	LUNET_RUN=$(abspath $(LUNET_RUN)) tests/package_verify.sh $(PACKAGE_ARCHIVE)

docs:
	docs/docs

clean:
	rm -rf build
