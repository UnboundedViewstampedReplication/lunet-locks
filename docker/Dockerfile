# Plain multi-stage Docker build, intentionally compatible with Colima's legacy
# builder: it uses no BuildKit-only mounts, secrets, or cache directives.
# `tools/docker_prepare_context.sh` vendors the transitive dependency sources
# carries the diagnosis kit: the NTP/capture/RTT
# tooling packages and the demo crate's binaries from the kit stage.
ARG LUNET_LOCKS_HEAD=unknown

# The AOF stage: the vendored TigerBeetle AOF (the submodule's zig/ tree,
# vendored into the context by the prep script) compiled inside the image by
# the pinned Zig 0.14.1 toolchain (the repo's mise.toml pin, downloaded with
# its official SHA-256 verified) — the same invocation the AOF crate's own
# build script runs (ReleaseSafe, an explicit triple never "native", the
# AES-asserting cpu baseline). The triple and cpu map from the BUILD
# architecture the same way the build script maps them from the cargo
# target (x86_64 carries avx too), so one Dockerfile builds both the amd64
# and arm64 images. The artifact lands at /out — the layout the stages
# below COPY from.
FROM debian:trixie-slim AS aof

# Refuse contexts whose dependency vendoring or source assembly did not finish.
COPY .context-ready /tmp/lunet-context-ready
RUN test "$(cat /tmp/lunet-context-ready)" = ready

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl xz-utils \
    && rm -rf /var/lib/apt/lists/* \
    && case "$(dpkg --print-architecture)" in \
        amd64) zig_archive=zig-x86_64-linux-0.14.1.tar.xz; \
            zig_sha256=24aeeec8af16c381934a6cd7d95c807a8cb2cf7df9fa40d359aa884195c4716c ;; \
        arm64) zig_archive=zig-aarch64-linux-0.14.1.tar.xz; \
            zig_sha256=f7a654acc967864f7a050ddacfaa778c7504a0eca8d2b678839c21eea47c992b ;; \
        *) echo "unsupported Linux architecture: $(dpkg --print-architecture)" >&2; exit 1 ;; \
    esac \
    && mkdir -p /opt/zig \
    && curl --fail --location --retry 3 \
        "https://ziglang.org/download/0.14.1/${zig_archive}" --output /tmp/zig.tar.xz \
    && echo "${zig_sha256}  /tmp/zig.tar.xz" | sha256sum -c - \
    && tar -xJf /tmp/zig.tar.xz -C /opt/zig --strip-components=1 \
    && rm -f /tmp/zig.tar.xz

WORKDIR /app/ext/lunet-locks-aof/zig
COPY ext/lunet-locks-aof/zig .
RUN case "$(dpkg --print-architecture)" in \
        amd64) zig_target=x86_64-linux-gnu; zig_cpu=baseline+aes+avx ;; \
        arm64) zig_target=aarch64-linux-gnu; zig_cpu=baseline+aes ;; \
        *) echo "unsupported Linux architecture: $(dpkg --print-architecture)" >&2; exit 1 ;; \
    esac \
    && /opt/zig/zig build -Doptimize=ReleaseSafe \
        -Dtarget="$zig_target" -Dcpu="$zig_cpu" --prefix /out \
    && test -f /out/lib/libtbio.so \
    && test -f /out/lib/libtbio.a

FROM rust:1.96-slim AS native-base

ARG APT_REFRESH=off

RUN apt-get update \
    && if [ "$APT_REFRESH" != off ]; then apt-get upgrade -y; fi \
    && apt-get install -y --no-install-recommends ca-certificates curl make \
    && rm -rf /var/lib/apt/lists/*

# paxe-core's static link input: the same static libsodium the CI lane
# builds (the pinned 1.0.22, the ARM64 AES-256-GCM floor), installed to
# /usr/local and named to the paxe build script by the env var both build
# stages below carry — the image has no pkg-config sodium for the
# script's fallback to find.
RUN curl --fail --location --retry 3 \
        "https://github.com/jedisct1/libsodium/releases/download/1.0.22-RELEASE/libsodium-1.0.22.tar.gz" \
        --output /tmp/libsodium.tar.gz \
    && echo "adbdd8f16149e81ac6078a03aca6fc03b592b89ef7b5ed83841c086191be3349  /tmp/libsodium.tar.gz" | sha256sum -c - \
    && tar -xzf /tmp/libsodium.tar.gz -C /tmp \
    && cd /tmp/libsodium-1.0.22 \
    && ./configure --disable-shared --enable-static --prefix=/usr/local \
    && make -j"$(nproc)" \
    && make install \
    && test -f /usr/local/lib/libsodium.a \
    && rm -rf /tmp/libsodium.tar.gz /tmp/libsodium-1.0.22

FROM native-base AS native-deps

COPY --from=aof /out /opt/aof
ENV TBIO_LIB_DIR=/opt/aof/lib
ENV PAXE_SODIUM_LIB_DIR=/usr/local/lib

WORKDIR /app
COPY .cargo/config.toml /usr/local/cargo/config.toml
COPY vendor /app/vendor
COPY ext/lunet-locks-aof/Cargo.toml ext/lunet-locks-aof/build.rs /app/ext/lunet-locks-aof/
COPY ext/lunet-locks-aof/src /app/ext/lunet-locks-aof/src
COPY ext/advisory_lock/Cargo.toml ext/advisory_lock/Cargo.lock /app/ext/advisory_lock/

FROM native-deps AS native

WORKDIR /app
COPY ext/lunet-locks-aof /app/ext/lunet-locks-aof
COPY ext/advisory_lock /app/ext/advisory_lock
RUN cargo clean --release --manifest-path /app/ext/advisory_lock/Cargo.toml \
        --package uvrr-core \
    && cargo build --release --locked --manifest-path /app/ext/advisory_lock/Cargo.toml

# The diagnosis-kit stage: the demo crate's binaries (the lease-sequencer
# node, the lease-client control client, the lease-load traffic generator)
# and the std-only rtt_probe. The demo crate needs let-chains (rustc 1.88+),
# so this stage pins its own rust above the cdylib stage's 1.85 and vendors
# from the demo crate's own Cargo.lock. It consumes the same AOF artifact
# (built by the image's own aof stage from the submodule) as the native
# adapter stage, and rides the same base: the static sodium the paxe link
# needs is in it.
FROM native-base AS demo

ARG LUNET_LOCKS_HEAD=unknown
COPY --from=aof /out /opt/aof
ENV TBIO_LIB_DIR=/opt/aof/lib
ENV PAXE_SODIUM_LIB_DIR=/usr/local/lib
ENV LUNET_LOCKS_HEAD=${LUNET_LOCKS_HEAD}

WORKDIR /app
COPY .cargo/config-demo.toml /usr/local/cargo/config.toml
COPY vendor-demo /app/vendor-demo
COPY ext/lunet-locks-aof /app/ext/lunet-locks-aof
COPY ext/advisory_lock /app/ext/advisory_lock
COPY examples/lease-sequencer /app/examples/lease-sequencer
COPY tools/rtt_probe.rs /app/tools/rtt_probe.rs
RUN cargo build --release --locked --manifest-path /app/examples/lease-sequencer/Cargo.toml \
    && rustc --edition=2021 -O \
        -o /app/examples/lease-sequencer/target/release/rtt_probe \
        /app/tools/rtt_probe.rs

FROM debian:trixie-slim

ARG LUNET_VERSION=v0.21.6
WORKDIR /app
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates curl libgcc-s1 libluajit-5.1-2 libstdc++6 libuv1 chrony tcpdump iperf3 netcat-openbsd procps \
    && rm -rf /var/lib/apt/lists/* \
    && case "$(dpkg --print-architecture)" in \
        amd64) archive=lunet-linux-amd64.tar.gz; sha=371a21c881f1c671e40dc3fe8af55af4b273bbb1a986acebf193afe910fbdfcd ;; \
        arm64) archive=lunet-linux-arm64.tar.gz; sha=805f8847a1206224953fc9b7befddbd893f128d246c42eafa440624874a5deb3 ;; \
        *) echo "unsupported Linux architecture: $(dpkg --print-architecture)" >&2; exit 1 ;; \
    esac \
    && curl --fail --location --retry 3 "https://github.com/lua-lunet/lunet/releases/download/${LUNET_VERSION}/${archive}" --output /tmp/lunet.tar.gz \
    && echo "${sha}  /tmp/lunet.tar.gz" | sha256sum -c - \
    && mkdir -p /opt/lunet \
    && tar -xzf /tmp/lunet.tar.gz -C /opt/lunet \
    && test -x /opt/lunet/lunet-run \
    && rm -f /tmp/lunet.tar.gz

COPY --from=native /app/ext/advisory_lock/target/release/liblunet_advisory_lock.so /app/lib/
COPY --from=demo /app/examples/lease-sequencer/target/release/lease-sequencer /app/demo/bin/
COPY --from=demo /app/examples/lease-sequencer/target/release/lease-client /app/demo/bin/
COPY --from=demo /app/examples/lease-sequencer/target/release/lease-load /app/demo/bin/
COPY --from=demo /app/examples/lease-sequencer/target/release/rtt_probe /app/demo/bin/
COPY examples/lease-sequencer/config/cluster.jsonl /app/demo/cluster.jsonl
COPY build /app/build
COPY docker/entrypoint.sh /app/docker/entrypoint.sh
COPY docker/cluster.jsonl /app/docker/cluster.jsonl
RUN chmod 755 /app/docker/entrypoint.sh

ENV LUNET_ADVISORY_LOCK_LIB=/app/lib/liblunet_advisory_lock.so
ENTRYPOINT ["/app/docker/entrypoint.sh"]
