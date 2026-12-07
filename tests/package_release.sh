#!/bin/sh
# Package a release archive for one target platform. CI calls this on tagged
# builds after `make test`/`make smoke` have already passed, so the compiled
# build/ tree and the Rust cdylib already exist by the time this runs.
#
# Usage: tests/package_release.sh <target_key> <output.tar.gz>
#   target_key: linux-amd64 | linux-arm64 | macos
#
# The archive layout is what a downstream deployment consumes:
#   build/    compiled Lua service tree (cyan output)
#   lib/      the native advisory-lock cdylib for this platform, in BOTH
#             shapes: the prod load (liblunet_advisory_lock.<so|dylib>) and
#             the flight-recorder swap-in
#             (liblunet_advisory_lock_flight.<so|dylib>, built with
#             --features flight-recorder here) — one node swaps shapes by
#             pointing LUNET_ADVISORY_LOCK_LIB at the flight one
#   src/      Teal sources, for Teal-toolchain consumers
#   docs/     rendered-site markdown sources
#   README.md
#   LICENSE
set -eu

root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
cd "$root"

# The source tree's PAXE gitlink must be the released upstream v0.4.0 commit.
# Check HEAD (the release input), not a possibly dirty submodule worktree.
paxe_expected=$(awk '$1 == "PAXE_CORE_V040_COMMIT" { print $3 }' packaging/runtime.mk)
paxe_actual=$(git ls-tree HEAD ext/paxe-core | awk '{ print $3 }')
test -n "$paxe_expected" || { echo "package release: missing PAXE gitlink pin" >&2; exit 65; }
test "$paxe_actual" = "$paxe_expected" || {
    echo "package release: ext/paxe-core gitlink is $paxe_actual, expected $paxe_expected" >&2
    exit 65
}

target_key=${1:-""}
output=${2:-""}

case "$target_key" in
    linux-amd64 | linux-arm64) libname=lunet_advisory_lock.so ;;
    macos) libname=lunet_advisory_lock.dylib ;;
    "")
        echo "package release: usage: tests/package_release.sh <target_key> <output.tar.gz>" >&2
        exit 64
        ;;
    *)
        # Windows is deliberately unsupported: the Lua loader in
        # src/advisory_lock.tl has no .dll suffix handling, matching the
        # reduced-scope Windows CI job.
        echo "package release: unsupported target key: $target_key" >&2
        exit 64
        ;;
esac
test -n "$output" || {
    echo "package release: missing output archive path" >&2
    exit 64
}

lib="ext/advisory_lock/target/release/lib$libname"
test -f "$lib" || {
    echo "package release: missing $lib (run make build first)" >&2
    exit 66
}
test -f build/server.lua || {
    echo "package release: missing build/server.lua (run make build first)" >&2
    exit 66
}

stage=$(mktemp -d "$root/.tmp/package-release.XXXXXX")
trap 'rm -rf "$stage"' EXIT INT TERM HUP

mkdir -p "$stage/lib"
cp -R build "$stage/build"
cp "$lib" "$stage/lib/"
# The flight-recorder variant: a second build of the same tree with the
# feature on; the feature build's artifacts land at the same path, so the
# prod copy above must be taken BEFORE this build runs. CI's checkout is
# a clean commit (the clean-commit guard inside the build script holds:
# the release recording stamps the tagged commit).
LUNET_LOCKS_HEAD=$(git rev-parse HEAD) cargo build --manifest-path ext/advisory_lock/Cargo.toml \
    --release --features flight-recorder
cp "$lib" "$stage/lib/liblunet_advisory_lock_flight.${libname##*.}"
test -f "$stage/lib/liblunet_advisory_lock_flight.${libname##*.}" || {
    echo "package release: missing the flight-recorder cdylib variant" >&2
    exit 66
}
cp -R src "$stage/src"
cp -R docs/src "$stage/docs"
cp README.md LICENSE "$stage/"

tar -C "$stage" -czf "$output" .
echo "package release: wrote $output"
