#!/bin/sh
# Verify that a failed context preparation cannot leave a buildable marker.
set -eu

root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
context=${1:?usage: docker_context_test.sh CONTEXT_DIR}
fake_bin="$context/fake-bin"

mkdir -p "$fake_bin"
cat >"$fake_bin/cargo" <<'EOF'
#!/bin/sh
exit 42
EOF
chmod +x "$fake_bin/cargo"

printf 'ready\n' >"$context/.context-ready"
if PATH="$fake_bin:$PATH" "$root/tools/docker_prepare_context.sh" "$context"; then
    echo "docker context test: expected vendoring failure" >&2
    exit 1
fi

state=$(cat "$context/.context-ready")
test "$state" = preparing || {
    echo "docker context test: failed preparation left marker '$state'" >&2
    exit 1
}

fixture="$context/preflight-fixture"
preflight_context="$context/preflight-context"
mkdir -p "$fixture/tools" "$preflight_context"
cp "$root/tools/docker_prepare_context.sh" "$fixture/tools/docker_prepare_context.sh"
printf 'ready\n' >"$preflight_context/.context-ready"
if "$fixture/tools/docker_prepare_context.sh" "$preflight_context" \
    >"$context/preflight.log" 2>&1; then
    echo "docker context test: expected missing-build preflight failure" >&2
    exit 1
fi

state=$(cat "$preflight_context/.context-ready")
test "$state" = preparing || {
    echo "docker context test: preflight failure left marker '$state'" >&2
    exit 1
}
if ! grep -F "missing Cyan output" "$context/preflight.log" >/dev/null; then
    echo "docker context test: fixture did not fail at build preflight" >&2
    exit 1
fi

echo "docker context test: vendor and preflight failures rejected"
