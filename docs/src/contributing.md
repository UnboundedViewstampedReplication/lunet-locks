# Contributing

This repository accepts patches through pull requests. A patch must carry
a test that reproduces the bug it fixes or exercises the feature it adds;
a report whose reproduction test fails on the unchanged code is a
confirmed finding, and the same test is the acceptance criterion for the
fix. Reporters are asked to post a patch with a test to reproduce any bug.

## Red and green

Preserve the failing result of the reproduction test before touching
production code; that red run is the evidence the patch is judged against.
Make the minimum production change that turns that same test green, then
re-run the affected suite and the full gates below. If the reproduction
passes without a production-code change, the finding is closed as
unreproducible and no change is made.

## Gates

A patch is reviewed only when the repository gates pass:

```console
make check    # Cyan type checks, Cerulean formatting verification, Rust lint/test lanes,
              # and the Teal suite
make test     # the same gate under its validation name
```

Teal sources are formatted with Cerulean (`make fmt` formats in place,
`make check` rejects unformatted code); `make hooks` enables the
pre-commit formatting guard once after clone. Changes to the native
adapter or its `uvr-core` git dependency must additionally pass the Rust
gates (`make ext-test`: `cargo fmt`, `clippy` with warnings denied, and
`cargo test`), which `make build` runs.

## Documentation

Every document on `main` states what the system is and does as fact, as at
the release cut. Write the documentation first, in that factual voice, and
let it drive the implementation. Plans, status banners, and
contemporaneous commentary do not belong in the docs tree.

## Upstream engagement

The replication core is the `uvr-core` git dependency (rev
`503a7271b1e0159f94d7cf0611eee8c21532a13d`). A
serious correctness, safety, or replication bug found in that crate is a
stop-and-report issue: file the issue against
[UnboundedViewstampedReplication/uvr-core](https://github.com/UnboundedViewstampedReplication/uvr-core) and surface
it to the coordinator before changing the adapter or re-pinning the
dependency; bugs in dependencies or derived code are reported to this
project first, then upstreamed to both communities (see the repo root's
`ATTRIBUTIONS.md`).

## Attribution

Any change that adds, removes, or re-pins a dependency or third-party
asset updates `ATTRIBUTIONS.md` in the same patch, with the entry's
version and verified licence.
