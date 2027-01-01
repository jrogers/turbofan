#!/usr/bin/env bash
# The checks a change must pass: formatting, clippy, the simulator's WebAssembly, tests, rustdoc, no 0.x dependency in the public API,
# cargo-deny and cargo-semver-checks, stopping at the first failure.
set -euo pipefail
cd "$(dirname "$0")/.."
echo "== fmt";    cargo fmt --all --check
echo "== clippy"; cargo clippy --workspace --all-targets -- -D warnings
echo "== clippy, all features"; cargo clippy --workspace --all-targets --all-features -- -D warnings
# The website's simulator: the core without the driver. Node runs what it builds.
echo "== simulator"
cargo clippy -p turbofan-simulator --lib --target wasm32-unknown-unknown -- -D warnings
cargo build -p turbofan-simulator --lib --release --target wasm32-unknown-unknown
node crates/simulator/check.mjs "${CARGO_TARGET_DIR:-target}/wasm32-unknown-unknown/release/turbofan_simulator.wasm"
echo "== fuzz";   cargo fmt --manifest-path crates/turbofan/fuzz/Cargo.toml --check
                  cargo clippy --manifest-path crates/turbofan/fuzz/Cargo.toml --bins --locked -- -D warnings
# Without features only the unit tests: the integration tests and examples run the same with them
# (plus TLS), clippy above builds every target without them, and CI runs them all so.
echo "== test";   cargo test --workspace --lib
echo "== test, all features"; cargo test --workspace --all-features
echo "== doc";    RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --all-features
# No 0.x dependency's type in the public API (scripts/public-deps.py), from rustdoc's JSON: unstable,
# so RUSTC_BOOTSTRAP on stable, as cargo-semver-checks does, in a target of its own.
echo "== public deps"
for p in turbofan turbofan-sbe; do
    RUSTC_BOOTSTRAP=1 CARGO_TARGET_DIR=target/public-deps RUSTDOCFLAGS="-Z unstable-options --output-format json" \
        cargo doc -p "$p" --no-deps --all-features --quiet
done
python3 -I scripts/public-deps.py turbofan turbofan_sbe
echo "== deny";   cargo deny check   # licences, advisories, sources (deny.toml); needs cargo-deny
# The public API against the last published version's: a break fails until the workspace version is
# bumped to allow it. Hidden items (`#[doc(hidden)]`) aren't checked. Needs cargo-semver-checks.
echo "== semver"; cargo semver-checks -p turbofan --features tls,testing
                  cargo semver-checks -p turbofan-sbe
