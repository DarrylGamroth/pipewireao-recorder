#!/usr/bin/env bash
# Run from the repository root with the SDK environment configured.
set -euo pipefail
cargo fmt --check
cargo clippy --locked --all-targets -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --locked --no-deps
cargo build --locked --bins --examples
cargo test --locked -- --test-threads=1
python3 tests/private.py "${CARGO_TARGET_DIR:-target}/debug" "$@"
