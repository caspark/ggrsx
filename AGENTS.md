# ggrsx

Maintain a standalone Rust rollback library. Keep the public API, examples, tests and documentation in sync. Prefer straightforward implementations over compatibility layers. Use safe Rust. Keep upstream provenance, attribution and the reasons for local changes in PATCHES.md. Keep the original licenses. Consume this crate from Git, not crates.io.

Run from the repository root:

- `cargo nextest run --all-features --test-threads 1` (network tests share UDP ports)
- `cargo build --examples`
- `cargo clippy --all-targets --all-features --no-deps`
- `cargo doc --no-deps`
- `cargo check --lib --target wasm32-unknown-unknown --all-features`
