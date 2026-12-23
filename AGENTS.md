# ggrsx

Maintain a standalone Rust rollback library. Keep the public API, examples, tests and documentation in sync. Prefer straightforward implementations over compatibility layers. Use safe Rust. Keep upstream provenance, attribution and the reasons for local changes in PATCHES.md. Keep the original licenses. Consume this crate from Git, not crates.io.

Run from the repository root:

- `cargo nextest run --all-features`
- `cargo build --examples`
- `cargo clippy --all-targets --all-features --no-deps`
- `cargo doc --no-deps`
- `cargo check --lib --target wasm32-unknown-unknown --all-features`

Use Hegel for generated state-machine and wire tests. The `hegel` and `hegel-review` Pi skills and license in `.pi/skills` come from https://github.com/hegeldev/hegel-skill at `88dc42e0751539d8c68208a8210f70f34f3e275d`.
