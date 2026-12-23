# ggrsx

Maintain a standalone Rust rollback library. Keep the public API, examples, tests and documentation in sync. Prefer straightforward implementations over compatibility layers. Use safe Rust. Keep upstream provenance, attribution and the reasons for local changes in PATCHES.md. Keep the original licenses. Consume this crate from Git, not crates.io.

Run from the repository root:

- `cargo nextest run --all-features`
- `cargo build --examples`
- `cargo clippy --all-targets --all-features --no-deps`
- `cargo doc --no-deps`
- `cargo check --lib --target wasm32-unknown-unknown --all-features`

Use Hegel for generated state-machine and wire tests. The `hegel` and `hegel-review` Pi skills and license in `.pi/skills` come from https://github.com/hegeldev/hegel-skill at `88dc42e0751539d8c68208a8210f70f34f3e275d`.

## Readability

Keep each type next to its inherent implementation. Leave blank lines between meaningful steps inside functions, including examples and tests. Keep field initializers together. Explain surprising decisions and the failures they prevent in plain English beside the relevant code. State current contracts at public APIs. Keep overview docs architectural, and let applications own transport and gameplay decisions. Review the result as a reader; automatic formatting does not provide these boundaries.

Separate consecutive functions, trait methods, types, impl blocks and other distinct items with a blank line. Keep attributes and documentation attached to their item. Inspect these boundaries by hand in addition to checking formatting.
