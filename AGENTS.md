# ggrsx

ggrsx is a standalone Rust rollback library. Applications depend on it through Git rather than crates.io. Keep the public API, examples, tests and documentation in sync. Use safe Rust and prefer a straightforward implementation over a compatibility layer.

Preserve the original licenses and credits. COMPARISON.md explains the practical differences between the libraries and records where the code came from. Elsewhere, explain how the library works today without assuming readers have used another rollback library.

Run these checks from the repository root:

- `cargo nextest run --all-features`
- `cargo build --examples`
- `cargo clippy --all-targets --all-features --no-deps`
- `cargo doc --no-deps`
- `cargo check --lib --target wasm32-unknown-unknown --all-features`

Use Hegel to exercise different sequences of session operations and packet deliveries. The `hegel` and `hegel-review` Pi skills and license in `.pi/skills` come from https://github.com/hegeldev/hegel-skill at `88dc42e0751539d8c68208a8210f70f34f3e275d`.

## Readability

Keep each type and all its implementations in the same file and module. Put inherent implementations immediately after the type. Give each operation only the errors it can actually return. Let the application choose how to transport packets and how to run its game.

Use field paths directly instead of introducing aliases. Keep local variables when they preserve an earlier value, track progress through a sequence or make a borrow possible.

Write for someone integrating rollback for the first time. Explain what callers need to do in the public API docs. Explain surprising decisions beside the code that makes them, including the problem they prevent. When two counters look similar, a small example can show when they differ.

Leave blank lines between meaningful steps inside functions, including examples and tests. Keep field initializers together.

Separate consecutive functions, trait methods, types, impl blocks and other distinct items with a blank line. Keep attributes and documentation attached to their item. Inspect these boundaries by hand in addition to checking formatting.
