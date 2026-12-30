# ggrsx

ggrsx is a standalone Rust rollback library. Applications depend on it through Git rather than crates.io. Keep the public API, examples, tests and documentation in sync. Use safe Rust and prefer a straightforward implementation over a compatibility layer.

Preserve the original licenses and credits. COMPARISON.md explains the practical differences between the libraries and records where the code came from. Elsewhere, explain how the library works today without assuming readers have used another rollback library.

Always pass `--headless` to every `box_game` process in automated runs so no window opens or steals focus.

Run these checks from the repository root:

- `cargo nextest run --all-features`
- `cargo build --examples`
- `cargo clippy --all-targets --all-features --no-deps`
- `cargo doc --no-deps`
- `cargo check --lib --target wasm32-unknown-unknown --all-features`
- `bash verification/check.sh` checks the Lean proofs and compares the model with Rust rollback and network decisions. See [verification/README.md](verification/README.md) for setup, assumptions and examples.

Use Hegel to exercise different sequences of rollback attempts, network operations and packet deliveries. The `hegel` and `hegel-review` Pi skills and license in `.pi/skills` come from https://github.com/hegeldev/hegel-skill at `88dc42e0751539d8c68208a8210f70f34f3e275d`.

## Readability

Keep each type and all its implementations in the same file and module. Put inherent implementations immediately after the type. Give each operation only the errors it can actually return. Let the application choose how to transport packets and how to run its game.

Use field paths directly instead of introducing aliases. Keep local variables when they preserve an earlier value, track progress through a sequence or make a borrow possible.

Write for someone integrating rollback for the first time. Explain what callers need to do in the public API docs. Explain surprising decisions beside the code that makes them, including the problem they prevent. When two counters look similar, a small example can show when they differ.

Leave blank lines between meaningful steps inside functions, including examples and tests. Keep field initializers together.

Separate consecutive functions, trait methods, types, impl blocks and other distinct items with a blank line. Keep attributes and documentation attached to their item. Inspect these boundaries by hand in addition to checking formatting.

## Formatting

Use stable rustfmt with its default settings. Install it with `rustup component add rustfmt --toolchain stable`, then run `cargo +stable fmt --all`. CI runs `cargo fmt --all -- --check` on stable.

Before installing the hook, run `git config --show-origin --get core.hooksPath` and inspect `.git/hooks`. If you have no existing hooks or custom hook directory, run `git config --local core.hooksPath .githooks` in this repository. Otherwise, have your existing pre-commit hook call `.githooks/pre-commit` and stop the commit if it fails.

The Bash hook formats a temporary copy of the files you staged. It updates only changed Rust files whose working copies still match the staged versions. If formatting would overwrite an unstaged edit, the hook stops so you can format the file yourself and stage only the changes you intend to commit.

## Testing a whole game

`cargo nextest run --test simulation` runs the short campaign and the fixed regressions. See [the simulator guide](tests/simulation/README.md) for joining, rejoining and comparing stalls with steady play. For a repeatable longer run with coverage statistics, use:

```sh
HEGEL_SEED=1199 HEGEL_DATABASE=disabled HEGEL_TEST_CASES=2000 HEGEL_STATISTICS=1 \
  cargo nextest run --test simulation --no-capture
```

Do not rebuild that test binary while the campaign is running. To replay a failure, use the `#[hegel::reproduce_failure("…")]` line Hegel prints with the reduced example. The scenario seed controls packet choices, but the settings Hegel drew also matter. Keep a regression that reaches the failing condition after fixing it.

The simulator moves the clock to the next packet, timer, worker completion or request for a tick. Each direction has its own packet schedule. Faults last for a specified time, not a fixed number of packets, so resends cannot exhaust the fault schedule at startup. When delivery recovers, every remaining machine must confirm at least 96 ticks beyond the furthest simulation at recovery and catch up on receipts.

The game keeps only the snapshots rollback says it needs. A separate reference game checks the inputs, shots and resulting state. Statistics count runs that actually reached a condition. Cover a buffered packet with a newer receipt and recovery on that same link. When a client disappears, the survivors must agree on when it left and retain the longest consecutive prefix any survivor accepted. Test both directions of unequal delivery and a second loss during recovery.
