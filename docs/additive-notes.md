# Additive notes

This crate (`atto-harness`) gained additive-only coverage in
`tests/additive_contracts.rs`. No existing source, manifest, or documentation
was modified; the new tests exercise only the public API and pin behaviour
observed in the current implementation.

## What the crate does

Model-independent harness loop with budgets, scripted providers and JSONL event logs.

## Behaviour pinned by the additive tests

- `ScriptedProvider` advances turns only on `Done`/`Error` events; a turn without `Done` stalls.
- Boundary values are tested at the documented limits (empty, oversized,
  traversal, and malformed inputs are rejected fail-closed).
- Error paths return structured errors rather than panicking.

## Running

```sh
cargo test --test additive_contracts
cargo clippy --all-targets --all-features -- -D warnings
```

## Future work

- Windows execution is not yet exercised (NOT_EXECUTED in the README).
- Licensing and `publish = false` status are pending upstream decisions.
