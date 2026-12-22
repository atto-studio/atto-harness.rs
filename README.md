# atto-harness.rs

Model-independent agent harness for [Atto Studio](https://github.com/atto-studio).

> Status: local hardened scaffold of the model-independent inference/tool loop, verified with deterministic scripted providers. Nothing is published; Linux CI passed on GitHub Actions; Windows and other non-host platforms are NOT_EXECUTED.

## Implementation status

- Streaming inference loop over an adapter boundary with a deterministic `ScriptedProvider` for tests and replay.
- Typed tool schema validation and per-call authorization before execution; malformed tool arguments fail closed.
- Budgets for steps/tokens/output, cooperative cancellation, checkpoints and replayable event records.
- Compatibility `propose` single-turn contract and `Stop` reasons from the earlier prototype; the host retains authority to apply the returned `Patch`.
- Ambiguous side-effecting tool calls are not retried; retryable and non-retryable provider failures are distinguished.

## Build and test

Use a current stable Rust toolchain (verified with rustc/cargo 1.98.0):

```sh
cargo fmt --all -- --check
cargo clippy --all-targets --all-features -- -D warnings
cargo test --all-targets --all-features
```

## Verification record

- Date: 2026-12-20
- Platform: macOS 26.6.2 arm64 (Apple Silicon)
- Toolchain: rustc 1.98.0 (88d9e12ae 2026-08-18), cargo 1.98.0 (797e8a9bc 2026-08-05)
- Implementation revision: `acbf11c4de7ceb2f60c1c5b28a1bfe518c775144` (this README status update is the following documentation-only commit)
- Source audit: no `LICENSE` file added (licensing pending); `#![forbid(unsafe_code)]`; crate lints deny `clippy::all` and `missing_docs`; shell-interpolation greps clean; `src` has no `unwrap`/`expect` (test code uses `expect` only in tests).
- Evidence labels: `VERIFIED` = command executed locally with the stated outcome; `FAILED` = executed and failed (none at final verification); `NOT_EXECUTED` = not run or not available.

| Check | Outcome |
| --- | --- |
| Formatting: `cargo fmt --all -- --check` | VERIFIED (pass) |
| Lints: `cargo clippy --all-targets --all-features -- -D warnings` | VERIFIED (pass) |
| Tests: `cargo test --all-targets --all-features` | VERIFIED (14 passed, 0 failed) |
| GitHub Actions CI on `ubuntu-latest` | VERIFIED (run 50700507395 passed for revision `b49416c0e16e909ca7033690748a5af82fe383fb`) |
| Windows builds/tests | NOT_EXECUTED (no Windows runner configured) |

## Known limitations and non-claims

- Only the deterministic scripted provider is implemented; live provider adapters and network calls are NOT_EXECUTED.
- No desktop dependencies or UI exist in this crate.
- Linux CI passed on GitHub Actions; Windows execution is NOT_EXECUTED.


## Scope and ownership

Owns inference/tool loop; consumes agent lifecycle, providers and sandbox; no desktop dependencies.

## Planned capabilities

- Streaming inference, context selection and compaction.
- Typed tools, budgets, cancellation and checkpoints.
- Headless operation and replayable event records.

## Security and correctness requirements

Treat model output and retrieved content as untrusted; authorize each tool at execution; never blindly retry ambiguous side effects. Fail closed on invalid input or missing authorization. Record actionable errors without secrets.

## Initial acceptance criteria

Scripted provider completes a tool loop; denial, timeout, malformed arguments and crash recovery tests. Record exact source revisions, commands, platform and actual outcomes; distinguish VERIFIED, FAILED and NOT_EXECUTED.

## Dependencies and integration

- [Desktop IDE](https://github.com/atto-studio/atto-studio.rs)
- [Harness](https://github.com/atto-studio/atto-harness.rs)
- [Agent runtime](https://github.com/atto-studio/atto-agent.rs)
- [Internal protocol](https://github.com/atto-studio/atto-studio-protocol.rs)
- [Atto language and tooling](https://github.com/atto-lang): canonical syntax and upstream compiler services.

Links identify integration boundaries, not released dependencies. Pin compatible revisions once interfaces exist.

## Roadmap

1. Define architecture, interfaces and threat model.
2. Create minimal buildable scaffolding and deterministic fixtures.
3. Implement acceptance criteria and negative tests.
4. Qualify applicable macOS, Linux and Windows targets, including ARM64 and x86-64, before claiming support.

## Contributing and licensing

Use focused pull requests with reproducible evidence. Do not commit secrets or private source. Report suspected vulnerabilities privately to maintainers rather than publishing exploit details. License selection and a dedicated disclosure channel remain pending; public visibility is not a license grant.
