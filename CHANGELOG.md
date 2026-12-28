# Changelog

## 0.1.0 — 2026-12-23

First versioned release candidate. `publish` remains `false` until
crates.io credentials and a fleet-wide publish runbook exist; this
version marks API stability for the actor-runtime surface, not a
published crate.

### Added

- Wave 1 actor primitives (`src/actor_runtime.rs`): byte-bounded
  mailboxes, generation-safe actor references, continuation lifecycle,
  granddad context with 4 GiB heap limit, exclusive leases.
- Wave 2 stackless execution (`src/stackless.rs`): continuation IR,
  backward liveness analysis, stackless frames, single-threaded
  scheduler with generation-safe wakeups and held (never lost)
  completions.

### Notes

- All 24 atto-studio repos remain at `0.0.1` with `publish = false`
  except this pilot. Fleet-wide rollout is tracked separately; do not
  flip `publish` per-crate without the runbook.
