# atto-harness.rs — the proposal loop

Status: design notes for the current prototype. The README remains the
authority on scope.

## The single function

```rust
pub fn propose(
    model: &mut impl Iterator<Item = String>,
    document: u64,
    revision: u64,
    active: bool,
    remaining: &mut usize,
    max_bytes: usize,
) -> Result<Patch, Stop>
```

`propose` is the whole loop body: one iteration of "ask the model for an
edit, bounded by budget and size". Everything the host needs to know about
*why* the loop stopped is in `Stop`:

| `Stop` | Meaning | Budget consumed? |
|---|---|---|
| `Cancelled` | `active` is false | no |
| `Budget` | `remaining == 0` | no |
| `Empty` | the model yielded nothing | yes |
| `TooLarge` | replacement exceeds `max_bytes` | yes |
| `Ok(Patch)` | a proposal was produced | yes |

## The check order is the contract

```
Cancelled → Budget → decrement → Empty → TooLarge → Ok
```

Three consequences worth pinning (all covered in `tests/contract.rs`):

1. **Cancellation is free.** A cancelled loop consumes no budget, so a host
   can cancel mid-loop without losing proposal capacity.
2. **Budget is consumed on Empty and TooLarge.** Inference happened (or was
   attempted) in those cases, so the unit of work is spent even though no
   patch results. This prevents a fast-exhausting or fast-overlong model
   from spinning forever on one budget unit.
3. **Budget is checked before inference.** A starved loop never touches the
   model, so `Stop::Budget` is returned without pulling an item.

## Why the parameters look like this

- `model` is a generic iterator, not a concrete provider: `Scripted` in
  tests, a real client later. See the models crate's architecture notes.
- `document`/`revision` are passed through into the `Patch` untouched — the
  harness does not validate them; the host does at commit time.
- `active` is a `bool`, not a `&Session`: the harness has no dependencies of
  its own, and the host decides what "active" means.
- `remaining` is `&mut usize` rather than a budget object: the loop's only
  state is a countdown, and callers keep it.

## Design rules

- **One proposal per call.** The loop is driven by the caller; this crate
  never iterates for you.
- **Byte limits.** `max_bytes` compares against `replacement.len()` (UTF-8
  bytes); exceeding it is `Stop::TooLarge` and consumes budget.
- **Empty replacement is legal.** The harness enforces an upper bound only;
  clearing a document is an ordinary proposal.

## Consumers

- `atto-code.rs` — `preview` enforces the same 4096-byte replacement ceiling
  (`MAX_PREVIEW_BYTES`) on coding-task file replacements, the same byte rule
  `propose` applies through `max_bytes`.
- `atto-studio-integration.rs` — the smoke suite pins `atto-harness.rs` as a
  component and qualifies its unavailable-backend path as `NOT_EXECUTED`.