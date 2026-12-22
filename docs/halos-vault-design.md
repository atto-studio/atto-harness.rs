# Persistent model-independent agent sessions

Status: PROPOSED / NOT_EXECUTED. Documentation only; no implementation or new Atto syntax.

## Design

Keep agent identity, task journal, budget and authorization independent of model provider. Agent runtime owns lifecycle; memory repository owns storage; harness owns inference and tool loop. Checkpoint only at safe boundaries; persist pending tool intent and receipt, never blindly replay ambiguous external effects. Reauthorize on resume and provider switch; never persist credentials in snapshots. Test crash before/after tool receipt, model switch, revoked permissions, cancellation and bounded context.

## Qualification

Require deterministic positive and negative fixtures, exact-head executable evidence and review before claiming support. Preserve local-first operation, explicit capabilities, bounded resources and model-independent interfaces. Inspiration: https://www.halos.sh/ and https://obsidian.md/; no dependency on either service.

## Bound a session across provider changes

Use a stable task ID, independent run generation and monotonic effect IDs. Rotate runs before reaching event, byte or replay limits. Persist a bounded summary with provenance, open task IDs, permission references, remaining budget and unresolved tool receipts. Atomically select one successor before dropping the old context. Untrusted summaries cannot grant execution rights.

Cap decoded bytes as well as tokens. Charge simultaneous model streams, tool subprocesses, buffers, outstanding actions, retry timers and attachments against the parent workspace. Apply backpressure to output. Spill only to a scoped store with pre-reserved space and an explicit retention limit. On exhaustion, stop at a recoverable boundary and report incomplete output.

Provider changes must preserve spent budget, cancellation and outstanding effects. A timeout may leave a tool running. Keep its charge until exit is observed and reconcile any ambiguous write before retry. Test a stalled tool, an endless output stream, repeated model switches and a crash between successor publication and cleanup. Require one active successor and no budget reset.
