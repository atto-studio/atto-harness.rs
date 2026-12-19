# Persistent model-independent agent sessions

Status: PROPOSED / NOT_EXECUTED. Documentation only; no implementation or new Atto syntax.

## Design

Keep agent identity, task journal, budget and authorization independent of model provider. Agent runtime owns lifecycle; memory repository owns storage; harness owns inference and tool loop. Checkpoint only at safe boundaries; persist pending tool intent and receipt, never blindly replay ambiguous external effects. Reauthorize on resume and provider switch; never persist credentials in snapshots. Test crash before/after tool receipt, model switch, revoked permissions, cancellation and bounded context.

## Qualification

Require deterministic positive and negative fixtures, exact-head executable evidence and review before claiming support. Preserve local-first operation, explicit capabilities, bounded resources and model-independent interfaces. Inspiration: https://www.halos.sh/ and https://obsidian.md/; no dependency on either service.
