# atto-harness.rs

Model-independent agent harness for [Atto Studio](https://github.com/atto-studio), a native Rust IDE and model-independent AI coding harness.

## Status

Design and bootstrap phase. The capabilities below are planned, not implemented or verified. No production release or passing CI is claimed.

## Scope and ownership

Owns inference/tool loop, not desktop rendering or model weights.

## Planned capabilities

- Streaming inference and bounded context compaction
- Typed tool registry, authorization and cancellation
- Durable checkpoints, budgets and recovery

## First implementation milestone

Scripted model completes a tool loop; denied tools never execute and cancellation releases resources.

## Ecosystem

- [Desktop IDE](https://github.com/atto-studio/atto-studio.rs): first-class source, agent chat and terminal tabs.
- [Harness](https://github.com/atto-studio/atto-harness.rs) and [agent runtime](https://github.com/atto-studio/atto-agent.rs): reusable headless execution.
- [Protocol](https://github.com/atto-studio/atto-studio-protocol.rs): versioned internal contracts.
- [Atto language and tooling](https://github.com/atto-lang): canonical syntax, compiler, indexing and developer services.

## Engineering principles

Local-first, model-independent, explicit permissions, bounded resources, recoverable state and reproducible evidence. Keep desktop components in one Rust workspace. Target macOS, Linux and Windows where applicable; platform support must be demonstrated by tests.

## Development roadmap

1. Establish repository documentation (this pass).
2. Define interfaces, architecture, fixtures and minimal buildable scaffolding.
3. Implement and qualify the first milestone with executable positive and negative tests.

## Contributing

Use focused pull requests with tests and documented limitations. Do not claim support without execution evidence. Licensing and contribution policies will be established separately.
