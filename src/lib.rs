//! Model-independent agent harness for [Atto Studio](https://github.com/atto-studio).
//!
//! The harness owns the inference/tool loop. It has no desktop dependencies and
//! treats all model output and retrieved content as untrusted: every tool call is
//! schema-checked and explicitly authorized at execution time, budgets bound the
//! loop, and ambiguous side effects are never blindly retried.
//!
//! Providers are adapters; `ScriptedProvider` makes the loop deterministic in
//! tests and in replay fixtures.

#![forbid(unsafe_code)]
#![deny(missing_docs)]

pub mod actor_runtime;
pub mod reactor;
pub mod stackless;
pub mod workers;

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fmt;
use std::io::Write;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

/// Maximum bytes for one tool argument object.
pub const MAX_ARGUMENT_BYTES: usize = 65_536;
/// Maximum bytes for one tool result.
pub const MAX_TOOL_OUTPUT_BYTES: usize = 65_536;
/// Maximum tools in a registry.
pub const MAX_TOOLS: usize = 256;

/// Stop reasons for the bounded single-turn proposal contract retained from
/// the earlier prototype. The full loop reports richer outcomes in
/// [`HarnessReport`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stop {
    /// The turn was cancelled before inference.
    Cancelled,
    /// The caller's remaining turn budget was exhausted.
    Budget,
    /// The model produced no response for the turn.
    Empty,
    /// The proposed replacement exceeded the configured byte bound.
    TooLarge,
}

/// A whole-buffer replacement proposed by the bounded single-turn contract.
/// The host retains authority to apply it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Patch {
    /// Target document identifier.
    pub document: u64,
    /// Revision the replacement was computed against.
    pub revision: u64,
    /// Complete replacement text.
    pub replacement: String,
}

/// Run one bounded model turn and return an edit proposal without applying it.
///
/// Chunk order and host budgets precede inference: an inactive turn is
/// `Cancelled`, a zero budget is `Budget`, and the budget is decremented before
/// pulling from the model. This compatibility contract is used alongside the
/// full [`Harness`] loop.
///
/// # Errors
///
/// Returns [`Stop`] when the turn is cancelled, has no budget, the model yields
/// no replacement, or the replacement exceeds `max_bytes`.
pub fn propose(
    model: &mut impl Iterator<Item = String>,
    document: u64,
    revision: u64,
    active: bool,
    remaining: &mut usize,
    max_bytes: usize,
) -> Result<Patch, Stop> {
    if !active {
        return Err(Stop::Cancelled);
    }
    if *remaining == 0 {
        return Err(Stop::Budget);
    }
    *remaining -= 1;
    let replacement = model.next().ok_or(Stop::Empty)?;
    if replacement.len() > max_bytes {
        return Err(Stop::TooLarge);
    }
    Ok(Patch {
        document,
        revision,
        replacement,
    })
}

/// Cooperative cancellation token.
#[derive(Debug, Clone, Default)]
pub struct CancelToken {
    cancelled: Arc<AtomicBool>,
}

impl CancelToken {
    /// Create a fresh token.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Request cancellation.
    pub fn cancel(&self) {
        self.cancelled.store(true, Ordering::SeqCst);
    }

    /// Whether cancellation was requested.
    #[must_use]
    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::SeqCst)
    }
}

/// Injectable clock so timeouts are deterministic in tests.
pub trait Clock: Send + Sync {
    /// Milliseconds since an arbitrary fixed epoch.
    fn now_ms(&self) -> u64;
}

/// Wall-clock implementation.
#[derive(Debug, Default, Clone, Copy)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now_ms(&self) -> u64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|duration| u64::try_from(duration.as_millis()).unwrap_or(u64::MAX))
            .unwrap_or(0)
    }
}

/// Deterministic clock for tests.
#[derive(Debug, Default)]
pub struct FakeClock {
    now: std::sync::Mutex<u64>,
}

impl FakeClock {
    /// Create a clock at `now_ms`.
    #[must_use]
    pub fn new(now_ms: u64) -> Self {
        Self {
            now: std::sync::Mutex::new(now_ms),
        }
    }

    /// Advance the clock.
    pub fn advance(&self, delta_ms: u64) {
        if let Ok(mut now) = self.now.lock() {
            *now = now.saturating_add(delta_ms);
        }
    }
}

impl Clock for FakeClock {
    fn now_ms(&self) -> u64 {
        self.now.lock().map(|now| *now).unwrap_or(0)
    }
}

/// Loop budget.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Budget {
    /// Maximum provider turns.
    pub max_turns: u32,
    /// Maximum tool invocations.
    pub max_tool_calls: u32,
    /// Maximum total tokens reported by the provider.
    pub max_total_tokens: u64,
    /// Maximum wall-clock milliseconds.
    pub max_wall_ms: u64,
    /// Retries allowed for read-only or idempotent tools.
    pub max_retries: u32,
}

impl Default for Budget {
    fn default() -> Self {
        Self {
            max_turns: 16,
            max_tool_calls: 64,
            max_total_tokens: 1_000_000,
            max_wall_ms: 600_000,
            max_retries: 2,
        }
    }
}

impl Budget {
    /// Validate bounds; zero budgets are rejected.
    pub fn validate(&self) -> Result<(), HarnessError> {
        if self.max_turns == 0 || self.max_tool_calls == 0 || self.max_total_tokens == 0 {
            return Err(HarnessError::InvalidBudget);
        }
        if self.max_wall_ms == 0 || self.max_retries > 8 {
            return Err(HarnessError::InvalidBudget);
        }
        Ok(())
    }
}

/// Structured harness errors.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HarnessError {
    /// Budget configuration invalid.
    InvalidBudget,
    /// Provider failed.
    ProviderFailed {
        /// Whether the provider marked the failure retryable.
        retryable: bool,
    },
    /// Tool arguments were not a JSON object or exceeded the bound.
    MalformedArguments,
    /// Unknown tool requested by the model.
    UnknownTool,
    /// Tool invocation failed.
    ToolFailed,
    /// Tool result exceeded [`MAX_TOOL_OUTPUT_BYTES`].
    ToolOutputTooLarge,
    /// Event log could not be written.
    LogIo,
    /// Event log was corrupt.
    LogCorrupt,
}

impl HarnessError {
    /// Stable snake_case code.
    #[must_use]
    pub const fn code(&self) -> &'static str {
        match self {
            Self::InvalidBudget => "invalid_budget",
            Self::ProviderFailed { .. } => "provider_failed",
            Self::MalformedArguments => "malformed_arguments",
            Self::UnknownTool => "unknown_tool",
            Self::ToolFailed => "tool_failed",
            Self::ToolOutputTooLarge => "tool_output_too_large",
            Self::LogIo => "log_io",
            Self::LogCorrupt => "log_corrupt",
        }
    }
}

impl fmt::Display for HarnessError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::InvalidBudget => "invalid budget",
            Self::ProviderFailed { .. } => "provider failed",
            Self::MalformedArguments => "malformed tool arguments",
            Self::UnknownTool => "unknown tool",
            Self::ToolFailed => "tool invocation failed",
            Self::ToolOutputTooLarge => "tool output too large",
            Self::LogIo => "event log I/O error",
            Self::LogCorrupt => "event log is corrupt",
        })
    }
}

impl std::error::Error for HarnessError {}

/// A message in the conversation context.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Message {
    /// `system`, `user`, `assistant` or `tool`.
    pub role: String,
    /// Bounded content.
    pub content: String,
}

impl Message {
    /// Construct a message with a bounded content size.
    pub fn new(role: impl Into<String>, content: impl Into<String>) -> Result<Self, HarnessError> {
        let role = role.into();
        let content = content.into();
        if !matches!(role.as_str(), "system" | "user" | "assistant" | "tool")
            || content.len() > MAX_TOOL_OUTPUT_BYTES
        {
            return Err(HarnessError::MalformedArguments);
        }
        Ok(Self { role, content })
    }
}

/// Provider output events.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum ProviderEvent {
    /// Incremental assistant text.
    TextDelta {
        /// Delta text.
        text: String,
    },
    /// A tool call proposed by the model.
    ToolCall {
        /// Call identifier.
        id: String,
        /// Tool name.
        name: String,
        /// Untrusted arguments.
        arguments: serde_json::Value,
    },
    /// Token usage for the current turn.
    Usage {
        /// Input tokens.
        input: u64,
        /// Output tokens.
        output: u64,
    },
    /// The turn completed normally.
    Done,
    /// The provider failed.
    Error {
        /// Whether the provider suggests a retry.
        retryable: bool,
    },
}

/// Streaming provider abstraction.
pub trait Provider {
    /// Return the next event for the current turn, or `None` when exhausted.
    fn next_event(&mut self, context: &[Message]) -> Option<ProviderEvent>;
}

/// Deterministic provider driven by scripted turns.
#[derive(Debug, Default)]
pub struct ScriptedProvider {
    turns: Vec<Vec<ProviderEvent>>,
    turn: usize,
    cursor: usize,
}

impl ScriptedProvider {
    /// Create a provider from per-turn event scripts.
    #[must_use]
    pub fn new(turns: Vec<Vec<ProviderEvent>>) -> Self {
        Self {
            turns,
            turn: 0,
            cursor: 0,
        }
    }

    /// Number of turns consumed.
    #[must_use]
    pub fn turns_consumed(&self) -> usize {
        self.turn
    }
}

impl Provider for ScriptedProvider {
    fn next_event(&mut self, _context: &[Message]) -> Option<ProviderEvent> {
        let events = self.turns.get(self.turn)?;
        let event = events.get(self.cursor)?.clone();
        self.cursor += 1;
        if matches!(event, ProviderEvent::Done | ProviderEvent::Error { .. }) {
            self.turn += 1;
            self.cursor = 0;
        }
        Some(event)
    }
}

/// Side-effect classification used to decide retry safety.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SideEffect {
    /// No state is modified.
    ReadOnly,
    /// Repeating the call is safe.
    IdempotentWrite,
    /// Repeating the call may duplicate an effect.
    NonIdempotentWrite,
}

/// Tool failures.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ToolError {
    /// Arguments did not validate.
    InvalidArguments,
    /// The tool failed before any side effect.
    Failed,
    /// The tool may or may not have performed its side effect.
    Ambiguous,
}

/// Context passed to tools.
#[derive(Debug, Clone)]
pub struct ToolContext {
    /// Cancellation token for long-running tools.
    pub cancel: CancelToken,
}

/// Tool invocation request.
#[derive(Debug, Clone, PartialEq)]
pub struct ToolRequest {
    /// Call identifier from the model.
    pub call_id: String,
    /// Tool name.
    pub name: String,
    /// Untrusted arguments.
    pub arguments: serde_json::Value,
}

/// Typed tool contract.
pub trait Tool: Send + Sync {
    /// Stable tool name.
    fn name(&self) -> &str;
    /// Side-effect class.
    fn side_effect(&self) -> SideEffect;
    /// Invoke the tool. Arguments have already been shape-checked.
    fn invoke(&self, arguments: &serde_json::Value, ctx: &ToolContext)
        -> Result<String, ToolError>;
}

/// Authorization decision for one tool call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Decision {
    /// Allow execution.
    Allow,
    /// Deny execution with a short reason.
    Deny(String),
}

/// Authorizes every tool call at execution time.
pub trait Authorizer: Send + Sync {
    /// Decide whether this request may run.
    fn authorize(&self, request: &ToolRequest) -> Decision;
}

/// Deny everything (safe default).
#[derive(Debug, Default)]
pub struct DenyAll;

impl Authorizer for DenyAll {
    fn authorize(&self, _request: &ToolRequest) -> Decision {
        Decision::Deny("no authorizer configured".into())
    }
}

/// Allow only named tools.
#[derive(Debug, Default)]
pub struct AllowList {
    names: Vec<String>,
}

impl AllowList {
    /// Create an allowlist.
    #[must_use]
    pub fn new(names: Vec<String>) -> Self {
        Self { names }
    }
}

impl Authorizer for AllowList {
    fn authorize(&self, request: &ToolRequest) -> Decision {
        if self.names.iter().any(|name| name == &request.name) {
            Decision::Allow
        } else {
            Decision::Deny("tool not allowlisted".into())
        }
    }
}

/// Registry of available tools.
#[derive(Default)]
pub struct ToolRegistry {
    tools: BTreeMap<String, Box<dyn Tool>>,
}

impl ToolRegistry {
    /// Create an empty registry.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Register a tool, rejecting duplicates and the registry limit.
    pub fn register(&mut self, tool: Box<dyn Tool>) -> Result<(), HarnessError> {
        if self.tools.len() >= MAX_TOOLS || self.tools.contains_key(tool.name()) {
            return Err(HarnessError::UnknownTool);
        }
        self.tools.insert(tool.name().to_string(), tool);
        Ok(())
    }

    /// Look up a tool.
    #[must_use]
    pub fn get(&self, name: &str) -> Option<&dyn Tool> {
        self.tools.get(name).map(AsRef::as_ref)
    }
}

/// Replayable harness event.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum HarnessEvent {
    /// A turn started.
    TurnStarted {
        /// Turn index (0-based).
        turn: u32,
    },
    /// A tool call was requested by the model.
    ToolRequested {
        /// Call identifier.
        call_id: String,
        /// Tool name.
        name: String,
    },
    /// A tool call was authorized.
    ToolAuthorized {
        /// Call identifier.
        call_id: String,
    },
    /// A tool call was denied.
    ToolDenied {
        /// Call identifier.
        call_id: String,
        /// Short reason.
        reason: String,
    },
    /// A tool call started.
    ToolStarted {
        /// Call identifier.
        call_id: String,
    },
    /// A tool call completed.
    ToolCompleted {
        /// Call identifier.
        call_id: String,
    },
    /// A tool call failed.
    ToolFailed {
        /// Call identifier.
        call_id: String,
        /// Stable error code.
        code: String,
    },
    /// A retry was deliberately skipped.
    RetrySkipped {
        /// Call identifier.
        call_id: String,
        /// Reason.
        reason: String,
    },
    /// A tool call was retried.
    ToolRetried {
        /// Call identifier.
        call_id: String,
        /// Attempt number.
        attempt: u32,
    },
    /// A checkpoint was recorded.
    Checkpoint {
        /// Snapshot.
        checkpoint: Checkpoint,
    },
    /// The turn completed.
    TurnCompleted {
        /// Turn index.
        turn: u32,
    },
    /// Budget was exhausted.
    BudgetExhausted {
        /// Which budget.
        budget: String,
    },
    /// Cancellation was observed.
    Cancelled,
    /// The provider failed.
    ProviderFailed {
        /// Whether the provider marked the failure retryable.
        retryable: bool,
    },
    /// The run finished.
    RunCompleted {
        /// Terminal status.
        status: RunStatus,
    },
}

/// Serializable checkpoint.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Checkpoint {
    /// Completed turns.
    pub turn: u32,
    /// Tool calls used.
    pub tool_calls: u32,
    /// Tokens used.
    pub tokens: u64,
    /// Conversation context.
    pub messages: Vec<Message>,
    /// Assistant text so far.
    pub text: String,
}

/// Terminal run status.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunStatus {
    /// Completed normally.
    Completed,
    /// Cancelled by the caller.
    Cancelled,
    /// Wall-clock budget exceeded.
    TimedOut,
    /// Turn or tool budget exceeded.
    BudgetExhausted,
    /// Provider or tool failure.
    Failed,
}

/// Result of a harness run.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HarnessReport {
    /// Terminal status.
    pub status: RunStatus,
    /// Completed turns.
    pub turns: u32,
    /// Tool calls executed.
    pub tool_calls: u32,
    /// Tokens reported.
    pub tokens: u64,
    /// Assistant text.
    pub text: String,
    /// Full event log.
    pub events: Vec<HarnessEvent>,
}

/// Harness configuration.
pub struct Harness {
    budget: Budget,
    clock: Box<dyn Clock>,
    cancel: CancelToken,
    registry: ToolRegistry,
    authorizer: Box<dyn Authorizer>,
}

impl Harness {
    /// Create a harness. The authorizer is mandatory; use `DenyAll` for a safe default.
    pub fn new(
        budget: Budget,
        clock: Box<dyn Clock>,
        cancel: CancelToken,
        registry: ToolRegistry,
        authorizer: Box<dyn Authorizer>,
    ) -> Result<Self, HarnessError> {
        budget.validate()?;
        Ok(Self {
            budget,
            clock,
            cancel,
            registry,
            authorizer,
        })
    }

    /// Run the loop to completion or a terminal condition.
    pub fn run(&self, provider: &mut dyn Provider, prompt: &str) -> HarnessReport {
        let start = self.clock.now_ms();
        let mut events = Vec::new();
        let mut messages = vec![Message::new("user", prompt).unwrap_or(Message {
            role: "user".into(),
            content: String::new(),
        })];
        let mut text = String::new();
        let mut turns = 0u32;
        let mut tool_calls = 0u32;
        let mut tokens = 0u64;
        let mut status = RunStatus::Completed;

        'outer: for turn in 0..self.budget.max_turns {
            if self.cancel.is_cancelled() {
                events.push(HarnessEvent::Cancelled);
                status = RunStatus::Cancelled;
                break;
            }
            if self.clock.now_ms().saturating_sub(start) > self.budget.max_wall_ms {
                events.push(HarnessEvent::BudgetExhausted {
                    budget: "wall_ms".into(),
                });
                status = RunStatus::TimedOut;
                break;
            }
            events.push(HarnessEvent::TurnStarted { turn });
            let mut finished_turn = false;
            let mut had_event = false;

            while let Some(event) = provider.next_event(&messages) {
                had_event = true;
                match event {
                    ProviderEvent::TextDelta { text: delta } => {
                        text.push_str(&delta);
                        if text.len() > MAX_TOOL_OUTPUT_BYTES {
                            text.truncate(MAX_TOOL_OUTPUT_BYTES);
                        }
                    }
                    ProviderEvent::Usage { input, output } => {
                        tokens = tokens.saturating_add(input).saturating_add(output);
                        if tokens > self.budget.max_total_tokens {
                            events.push(HarnessEvent::BudgetExhausted {
                                budget: "total_tokens".into(),
                            });
                            status = RunStatus::BudgetExhausted;
                            break 'outer;
                        }
                    }
                    ProviderEvent::ToolCall {
                        id,
                        name,
                        arguments,
                    } => {
                        events.push(HarnessEvent::ToolRequested {
                            call_id: id.clone(),
                            name: name.clone(),
                        });
                        if tool_calls >= self.budget.max_tool_calls {
                            events.push(HarnessEvent::BudgetExhausted {
                                budget: "tool_calls".into(),
                            });
                            status = RunStatus::BudgetExhausted;
                            break 'outer;
                        }
                        let request = ToolRequest {
                            call_id: id.clone(),
                            name: name.clone(),
                            arguments: arguments.clone(),
                        };
                        let Some(tool) = self.registry.get(&name) else {
                            events.push(HarnessEvent::ToolFailed {
                                call_id: id.clone(),
                                code: HarnessError::UnknownTool.code().into(),
                            });
                            messages.push(
                                Message::new("tool", format!("error: unknown tool {name}"))
                                    .unwrap_or(Message {
                                        role: "tool".into(),
                                        content: "error".into(),
                                    }),
                            );
                            continue;
                        };
                        if !arguments.is_object()
                            || serde_json::to_vec(&arguments)
                                .map(|bytes| bytes.len() > MAX_ARGUMENT_BYTES)
                                .unwrap_or(true)
                        {
                            events.push(HarnessEvent::ToolFailed {
                                call_id: id.clone(),
                                code: HarnessError::MalformedArguments.code().into(),
                            });
                            continue;
                        }
                        match self.authorizer.authorize(&request) {
                            Decision::Allow => events.push(HarnessEvent::ToolAuthorized {
                                call_id: id.clone(),
                            }),
                            Decision::Deny(reason) => {
                                events.push(HarnessEvent::ToolDenied {
                                    call_id: id.clone(),
                                    reason: truncate(&reason, 128),
                                });
                                continue;
                            }
                        }
                        tool_calls = tool_calls.saturating_add(1);
                        let mut attempt = 0u32;
                        let outcome = loop {
                            events.push(HarnessEvent::ToolStarted {
                                call_id: id.clone(),
                            });
                            let result = tool.invoke(
                                &arguments,
                                &ToolContext {
                                    cancel: self.cancel.clone(),
                                },
                            );
                            match result {
                                Ok(output) => {
                                    if output.len() > MAX_TOOL_OUTPUT_BYTES {
                                        events.push(HarnessEvent::ToolFailed {
                                            call_id: id.clone(),
                                            code: HarnessError::ToolOutputTooLarge.code().into(),
                                        });
                                        break Err(HarnessError::ToolOutputTooLarge);
                                    }
                                    events.push(HarnessEvent::ToolCompleted {
                                        call_id: id.clone(),
                                    });
                                    break Ok(output);
                                }
                                Err(error) => {
                                    let ambiguous = error == ToolError::Ambiguous;
                                    let retryable = tool.side_effect()
                                        != SideEffect::NonIdempotentWrite
                                        && attempt < self.budget.max_retries;
                                    if ambiguous
                                        && tool.side_effect() == SideEffect::NonIdempotentWrite
                                    {
                                        events.push(HarnessEvent::RetrySkipped {
                                            call_id: id.clone(),
                                            reason: "ambiguous non-idempotent side effect".into(),
                                        });
                                        break Err(HarnessError::ToolFailed);
                                    }
                                    if !retryable {
                                        events.push(HarnessEvent::ToolFailed {
                                            call_id: id.clone(),
                                            code: HarnessError::ToolFailed.code().into(),
                                        });
                                        break Err(HarnessError::ToolFailed);
                                    }
                                    attempt += 1;
                                    events.push(HarnessEvent::ToolRetried {
                                        call_id: id.clone(),
                                        attempt,
                                    });
                                }
                            }
                        };
                        match outcome {
                            Ok(output) => {
                                messages.push(Message::new("tool", output).unwrap_or(Message {
                                    role: "tool".into(),
                                    content: "ok".into(),
                                }));
                            }
                            Err(_) => {
                                status = RunStatus::Failed;
                                break 'outer;
                            }
                        }
                    }
                    ProviderEvent::Done => {
                        finished_turn = true;
                        break;
                    }
                    ProviderEvent::Error { retryable } => {
                        events.push(HarnessEvent::ProviderFailed { retryable });
                        status = RunStatus::Failed;
                        break 'outer;
                    }
                }
            }
            if !finished_turn {
                if !had_event {
                    // The provider has no further turns; this is a normal end.
                    break;
                }
                status = RunStatus::Failed;
                break;
            }
            turns = turn + 1;
            events.push(HarnessEvent::TurnCompleted { turn });
            events.push(HarnessEvent::Checkpoint {
                checkpoint: Checkpoint {
                    turn: turns,
                    tool_calls,
                    tokens,
                    messages: messages.clone(),
                    text: text.clone(),
                },
            });
        }

        if status == RunStatus::Completed && turns >= self.budget.max_turns {
            // The provider may still have more to say; do not claim success.
            if provider.next_event(&messages).is_some() {
                events.push(HarnessEvent::BudgetExhausted {
                    budget: "turns".into(),
                });
                status = RunStatus::BudgetExhausted;
            }
        }
        events.push(HarnessEvent::RunCompleted { status });
        HarnessReport {
            status,
            turns,
            tool_calls,
            tokens,
            text,
            events,
        }
    }
}

fn truncate(value: &str, max: usize) -> String {
    if value.len() <= max {
        return value.to_string();
    }
    let mut end = max;
    while end > 0 && !value.is_char_boundary(end) {
        end -= 1;
    }
    value[..end].to_string()
}

/// Append one event as JSONL, flushing to disk.
pub fn append_event(path: &std::path::Path, event: &HarnessEvent) -> Result<(), HarnessError> {
    let line = serde_json::to_vec(event).map_err(|_| HarnessError::LogIo)?;
    let mut file = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .map_err(|_| HarnessError::LogIo)?;
    file.write_all(&line).map_err(|_| HarnessError::LogIo)?;
    file.write_all(b"\n").map_err(|_| HarnessError::LogIo)?;
    file.sync_data().map_err(|_| HarnessError::LogIo)
}

/// Replay a JSONL event log. A truncated trailing line is ignored (crash recovery);
/// corrupt lines elsewhere fail closed.
pub fn replay_events(path: &std::path::Path) -> Result<Vec<HarnessEvent>, HarnessError> {
    let bytes = std::fs::read(path).map_err(|_| HarnessError::LogIo)?;
    let text = String::from_utf8(bytes).map_err(|_| HarnessError::LogCorrupt)?;
    let lines: Vec<&str> = text.lines().collect();
    let mut events = Vec::new();
    for (index, line) in lines.iter().enumerate() {
        if line.trim().is_empty() {
            continue;
        }
        match serde_json::from_str::<HarnessEvent>(line) {
            Ok(event) => events.push(event),
            Err(_) if index + 1 == lines.len() => break,
            Err(_) => return Err(HarnessError::LogCorrupt),
        }
    }
    Ok(events)
}

/// Extract the most recent checkpoint from an event log.
#[must_use]
pub fn last_checkpoint(events: &[HarnessEvent]) -> Option<Checkpoint> {
    events.iter().rev().find_map(|event| match event {
        HarnessEvent::Checkpoint { checkpoint } => Some(checkpoint.clone()),
        _ => None,
    })
}
