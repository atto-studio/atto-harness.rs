//! Structured error types for the harness core.
//!
//! Errors carry a stable machine-readable code plus a short, bounded human
//! message. Messages never contain raw credentials and are truncated before
//! they can be logged, so untrusted provider/tool text cannot flood logs.

use std::fmt;

use crate::provider::ProviderErrorKind;

/// Maximum number of characters retained from an untrusted detail message.
pub const MAX_ERROR_DETAIL_CHARS: usize = 240;

/// Truncate an untrusted detail string to a bounded, single-line form.
pub(crate) fn bounded_detail(input: &str) -> String {
    let mut out = String::with_capacity(input.len().min(MAX_ERROR_DETAIL_CHARS));
    for ch in input.chars().take(MAX_ERROR_DETAIL_CHARS) {
        if ch == '\n' || ch == '\r' || ch == '\t' {
            out.push(' ');
        } else if ch.is_control() {
            out.push('?');
        } else {
            out.push(ch);
        }
    }
    out
}

/// Errors produced by the harness itself (configuration, logging, plumbing).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HarnessError {
    /// Input violated a documented bound or identifier rule.
    InvalidInput {
        /// Stable error code, for example `invalid_run_id`.
        code: &'static str,
        /// Bounded human-readable explanation.
        message: String,
    },
    /// The append-only event log could not be written or replayed.
    EventLog {
        /// Bounded human-readable explanation.
        message: String,
    },
    /// The configured provider failed before returning a script.
    Provider {
        /// Stable provider error kind.
        kind: ProviderErrorKind,
    },
}

impl HarnessError {
    /// Construct an invalid-input error with a bounded message.
    #[must_use]
    pub fn invalid(code: &'static str, message: impl AsRef<str>) -> Self {
        Self::InvalidInput {
            code,
            message: bounded_detail(message.as_ref()),
        }
    }

    /// Stable machine-readable code for this error.
    #[must_use]
    pub fn code(&self) -> &'static str {
        match self {
            Self::InvalidInput { code, .. } => code,
            Self::EventLog { .. } => "event_log_error",
            Self::Provider { .. } => "provider_error",
        }
    }
}

impl fmt::Display for HarnessError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidInput { code, message } => write!(f, "{code}: {message}"),
            Self::EventLog { message } => write!(f, "event_log_error: {message}"),
            Self::Provider { kind } => write!(f, "provider_error: {kind}"),
        }
    }
}

impl std::error::Error for HarnessError {}

/// Errors from appending to or replaying a JSONL event log.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LogError {
    /// Underlying filesystem failure; message is bounded.
    Io(String),
    /// A complete line could not be parsed as a harness event.
    CorruptLine {
        /// One-based line number of the corrupt record.
        line: usize,
    },
    /// A single serialized event exceeded the per-line bound.
    LineTooLarge,
    /// The configured maximum event count was reached.
    Full,
    /// The log as a whole exceeded the replay bound.
    TooLarge,
}

impl LogError {
    /// Stable machine-readable code.
    #[must_use]
    pub fn code(&self) -> &'static str {
        match self {
            Self::Io(_) => "log_io",
            Self::CorruptLine { .. } => "log_corrupt_line",
            Self::LineTooLarge => "log_line_too_large",
            Self::Full => "log_full",
            Self::TooLarge => "log_too_large",
        }
    }
}

impl fmt::Display for LogError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(message) => write!(f, "log_io: {message}"),
            Self::CorruptLine { line } => write!(f, "log_corrupt_line: line {line}"),
            Self::LineTooLarge => write!(f, "log_line_too_large"),
            Self::Full => write!(f, "log_full"),
            Self::TooLarge => write!(f, "log_too_large"),
        }
    }
}

impl std::error::Error for LogError {}
