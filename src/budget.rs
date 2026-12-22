//! Run budgets and recorded usage.

use serde::{Deserialize, Serialize};

use crate::error::HarnessError;

/// Hard limits applied by the harness loop between steps.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Budget {
    /// Maximum number of model calls in the run.
    pub max_turns: u32,
    /// Maximum number of tool calls (including rejected ones) in the run.
    pub max_tool_calls: u32,
    /// Maximum total tokens (input plus output) reported by the provider.
    pub max_total_tokens: u64,
    /// Maximum wall-clock milliseconds for the run.
    pub max_wall_ms: u64,
}

impl Default for Budget {
    fn default() -> Self {
        Self {
            max_turns: 16,
            max_tool_calls: 32,
            max_total_tokens: 100_000,
            max_wall_ms: 120_000,
        }
    }
}

impl Budget {
    /// Reject limits that would make a run impossible to make progress.
    ///
    /// A zero limit is rejected explicitly instead of being treated as
    /// "unlimited", because fail-closed is the only safe default.
    pub fn validate(&self) -> Result<(), HarnessError> {
        if self.max_turns == 0 {
            return Err(HarnessError::invalid("invalid_budget", "max_turns must be >= 1"));
        }
        if self.max_tool_calls == 0 && self.max_turns == 0 {
            return Err(HarnessError::invalid("invalid_budget", "budget is empty"));
        }
        if self.max_wall_ms == 0 {
            return Err(HarnessError::invalid("invalid_budget", "max_wall_ms must be >= 1"));
        }
        Ok(())
    }
}

/// Usage accumulated during a run; also stored inside checkpoints.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BudgetUsage {
    /// Number of model calls started.
    pub turns: u32,
    /// Number of tool calls requested by the model.
    pub tool_calls: u32,
    /// Total tokens reported so far.
    pub total_tokens: u64,
    /// Wall-clock milliseconds elapsed according to the injected clock.
    pub elapsed_ms: u64,
}
