//! Tool contracts, minimal JSON-schema validation and the tool registry.
//!
//! Tools are the only place where the harness touches the outside world, so
//! the boundary is deliberately narrow: a tool declares a small input schema,
//! a side-effect class, and an invoke function. Arguments are validated
//! before invocation and the harness authorizes every call separately.

use std::collections::BTreeMap;
use std::fmt;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::cancel::CancelToken;
use crate::error::bounded_detail;
use crate::{
    MAX_ARGUMENTS_BYTES, MAX_CALL_ID_BYTES, MAX_SCHEMA_FIELDS, MAX_TOOL_DESCRIPTION_BYTES,
    MAX_TOOL_NAME_BYTES, MAX_TOOL_OUTPUT_BYTES,
};

/// Maximum JSON nesting depth accepted for tool arguments.
pub const MAX_ARGUMENT_DEPTH: usize = 64;
/// Maximum number of JSON nodes accepted for tool arguments.
pub const MAX_ARGUMENT_NODES: usize = 10_000;
/// Maximum number of tools registrable in one registry.
pub const MAX_TOOLS: usize = 64;

/// How a tool affects the world; drives retry safety.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SideEffectClass {
    /// Observes state only; safe to repeat.
    ReadOnly,
    /// Writes state but repeating the same call is harmless.
    IdempotentWrite,
    /// Repeating the call can duplicate an effect; never retried blindly.
    NonIdempotentWrite,
}

/// One required string field in a minimal input schema.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StringField {
    /// Field name; validated when the schema is constructed.
    pub name: String,
    /// Inclusive minimum length in UTF-8 bytes.
    pub min_len: usize,
    /// Inclusive maximum length in UTF-8 bytes.
    pub max_len: usize,
}

impl StringField {
    /// Create a required string field with a byte length cap.
    #[must_use]
    pub fn new(name: impl Into<String>, max_len: usize) -> Self {
        Self {
            name: name.into(),
            min_len: 0,
            max_len,
        }
    }

    /// Set a minimum byte length.
    #[must_use]
    pub fn with_min_len(mut self, min_len: usize) -> Self {
        self.min_len = min_len;
        self
    }
}

/// Minimal JSON-schema subset: a flat object of required string fields.
///
/// This is intentionally not a general JSON-schema implementation. It covers
/// the common case (named string arguments with length caps) and rejects
/// everything it does not understand.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InputSchema {
    /// Required string fields.
    pub fields: Vec<StringField>,
    /// Whether unknown object keys are allowed (defaults to `false`).
    pub additional_properties: bool,
}

impl InputSchema {
    /// Build a schema that rejects unknown properties.
    #[must_use]
    pub fn new(fields: Vec<StringField>) -> Self {
        Self {
            fields,
            additional_properties: false,
        }
    }

    /// Reject malformed field declarations.
    pub fn validate(&self) -> Result<(), ToolRegistryError> {
        if self.fields.len() > MAX_SCHEMA_FIELDS {
            return Err(ToolRegistryError::InvalidSpec {
                reason: "too_many_schema_fields".to_string(),
            });
        }
        for field in &self.fields {
            if !valid_identifier(&field.name) {
                return Err(ToolRegistryError::InvalidSpec {
                    reason: "invalid_field_name".to_string(),
                });
            }
            if field.max_len == 0 || field.min_len > field.max_len {
                return Err(ToolRegistryError::InvalidSpec {
                    reason: "invalid_field_length".to_string(),
                });
            }
        }
        Ok(())
    }
}

/// Declarative description of a tool, shown to the model.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolSpec {
    /// Stable tool name used in model tool calls.
    pub name: String,
    /// Short human/model readable description.
    pub description: String,
    /// Minimal validated input schema.
    pub input_schema: InputSchema,
}

impl ToolSpec {
    /// Construct and validate a tool specification.
    pub fn new(
        name: impl Into<String>,
        description: impl Into<String>,
        input_schema: InputSchema,
    ) -> Result<Self, ToolRegistryError> {
        let spec = Self {
            name: name.into(),
            description: description.into(),
            input_schema,
        };
        spec.validate()?;
        Ok(spec)
    }

    /// Re-validate a specification, including one returned by a tool.
    pub fn validate(&self) -> Result<(), ToolRegistryError> {
        if !valid_identifier(&self.name) {
            return Err(ToolRegistryError::InvalidSpec {
                reason: "invalid_tool_name".to_string(),
            });
        }
        if self.description.len() > MAX_TOOL_DESCRIPTION_BYTES {
            return Err(ToolRegistryError::InvalidSpec {
                reason: "tool_description_too_long".to_string(),
            });
        }
        self.input_schema.validate()
    }
}

/// Output of a successful tool invocation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolOutput {
    /// Bounded textual content returned to the model.
    pub content: String,
}

impl ToolOutput {
    /// Construct output, rejecting content above the retention bound.
    pub fn new(content: impl Into<String>) -> Result<Self, ToolError> {
        let content = content.into();
        if content.len() > MAX_TOOL_OUTPUT_BYTES {
            return Err(ToolError::Failed {
                code: "output_too_large",
                message: format!("tool output exceeds {MAX_TOOL_OUTPUT_BYTES} bytes"),
            });
        }
        Ok(Self { content })
    }
}

/// Structured failure returned by a tool.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ToolError {
    /// Arguments were rejected before invocation.
    InvalidArguments {
        /// Stable code such as `missing_field`.
        code: &'static str,
        /// Bounded explanation.
        message: String,
    },
    /// The requested tool does not exist.
    NotFound {
        /// Requested tool name.
        name: String,
    },
    /// Authorization denied the call.
    Denied {
        /// Bounded reason from the authorizer.
        reason: String,
    },
    /// The side effect may or may not have happened.
    Ambiguous {
        /// Bounded explanation.
        message: String,
    },
    /// The tool failed without ambiguity about side effects.
    Failed {
        /// Stable code such as `io_error`.
        code: &'static str,
        /// Bounded explanation.
        message: String,
    },
}

impl ToolError {
    /// Stable machine-readable code.
    #[must_use]
    pub fn code(&self) -> &'static str {
        match self {
            Self::InvalidArguments { code, .. } => code,
            Self::NotFound { .. } => "unknown_tool",
            Self::Denied { .. } => "denied",
            Self::Ambiguous { .. } => "ambiguous_side_effect",
            Self::Failed { code, .. } => code,
        }
    }

    /// Whether a retry could plausibly succeed. Retry policy is applied by
    /// the harness on top of this hint and the tool's side-effect class.
    #[must_use]
    pub fn is_retryable(&self) -> bool {
        matches!(self, Self::Ambiguous { .. } | Self::Failed { .. })
    }

    /// Build an ambiguous failure with a bounded message.
    #[must_use]
    pub fn ambiguous(message: impl AsRef<str>) -> Self {
        Self::Ambiguous {
            message: bounded_detail(message.as_ref()),
        }
    }

    /// Build a plain failure with a bounded message.
    #[must_use]
    pub fn failed(code: &'static str, message: impl AsRef<str>) -> Self {
        Self::Failed {
            code,
            message: bounded_detail(message.as_ref()),
        }
    }
}

impl fmt::Display for ToolError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidArguments { code, message } => write!(f, "{code}: {message}"),
            Self::NotFound { name } => write!(f, "unknown_tool: {name}"),
            Self::Denied { reason } => write!(f, "denied: {reason}"),
            Self::Ambiguous { message } => write!(f, "ambiguous_side_effect: {message}"),
            Self::Failed { code, message } => write!(f, "{code}: {message}"),
        }
    }
}

impl std::error::Error for ToolError {}

/// Per-call context handed to a tool.
#[derive(Debug, Clone)]
pub struct ToolContext {
    call_id: String,
    cancel: CancelToken,
}

impl ToolContext {
    /// Construct a context; `call_id` is validated by the harness first.
    #[must_use]
    pub fn new(call_id: impl Into<String>, cancel: CancelToken) -> Self {
        Self {
            call_id: call_id.into(),
            cancel,
        }
    }

    /// Identifier of the model tool call being executed.
    #[must_use]
    pub fn call_id(&self) -> &str {
        &self.call_id
    }

    /// Cooperative cancellation token for long-running tools.
    #[must_use]
    pub fn cancel_token(&self) -> &CancelToken {
        &self.cancel
    }
}

/// A capability exposed to the model.
pub trait Tool {
    /// Stable tool name.
    fn name(&self) -> &str;

    /// Declarative spec including the input schema.
    fn spec(&self) -> ToolSpec;

    /// Side-effect classification used for retry decisions.
    fn side_effect_class(&self) -> SideEffectClass;

    /// Execute the tool. Implementations must not panic on untrusted input.
    fn invoke(&self, args: &Value, ctx: &ToolContext) -> Result<ToolOutput, ToolError>;
}

/// Registry errors, all fail-closed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ToolRegistryError {
    /// The tool name violates the identifier rule.
    InvalidName,
    /// The spec is malformed or exceeds a documented bound.
    InvalidSpec {
        /// Stable reason code.
        reason: String,
    },
    /// A tool with this name is already registered.
    Duplicate,
    /// The registry reached [`MAX_TOOLS`].
    TooManyTools,
}

impl fmt::Display for ToolRegistryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidName => write!(f, "invalid tool name"),
            Self::InvalidSpec { reason } => write!(f, "invalid tool spec: {reason}"),
            Self::Duplicate => write!(f, "duplicate tool name"),
            Self::TooManyTools => write!(f, "too many tools"),
        }
    }
}

impl std::error::Error for ToolRegistryError {}

/// Owned collection of tools keyed by name.
#[derive(Default)]
pub struct ToolRegistry {
    tools: BTreeMap<String, Box<dyn Tool>>,
}

impl fmt::Debug for ToolRegistry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ToolRegistry")
            .field("names", &self.names())
            .finish()
    }
}

impl ToolRegistry {
    /// Create an empty registry.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Register a tool after validating its name and spec.
    pub fn register(&mut self, tool: Box<dyn Tool>) -> Result<(), ToolRegistryError> {
        let name = tool.name();
        if !valid_identifier(name) {
            return Err(ToolRegistryError::InvalidName);
        }
        let spec = tool.spec();
        if spec.name != name {
            return Err(ToolRegistryError::InvalidSpec {
                reason: "spec_name_mismatch".to_string(),
            });
        }
        spec.validate()?;
        if self.tools.contains_key(name) {
            return Err(ToolRegistryError::Duplicate);
        }
        if self.tools.len() >= MAX_TOOLS {
            return Err(ToolRegistryError::TooManyTools);
        }
        self.tools.insert(name.to_string(), tool);
        Ok(())
    }

    /// Look up a tool by name.
    #[must_use]
    pub fn get(&self, name: &str) -> Option<&dyn Tool> {
        self.tools.get(name).map(AsRef::as_ref)
    }

    /// Sorted tool names for provider requests and tests.
    #[must_use]
    pub fn names(&self) -> Vec<String> {
        self.tools.keys().cloned().collect()
    }

    /// Sorted specs for provider requests.
    #[must_use]
    pub fn specs(&self) -> Vec<ToolSpec> {
        self.tools.values().map(|tool| tool.spec()).collect()
    }

    /// Number of registered tools.
    #[must_use]
    pub fn len(&self) -> usize {
        self.tools.len()
    }

    /// Whether the registry is empty.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.tools.is_empty()
    }
}

/// Validate a tool/field identifier: ASCII alphanumeric start, then
/// alphanumeric, `_`, `-` or `.`, at most [`MAX_TOOL_NAME_BYTES`].
#[must_use]
pub fn valid_identifier(name: &str) -> bool {
    if name.is_empty() || name.len() > MAX_TOOL_NAME_BYTES {
        return false;
    }
    let mut chars = name.chars();
    match chars.next() {
        Some(first) if first.is_ascii_alphanumeric() => {}
        _ => return false,
    }
    chars.all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.'))
}

/// Validate tool arguments against a minimal input schema.
///
/// Returns a [`ToolError::InvalidArguments`] with a stable code on any
/// violation. Never panics and never executes the tool.
pub fn validate_arguments(schema: &InputSchema, args: &Value) -> Result<(), ToolError> {
    if !matches!(args, Value::Object(_)) {
        return Err(invalid("not_object", "arguments must be a JSON object"));
    }
    check_value_bounds(args)?;
    let object = match args {
        Value::Object(map) => map,
        _ => return Err(invalid("not_object", "arguments must be a JSON object")),
    };
    if !schema.additional_properties && object.len() > schema.fields.len() {
        for key in object.keys() {
            if !schema.fields.iter().any(|field| field.name == *key) {
                return Err(invalid("unknown_field", format!("unknown field {key}")));
            }
        }
    }
    for field in &schema.fields {
        let Some(value) = object.get(&field.name) else {
            return Err(invalid(
                "missing_field",
                format!("missing field {}", field.name),
            ));
        };
        let Value::String(text) = value else {
            return Err(invalid(
                "wrong_type",
                format!("field {} must be a string", field.name),
            ));
        };
        if text.len() > field.max_len {
            return Err(invalid(
                "too_long",
                format!("field {} exceeds {} bytes", field.name, field.max_len),
            ));
        }
        if text.len() < field.min_len {
            return Err(invalid(
                "too_short",
                format!("field {} is shorter than {} bytes", field.name, field.min_len),
            ));
        }
    }
    Ok(())
}

fn invalid(code: &'static str, message: impl Into<String>) -> ToolError {
    let message = message.into();
    ToolError::InvalidArguments {
        code,
        message: bounded_detail(&message),
    }
}

fn check_value_bounds(value: &Value) -> Result<(), ToolError> {
    let mut stack = vec![(value, 1usize)];
    let mut nodes = 0usize;
    while let Some((node, depth)) = stack.pop() {
        nodes = nodes.saturating_add(1);
        if nodes > MAX_ARGUMENT_NODES {
            return Err(invalid("too_large", "too many JSON nodes"));
        }
        if depth > MAX_ARGUMENT_DEPTH {
            return Err(invalid("too_deep", "JSON nesting is too deep"));
        }
        match node {
            Value::Object(map) => {
                for (key, child) in map {
                    if key.len() > MAX_CALL_ID_BYTES {
                        return Err(invalid("too_large", "JSON key is too long"));
                    }
                    stack.push((child, depth.saturating_add(1)));
                }
            }
            Value::Array(items) => {
                for child in items {
                    stack.push((child, depth.saturating_add(1)));
                }
            }
            Value::String(text) if text.len() > MAX_ARGUMENTS_BYTES => {
                return Err(invalid("too_long", "JSON string is too long"));
            }
            _ => {}
        }
    }
    let serialized = serde_json::to_vec(value)
        .map_err(|_| invalid("invalid_json", "arguments could not be serialized"))?;
    if serialized.len() > MAX_ARGUMENTS_BYTES {
        return Err(invalid("too_large", "arguments exceed the size limit"));
    }
    Ok(())
}
