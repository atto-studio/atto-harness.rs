//! Integration tests for the model-independent harness loop.

use atto_harness::{
    append_event, last_checkpoint, replay_events, AllowList, Authorizer, Budget, CancelToken,
    Clock, Decision, DenyAll, FakeClock, Harness, HarnessEvent, Message, ProviderEvent, RunStatus,
    ScriptedProvider, SideEffect, Tool, ToolContext, ToolError, ToolRegistry, ToolRequest,
};
use std::collections::VecDeque;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

struct ScriptedTool {
    name: String,
    side_effect: SideEffect,
    results: Mutex<VecDeque<Result<String, ToolError>>>,
    invocations: AtomicUsize,
}

impl ScriptedTool {
    fn new(name: &str, side_effect: SideEffect, results: Vec<Result<String, ToolError>>) -> Self {
        Self {
            name: name.into(),
            side_effect,
            results: Mutex::new(results.into()),
            invocations: AtomicUsize::new(0),
        }
    }

    fn invocations(&self) -> usize {
        self.invocations.load(Ordering::SeqCst)
    }
}

impl Tool for ScriptedTool {
    fn name(&self) -> &str {
        &self.name
    }

    fn side_effect(&self) -> SideEffect {
        self.side_effect
    }

    fn invoke(
        &self,
        _arguments: &serde_json::Value,
        _ctx: &ToolContext,
    ) -> Result<String, ToolError> {
        self.invocations.fetch_add(1, Ordering::SeqCst);
        self.results
            .lock()
            .ok()
            .and_then(|mut results| results.pop_front())
            .unwrap_or(Err(ToolError::Failed))
    }
}

fn registry(tools: Vec<Arc<ScriptedTool>>) -> ToolRegistry {
    let mut registry = ToolRegistry::new();
    for tool in tools {
        registry
            .register(Box::new(SharedTool(tool)))
            .expect("register");
    }
    registry
}

struct SharedTool(Arc<ScriptedTool>);

impl Tool for SharedTool {
    fn name(&self) -> &str {
        self.0.name()
    }
    fn side_effect(&self) -> SideEffect {
        self.0.side_effect()
    }
    fn invoke(
        &self,
        arguments: &serde_json::Value,
        ctx: &ToolContext,
    ) -> Result<String, ToolError> {
        self.0.invoke(arguments, ctx)
    }
}

fn allow(names: &[&str]) -> Box<dyn Authorizer> {
    Box::new(AllowList::new(
        names.iter().map(|name| (*name).into()).collect(),
    ))
}

fn tool_call(id: &str, name: &str) -> ProviderEvent {
    ProviderEvent::ToolCall {
        id: id.into(),
        name: name.into(),
        arguments: serde_json::json!({"path": "src/main.rs"}),
    }
}

fn done_turn(events: Vec<ProviderEvent>) -> Vec<ProviderEvent> {
    let mut events = events;
    events.push(ProviderEvent::Done);
    events
}

fn harness(
    budget: Budget,
    registry: ToolRegistry,
    authorizer: Box<dyn Authorizer>,
    clock: Box<dyn Clock>,
    cancel: CancelToken,
) -> Harness {
    Harness::new(budget, clock, cancel, registry, authorizer).expect("harness")
}

#[test]
fn completes_multi_step_tool_loop() {
    let tool = Arc::new(ScriptedTool::new(
        "read_file",
        SideEffect::ReadOnly,
        vec![Ok("contents".into())],
    ));
    let provider = ScriptedProvider::new(vec![
        done_turn(vec![
            ProviderEvent::TextDelta {
                text: "checking".into(),
            },
            tool_call("call-1", "read_file"),
        ]),
        done_turn(vec![ProviderEvent::TextDelta {
            text: " finished".into(),
        }]),
    ]);
    let mut provider = provider;
    let report = harness(
        Budget::default(),
        registry(vec![tool.clone()]),
        allow(&["read_file"]),
        Box::new(FakeClock::new(0)),
        CancelToken::new(),
    )
    .run(&mut provider, "review the file");
    assert_eq!(report.status, RunStatus::Completed);
    assert_eq!(report.turns, 2);
    assert_eq!(report.tool_calls, 1);
    assert_eq!(tool.invocations(), 1);
    assert!(report.text.contains("checking"));
    assert!(report.text.contains("finished"));
    assert!(report.events.iter().any(|event| matches!(
        event,
        HarnessEvent::ToolCompleted { call_id } if call_id == "call-1"
    )));
}

#[test]
fn denied_tool_is_never_invoked() {
    let tool = Arc::new(ScriptedTool::new(
        "write_file",
        SideEffect::IdempotentWrite,
        vec![Ok("written".into())],
    ));
    let provider = ScriptedProvider::new(vec![done_turn(vec![tool_call("call-1", "write_file")])]);
    let mut provider = provider;
    let report = harness(
        Budget::default(),
        registry(vec![tool.clone()]),
        Box::new(DenyAll),
        Box::new(FakeClock::new(0)),
        CancelToken::new(),
    )
    .run(&mut provider, "write");
    assert_eq!(report.status, RunStatus::Completed);
    assert_eq!(report.tool_calls, 0);
    assert_eq!(tool.invocations(), 0);
    assert!(report
        .events
        .iter()
        .any(|event| matches!(event, HarnessEvent::ToolDenied { .. })));
}

#[test]
fn malformed_arguments_do_not_execute() {
    let tool = Arc::new(ScriptedTool::new(
        "read_file",
        SideEffect::ReadOnly,
        vec![Ok("contents".into())],
    ));
    let provider = ScriptedProvider::new(vec![done_turn(vec![ProviderEvent::ToolCall {
        id: "call-1".into(),
        name: "read_file".into(),
        arguments: serde_json::json!("not an object"),
    }])]);
    let mut provider = provider;
    let report = harness(
        Budget::default(),
        registry(vec![tool.clone()]),
        allow(&["read_file"]),
        Box::new(FakeClock::new(0)),
        CancelToken::new(),
    )
    .run(&mut provider, "read");
    assert_eq!(tool.invocations(), 0);
    assert!(report.events.iter().any(|event| matches!(
        event,
        HarnessEvent::ToolFailed { code, .. } if code == "malformed_arguments"
    )));
}

#[test]
fn unknown_tool_fails_closed() {
    let provider = ScriptedProvider::new(vec![done_turn(vec![tool_call("call-1", "missing")])]);
    let mut provider = provider;
    let report = harness(
        Budget::default(),
        ToolRegistry::new(),
        allow(&["missing"]),
        Box::new(FakeClock::new(0)),
        CancelToken::new(),
    )
    .run(&mut provider, "go");
    assert!(report.events.iter().any(|event| matches!(
        event,
        HarnessEvent::ToolFailed { code, .. } if code == "unknown_tool"
    )));
}

#[test]
fn wall_clock_budget_is_enforced() {
    struct StepClock(AtomicU64);
    impl Clock for StepClock {
        fn now_ms(&self) -> u64 {
            self.0.fetch_add(1_000, Ordering::SeqCst)
        }
    }
    let budget = Budget {
        max_wall_ms: 10,
        ..Budget::default()
    };
    let provider = ScriptedProvider::new(vec![done_turn(vec![])]);
    let mut provider = provider;
    let report = harness(
        budget,
        ToolRegistry::new(),
        allow(&[]),
        Box::new(StepClock(AtomicU64::new(0))),
        CancelToken::new(),
    )
    .run(&mut provider, "go");
    assert_eq!(report.status, RunStatus::TimedOut);
    assert_eq!(report.turns, 0);
}

#[test]
fn cancellation_before_run_stops_immediately() {
    let cancel = CancelToken::new();
    cancel.cancel();
    let provider = ScriptedProvider::new(vec![done_turn(vec![])]);
    let mut provider = provider;
    let report = harness(
        Budget::default(),
        ToolRegistry::new(),
        allow(&[]),
        Box::new(FakeClock::new(0)),
        cancel,
    )
    .run(&mut provider, "go");
    assert_eq!(report.status, RunStatus::Cancelled);
    assert_eq!(report.turns, 0);
}

#[test]
fn ambiguous_non_idempotent_side_effect_is_not_retried() {
    let tool = Arc::new(ScriptedTool::new(
        "publish",
        SideEffect::NonIdempotentWrite,
        vec![Err(ToolError::Ambiguous), Ok("should not run".into())],
    ));
    let provider = ScriptedProvider::new(vec![done_turn(vec![tool_call("call-1", "publish")])]);
    let mut provider = provider;
    let report = harness(
        Budget::default(),
        registry(vec![tool.clone()]),
        allow(&["publish"]),
        Box::new(FakeClock::new(0)),
        CancelToken::new(),
    )
    .run(&mut provider, "publish");
    assert_eq!(report.status, RunStatus::Failed);
    assert_eq!(tool.invocations(), 1);
    assert!(report
        .events
        .iter()
        .any(|event| matches!(event, HarnessEvent::RetrySkipped { .. })));
}

#[test]
fn idempotent_tool_is_retried_within_budget() {
    let tool = Arc::new(ScriptedTool::new(
        "write_file",
        SideEffect::IdempotentWrite,
        vec![Err(ToolError::Failed), Ok("written".into())],
    ));
    let provider = ScriptedProvider::new(vec![done_turn(vec![tool_call("call-1", "write_file")])]);
    let mut provider = provider;
    let report = harness(
        Budget::default(),
        registry(vec![tool.clone()]),
        allow(&["write_file"]),
        Box::new(FakeClock::new(0)),
        CancelToken::new(),
    )
    .run(&mut provider, "write");
    assert_eq!(report.status, RunStatus::Completed);
    assert_eq!(tool.invocations(), 2);
    assert!(report
        .events
        .iter()
        .any(|event| matches!(event, HarnessEvent::ToolRetried { attempt: 1, .. })));
}

#[test]
fn tool_call_budget_is_enforced() {
    let tool = Arc::new(ScriptedTool::new(
        "read_file",
        SideEffect::ReadOnly,
        vec![Ok("a".into()), Ok("b".into())],
    ));
    let budget = Budget {
        max_tool_calls: 1,
        ..Budget::default()
    };
    let provider = ScriptedProvider::new(vec![done_turn(vec![
        tool_call("call-1", "read_file"),
        tool_call("call-2", "read_file"),
    ])]);
    let mut provider = provider;
    let report = harness(
        budget,
        registry(vec![tool.clone()]),
        allow(&["read_file"]),
        Box::new(FakeClock::new(0)),
        CancelToken::new(),
    )
    .run(&mut provider, "read");
    assert_eq!(report.status, RunStatus::BudgetExhausted);
    assert_eq!(tool.invocations(), 1);
}

#[test]
fn token_budget_is_enforced() {
    let budget = Budget {
        max_total_tokens: 10,
        ..Budget::default()
    };
    let provider = ScriptedProvider::new(vec![done_turn(vec![ProviderEvent::Usage {
        input: 8,
        output: 8,
    }])]);
    let mut provider = provider;
    let report = harness(
        budget,
        ToolRegistry::new(),
        allow(&[]),
        Box::new(FakeClock::new(0)),
        CancelToken::new(),
    )
    .run(&mut provider, "go");
    assert_eq!(report.status, RunStatus::BudgetExhausted);
}

#[test]
fn event_log_round_trips_and_ignores_truncated_tail() {
    let dir = std::env::temp_dir().join(format!(
        "atto-harness-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0)
    ));
    std::fs::create_dir_all(&dir).expect("temp dir");
    let path = dir.join("events.jsonl");
    append_event(&path, &HarnessEvent::TurnStarted { turn: 0 }).expect("append");
    append_event(
        &path,
        &HarnessEvent::Checkpoint {
            checkpoint: atto_harness::Checkpoint {
                turn: 1,
                tool_calls: 0,
                tokens: 0,
                messages: vec![Message::new("user", "hi").expect("message")],
                text: "hi".into(),
            },
        },
    )
    .expect("append");
    let mut bytes = std::fs::read(&path).expect("read");
    bytes.extend_from_slice(b"{\"type\":\"turn_sta");
    std::fs::write(&path, bytes).expect("write");
    let events = replay_events(&path).expect("replay");
    assert_eq!(events.len(), 2);
    let checkpoint = last_checkpoint(&events).expect("checkpoint");
    assert_eq!(checkpoint.turn, 1);

    std::fs::write(&path, b"{corrupt}\n{\"type\":\"cancelled\"}\n").expect("write");
    assert!(replay_events(&path).is_err());
    std::fs::remove_dir_all(&dir).ok();
}

#[test]
fn report_is_json_round_trippable() {
    let provider = ScriptedProvider::new(vec![done_turn(vec![ProviderEvent::TextDelta {
        text: "ok".into(),
    }])]);
    let mut provider = provider;
    let report = harness(
        Budget::default(),
        ToolRegistry::new(),
        allow(&[]),
        Box::new(FakeClock::new(0)),
        CancelToken::new(),
    )
    .run(&mut provider, "go");
    let json = serde_json::to_string(&report).expect("serialize");
    let decoded: atto_harness::HarnessReport = serde_json::from_str(&json).expect("deserialize");
    assert_eq!(decoded, report);
}

#[test]
fn authorizer_receives_exact_request() {
    struct Recorder(Mutex<Vec<String>>);
    impl Authorizer for Recorder {
        fn authorize(&self, request: &ToolRequest) -> Decision {
            if let Ok(mut calls) = self.0.lock() {
                calls.push(request.name.clone());
            }
            Decision::Allow
        }
    }
    let recorder = Arc::new(Recorder(Mutex::new(Vec::new())));
    struct SharedRecorder(Arc<Recorder>);
    impl Authorizer for SharedRecorder {
        fn authorize(&self, request: &ToolRequest) -> Decision {
            self.0.authorize(request)
        }
    }
    let tool = Arc::new(ScriptedTool::new(
        "read_file",
        SideEffect::ReadOnly,
        vec![Ok("ok".into())],
    ));
    let provider = ScriptedProvider::new(vec![done_turn(vec![tool_call("call-1", "read_file")])]);
    let mut provider = provider;
    let _ = harness(
        Budget::default(),
        registry(vec![tool]),
        Box::new(SharedRecorder(recorder.clone())),
        Box::new(FakeClock::new(0)),
        CancelToken::new(),
    )
    .run(&mut provider, "go");
    assert_eq!(
        recorder
            .0
            .lock()
            .map(|calls| calls.clone())
            .unwrap_or_default(),
        vec!["read_file".to_string()]
    );
}

#[test]
fn prototype_proposal_cancellation_and_budget_precede_inference() {
    use atto_harness::{propose, Stop};

    let mut model = std::iter::once("abc".to_owned());
    let mut budget = 1;
    assert_eq!(
        propose(&mut model, 1, 0, false, &mut budget, 2),
        Err(Stop::Cancelled)
    );
    assert_eq!(
        propose(&mut model, 1, 0, true, &mut budget, 2),
        Err(Stop::TooLarge)
    );
    assert_eq!(
        propose(&mut model, 1, 0, true, &mut budget, 2),
        Err(Stop::Budget)
    );
}
