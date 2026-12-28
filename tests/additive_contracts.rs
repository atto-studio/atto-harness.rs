//! Additive contract tests for `atto-harness` (public API only, no new deps).

use atto_harness::{
    append_event, last_checkpoint, replay_events, Budget, CancelToken, Checkpoint, DenyAll,
    FakeClock, Harness, HarnessEvent, Message, Provider, ProviderEvent, RunStatus,
    ScriptedProvider, ToolRegistry,
};
use std::path::PathBuf;

fn temp_path(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "atto-harness-additive-{tag}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0)
    ));
    std::fs::create_dir_all(&dir).expect("temp dir");
    dir.join("events.jsonl")
}

fn harness() -> Harness {
    Harness::new(
        Budget::default(),
        Box::new(FakeClock::new(0)),
        CancelToken::new(),
        ToolRegistry::new(),
        Box::new(DenyAll),
    )
    .expect("harness")
}

#[test]
fn budget_validation_rejects_zero_and_excessive_retries() {
    Budget::default().validate().expect("default budget");
    assert!(Budget {
        max_turns: 0,
        ..Budget::default()
    }
    .validate()
    .is_err());
    assert!(Budget {
        max_wall_ms: 0,
        ..Budget::default()
    }
    .validate()
    .is_err());
    assert!(Budget {
        max_retries: 9,
        ..Budget::default()
    }
    .validate()
    .is_err());
    Budget {
        max_retries: 8,
        ..Budget::default()
    }
    .validate()
    .expect("8 retries allowed");
}

#[test]
fn message_rejects_unknown_roles_and_oversize_content() {
    assert!(Message::new("user", "hi").is_ok());
    assert!(Message::new("admin", "hi").is_err());
    assert!(Message::new("user", "x".repeat(65_537)).is_err());
}

#[test]
fn scripted_provider_consumes_turns_in_order() {
    // Turns advance only on Done/Error, so a turn must end with Done.
    let mut provider = ScriptedProvider::new(vec![
        vec![
            ProviderEvent::TextDelta {
                text: "hi".to_string(),
            },
            ProviderEvent::Done,
        ],
        vec![ProviderEvent::Done],
    ]);
    assert_eq!(
        provider.next_event(&[]),
        Some(ProviderEvent::TextDelta {
            text: "hi".to_string()
        })
    );
    assert_eq!(provider.next_event(&[]), Some(ProviderEvent::Done));
    assert_eq!(provider.turns_consumed(), 1);
    assert_eq!(provider.next_event(&[]), Some(ProviderEvent::Done));
    assert_eq!(provider.next_event(&[]), None);
}

#[test]
fn harness_completes_text_only_run() {
    let mut provider = ScriptedProvider::new(vec![vec![
        ProviderEvent::TextDelta {
            text: "hello ".to_string(),
        },
        ProviderEvent::TextDelta {
            text: "world".to_string(),
        },
        ProviderEvent::Done,
    ]]);
    let report = harness().run(&mut provider, "say hi");
    assert_eq!(report.status, RunStatus::Completed);
    assert_eq!(report.text, "hello world");
    assert!(report
        .events
        .iter()
        .any(|e| matches!(e, HarnessEvent::TurnStarted { turn: 0 })));
}

#[test]
fn harness_cancelled_before_start_reports_cancelled() {
    let token = CancelToken::new();
    token.cancel();
    let h = Harness::new(
        Budget::default(),
        Box::new(FakeClock::new(0)),
        token,
        ToolRegistry::new(),
        Box::new(DenyAll),
    )
    .expect("harness");
    let mut provider = ScriptedProvider::new(vec![vec![ProviderEvent::Done]]);
    let report = h.run(&mut provider, "hi");
    assert_eq!(report.status, RunStatus::Cancelled);
}

#[test]
fn event_log_round_trips_and_last_checkpoint_is_latest() {
    let path = temp_path("roundtrip");
    let checkpoint = Checkpoint {
        turn: 1,
        tool_calls: 2,
        tokens: 42,
        messages: vec![Message::new("user", "hi").expect("message")],
        text: "partial".to_string(),
    };
    append_event(&path, &HarnessEvent::TurnStarted { turn: 0 }).expect("append");
    append_event(&path, &HarnessEvent::Checkpoint { checkpoint }).expect("append");
    let events = replay_events(&path).expect("replay");
    assert_eq!(events.len(), 2);
    let found = last_checkpoint(&events).expect("checkpoint");
    assert_eq!(found.turn, 1);
    assert_eq!(found.tokens, 42);
    assert!(last_checkpoint(&[]).is_none());
    assert!(replay_events(&temp_path("missing")).is_err());
}
