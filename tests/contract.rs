//! External contract tests for the proposal loop.
//!
//! `propose` is the harness's whole contract: given a model iterator, a
//! document coordinate, a live/cancelled flag and a mutable budget, it
//! either produces one `Patch` or explains why it stopped. These tests pin
//! the check order and the budget accounting from outside the crate.

use atto_harness::{propose, Patch, Stop};

fn propose_once(
    items: &[&str],
    remaining: usize,
    active: bool,
    max_bytes: usize,
) -> (Result<Patch, Stop>, usize) {
    let mut model = items.iter().map(|s| (*s).to_owned());
    let mut budget = remaining;
    let outcome = propose(&mut model, 1, 0, active, &mut budget, max_bytes);
    (outcome, budget)
}

#[test]
fn happy_path_produces_a_patch() {
    let (outcome, budget) = propose_once(&["edit"], 3, true, 4096);
    assert_eq!(
        outcome,
        Ok(Patch {
            document: 1,
            revision: 0,
            replacement: "edit".into()
        })
    );
    assert_eq!(budget, 2, "one unit of budget is consumed per proposal");
}

#[test]
fn cancellation_is_checked_first() {
    // Cancelled wins even when budget remains and the model would produce.
    let (outcome, budget) = propose_once(&["edit"], 3, false, 4096);
    assert_eq!(outcome, Err(Stop::Cancelled));
    assert_eq!(budget, 3, "a cancelled loop consumes no budget");
}

#[test]
fn exhausted_budget_stops_before_inference() {
    let (outcome, budget) = propose_once(&["edit"], 0, true, 4096);
    assert_eq!(outcome, Err(Stop::Budget));
    assert_eq!(budget, 0);
}

#[test]
fn empty_model_stops_with_empty() {
    let (outcome, budget) = propose_once(&[], 3, true, 4096);
    assert_eq!(outcome, Err(Stop::Empty));
    assert_eq!(
        budget, 2,
        "budget is consumed even when the model yields nothing"
    );
}

#[test]
fn overlong_replacement_stops_with_too_large() {
    let (outcome, budget) = propose_once(&["toolong"], 3, true, 3);
    assert_eq!(outcome, Err(Stop::TooLarge));
    assert_eq!(
        budget, 2,
        "budget is consumed even when the patch is rejected"
    );
}

#[test]
fn replacement_exactly_at_limit_is_accepted() {
    let (outcome, _) = propose_once(&["abcd"], 1, true, 4);
    assert!(outcome.is_ok());
}

#[test]
fn empty_replacement_is_accepted() {
    // The harness enforces an upper bound only; clearing a document is legal.
    let (outcome, _) = propose_once(&[""], 1, true, 4);
    assert_eq!(
        outcome,
        Ok(Patch {
            document: 1,
            revision: 0,
            replacement: String::new()
        })
    );
}

#[test]
fn budget_counts_down_across_repeated_calls() {
    let mut model = std::iter::repeat_with(|| "x".to_owned());
    let mut budget = 3;
    for expected in 1..=3 {
        assert!(propose(&mut model, 1, 0, true, &mut budget, 4096).is_ok());
        assert_eq!(budget, 3 - expected);
    }
    assert_eq!(
        propose(&mut model, 1, 0, true, &mut budget, 4096),
        Err(Stop::Budget)
    );
}

#[test]
fn cancellation_after_partial_budget_still_wins() {
    let mut model = std::iter::repeat_with(|| "x".to_owned());
    let mut budget = 5;
    assert!(propose(&mut model, 1, 0, true, &mut budget, 4096).is_ok());
    assert_eq!(
        propose(&mut model, 1, 0, false, &mut budget, 4096),
        Err(Stop::Cancelled)
    );
    assert_eq!(
        propose(&mut model, 1, 0, false, &mut budget, 4096),
        Err(Stop::Cancelled)
    );
    assert_eq!(budget, 4, "cancellation never consumes budget");
}

#[test]
fn document_and_revision_are_passed_through() {
    let mut model = std::iter::once("t".to_owned());
    let mut budget = 1;
    assert_eq!(
        propose(&mut model, 42, 9, true, &mut budget, 4096),
        Ok(Patch {
            document: 42,
            revision: 9,
            replacement: "t".into()
        })
    );
}
