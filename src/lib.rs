#![forbid(unsafe_code)]

use atto_studio_protocol::Patch;

#[derive(Debug, PartialEq, Eq)]
pub enum Stop { Cancelled, Budget, Empty, TooLarge }

pub fn propose(
    model: &mut impl Iterator<Item = String>,
    document: u64,
    revision: u64,
    active: bool,
    remaining: &mut usize,
    max_bytes: usize,
) -> Result<Patch, Stop> {
    if !active { return Err(Stop::Cancelled) }
    if *remaining == 0 { return Err(Stop::Budget) }
    *remaining -= 1;
    let replacement = model.next().ok_or(Stop::Empty)?;
    if replacement.len() > max_bytes { return Err(Stop::TooLarge) }
    Ok(Patch { document, revision, replacement })
}

#[test]
fn cancellation_and_budget_precede_inference() {
    let mut model = std::iter::once("abc".to_owned());
    let mut budget = 1;
    assert_eq!(propose(&mut model, 1, 0, false, &mut budget, 2), Err(Stop::Cancelled));
    assert_eq!(propose(&mut model, 1, 0, true, &mut budget, 2), Err(Stop::TooLarge));
    assert_eq!(propose(&mut model, 1, 0, true, &mut budget, 2), Err(Stop::Budget));
}
