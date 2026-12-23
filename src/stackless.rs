//! Wave 2: stackless continuation lowering and lifecycle.
//!
//! Builds on the Wave 1 primitives in [`crate::actor_runtime`]:
//!
//! * [`Program`] is a small continuation IR: a flat instruction list with
//!   explicit [`Instr::Suspend`] points. A guest function is lowered to this
//!   IR instead of keeping a native stack across an await.
//! * [`live_at_suspensions`] is a backward liveness analysis: for every
//!   suspension point it records exactly which locals are live, so a
//!   [`Frame`] only needs to carry those locals across suspension.
//! * [`Frame`] is the stackless continuation record: program counter, value
//!   stack, locals, and a Wave 1 [`Continuation`] enforcing the lifecycle
//!   (no resume after retire, no double execution, exactly-once cleanup).
//! * [`Scheduler`] runs frames on a single OS thread, round-robin, to their
//!   next suspension point. Completions are delivered through a generation
//!   check, so a completion for a previous incarnation is dropped instead
//!   of waking the wrong frame, and a completion that arrives while a frame
//!   is still running is queued, never lost.
//!
//! Every lifecycle rule has an executable negative test below.

use crate::actor_runtime::{Continuation, ContinuationError, ContinuationState};
use std::collections::{BTreeSet, VecDeque};

/// One instruction of the continuation IR.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Instr {
    /// Push a constant onto the value stack.
    Push(i64),
    /// Pop two values, push their sum.
    Add,
    /// Pop two values, push their product.
    Mul,
    /// Push `locals[index]`.
    Load(usize),
    /// Pop a value into `locals[index]`.
    Store(usize),
    /// Suspension point: park the frame until a completion is delivered.
    Suspend,
    /// Finish successfully with the top of stack as the result.
    Complete,
    /// Finish with a failure.
    Fail,
}

/// A lowered guest function.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Program {
    /// Instruction list.
    pub instrs: Vec<Instr>,
    /// Number of local slots.
    pub num_locals: usize,
}

impl Program {
    /// Create a program.
    pub fn new(instrs: Vec<Instr>, num_locals: usize) -> Self {
        Self { instrs, num_locals }
    }
}

/// Backward liveness analysis over a [`Program`].
///
/// Returns, for each [`Instr::Suspend`] in order, the set of local indices
/// that are live at that suspension point (read later, not overwritten
/// before the next read). A frame suspended at that point only needs to
/// preserve those locals.
#[must_use]
pub fn live_at_suspensions(program: &Program) -> Vec<BTreeSet<usize>> {
    let mut live: BTreeSet<usize> = BTreeSet::new();
    let mut results: Vec<BTreeSet<usize>> = Vec::new();
    for instr in program.instrs.iter().rev() {
        match *instr {
            Instr::Suspend => results.push(live.clone()),
            Instr::Load(index) => {
                live.insert(index);
            }
            Instr::Store(index) => {
                live.remove(&index);
            }
            _ => {}
        }
    }
    results.reverse();
    results
}

/// Why a [`Frame`] operation was rejected.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FrameError {
    /// The underlying [`Continuation`] rejected the transition.
    Continuation(ContinuationError),
    /// The frame's generation does not match the delivery.
    StaleGeneration,
    /// The frame is not suspended.
    NotSuspended,
    /// The value stack underflowed.
    StackUnderflow,
    /// A local index is out of range.
    BadLocal,
    /// The program counter is out of range.
    BadPc,
}

impl std::fmt::Display for FrameError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Continuation(e) => write!(f, "{e}"),
            Self::StaleGeneration => write!(f, "stale generation"),
            Self::NotSuspended => write!(f, "frame is not suspended"),
            Self::StackUnderflow => write!(f, "value stack underflow"),
            Self::BadLocal => write!(f, "local index out of range"),
            Self::BadPc => write!(f, "program counter out of range"),
        }
    }
}

impl std::error::Error for FrameError {}

impl From<ContinuationError> for FrameError {
    fn from(e: ContinuationError) -> Self {
        Self::Continuation(e)
    }
}

/// Outcome of running a [`Frame`] to its next suspension point.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StepOutcome {
    /// Parked at a suspension point.
    Suspended,
    /// Finished successfully with a result.
    Completed(i64),
    /// Finished with a failure.
    Failed,
}

/// A stackless continuation record for one guest invocation.
#[derive(Debug)]
pub struct Frame {
    /// Frame identifier.
    pub id: u64,
    /// Generation of the actor incarnation that owns this frame.
    pub generation: u64,
    /// Next instruction to execute.
    pub pc: usize,
    /// Value stack.
    pub stack: Vec<i64>,
    /// Local slots.
    pub locals: Vec<i64>,
    /// Lifecycle state (Wave 1).
    pub continuation: Continuation,
    /// Resources held across suspension; released exactly once on cleanup.
    pub resources: Vec<String>,
    /// Live locals at the current suspension point, if suspended.
    pub live_locals: BTreeSet<usize>,
    /// A completion value was pushed by [`Frame::resume`]; the frame is
    /// runnable again even though its state is still `Suspended`.
    resumed: bool,
    /// Index of the next suspension point in the program.
    suspension_index: usize,
}

impl Frame {
    /// Create a frame in the `Ready` state.
    pub fn new(id: u64, generation: u64, num_locals: usize) -> Self {
        Self {
            id,
            generation,
            pc: 0,
            stack: Vec::new(),
            locals: vec![0; num_locals],
            continuation: Continuation::new(id, generation),
            resources: Vec::new(),
            live_locals: BTreeSet::new(),
            resumed: false,
            suspension_index: 0,
        }
    }

    /// Current lifecycle state.
    pub fn state(&self) -> ContinuationState {
        self.continuation.state
    }

    /// Run from `Ready` or `Suspended` until the next suspension point or
    /// termination. `live` is the precomputed [`live_at_suspensions`] table.
    pub fn run_to_suspension(
        &mut self,
        program: &Program,
        live: &[BTreeSet<usize>],
    ) -> Result<StepOutcome, FrameError> {
        self.continuation.run()?;
        self.resumed = false;
        loop {
            let Some(&instr) = program.instrs.get(self.pc) else {
                return Err(FrameError::BadPc);
            };
            self.pc += 1;
            match instr {
                Instr::Push(value) => self.stack.push(value),
                Instr::Add => {
                    let rhs = self.stack.pop().ok_or(FrameError::StackUnderflow)?;
                    let lhs = self.stack.pop().ok_or(FrameError::StackUnderflow)?;
                    self.stack.push(lhs + rhs);
                }
                Instr::Mul => {
                    let rhs = self.stack.pop().ok_or(FrameError::StackUnderflow)?;
                    let lhs = self.stack.pop().ok_or(FrameError::StackUnderflow)?;
                    self.stack.push(lhs * rhs);
                }
                Instr::Load(index) => {
                    let value = *self.locals.get(index).ok_or(FrameError::BadLocal)?;
                    self.stack.push(value);
                }
                Instr::Store(index) => {
                    let slot = self.locals.get_mut(index).ok_or(FrameError::BadLocal)?;
                    *slot = self.stack.pop().ok_or(FrameError::StackUnderflow)?;
                }
                Instr::Suspend => {
                    self.live_locals = live.get(self.suspension_index).cloned().unwrap_or_default();
                    self.suspension_index += 1;
                    self.continuation.suspend()?;
                    return Ok(StepOutcome::Suspended);
                }
                Instr::Complete => {
                    let result = self.stack.pop().ok_or(FrameError::StackUnderflow)?;
                    self.continuation.complete()?;
                    return Ok(StepOutcome::Completed(result));
                }
                Instr::Fail => {
                    self.continuation.fail()?;
                    return Ok(StepOutcome::Failed);
                }
            }
        }
    }

    /// Resume a suspended frame with a completion value, pushing it onto
    /// the value stack. Rejects stale generations and non-suspended frames.
    pub fn resume(&mut self, generation: u64, value: i64) -> Result<(), FrameError> {
        if generation != self.generation {
            return Err(FrameError::StaleGeneration);
        }
        if self.state() != ContinuationState::Suspended {
            return Err(FrameError::NotSuspended);
        }
        self.stack.push(value);
        self.resumed = true;
        Ok(())
    }

    /// Cancel a running or suspended frame.
    pub fn cancel(&mut self) -> Result<(), FrameError> {
        Ok(self.continuation.cancel()?)
    }

    /// Run cleanup exactly once and release all held resources. A second
    /// call returns [`FrameError::Continuation`] with
    /// [`ContinuationError::AlreadyCleanedUp`].
    pub fn cleanup(&mut self) -> Result<(), FrameError> {
        self.continuation.begin_cleanup()?;
        self.resources.clear();
        Ok(())
    }

    /// Retire after cleanup.
    pub fn retire(&mut self) -> Result<(), FrameError> {
        Ok(self.continuation.retire()?)
    }
}

/// A completion waiting to be delivered to a frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Completion {
    /// Target frame.
    pub frame_id: u64,
    /// Generation the completion was issued for.
    pub generation: u64,
    /// Value to push on resume.
    pub value: i64,
}

/// Single-threaded scheduler for stackless frames.
///
/// Frames run round-robin to their next suspension point. Completions are
/// queued and delivered only to a suspended frame whose generation matches;
/// stale completions are dropped and counted, never delivered to a new
/// incarnation. A completion queued while its frame is still running is
/// held until the frame suspends, so it is never lost.
#[derive(Debug)]
pub struct Scheduler {
    frames: Vec<Frame>,
    pending: VecDeque<Completion>,
    dropped_stale: usize,
}

impl Scheduler {
    /// Create an empty scheduler.
    pub fn new() -> Self {
        Self {
            frames: Vec::new(),
            pending: VecDeque::new(),
            dropped_stale: 0,
        }
    }

    /// Add a frame.
    pub fn add_frame(&mut self, frame: Frame) {
        self.frames.push(frame);
    }

    /// Queue a completion for delivery.
    pub fn complete(&mut self, completion: Completion) {
        self.pending.push_back(completion);
    }

    /// Number of stale completions dropped so far.
    pub fn dropped_stale(&self) -> usize {
        self.dropped_stale
    }

    /// Deliver all pending completions to suspended frames with a matching
    /// generation. Returns the number delivered.
    pub fn deliver(&mut self) -> usize {
        let mut delivered = 0;
        let mut remaining = VecDeque::new();
        for completion in self.pending.drain(..) {
            let Some(frame) = self.frames.iter_mut().find(|f| f.id == completion.frame_id) else {
                self.dropped_stale += 1;
                continue;
            };
            if frame.generation != completion.generation {
                self.dropped_stale += 1;
                continue;
            }
            if frame.state() == ContinuationState::Suspended {
                if frame
                    .resume(completion.generation, completion.value)
                    .is_ok()
                {
                    delivered += 1;
                } else {
                    remaining.push_back(completion);
                }
            } else {
                // Frame still running: hold the completion, do not lose it.
                remaining.push_back(completion);
            }
        }
        self.pending = remaining;
        delivered
    }

    /// Run every runnable frame once, then deliver pending completions.
    /// Returns the number of frames that suspended or terminated.
    pub fn step_all(&mut self, program: &Program, live: &[BTreeSet<usize>]) -> usize {
        let mut progressed = 0;
        for frame in &mut self.frames {
            if matches!(
                frame.state(),
                ContinuationState::Ready | ContinuationState::Suspended
            ) {
                // Suspended frames need a delivered completion first; a
                // suspended frame with no pending completion stays parked.
                if frame.state() == ContinuationState::Suspended
                    && !frame.resumed
                    && !self.pending.iter().any(|c| c.frame_id == frame.id)
                {
                    continue;
                }
                if frame.run_to_suspension(program, live).is_ok() {
                    progressed += 1;
                }
            }
        }
        self.deliver();
        progressed
    }

    /// Cancel a frame by id, running exactly-once cleanup and retiring it.
    pub fn cancel_frame(&mut self, frame_id: u64) -> Result<(), FrameError> {
        let frame = self
            .frames
            .iter_mut()
            .find(|f| f.id == frame_id)
            .ok_or(FrameError::BadPc)?;
        frame.cancel()?;
        frame.cleanup()?;
        frame.retire()
    }

    /// Borrow a frame by id.
    pub fn frame(&self, frame_id: u64) -> Option<&Frame> {
        self.frames.iter().find(|f| f.id == frame_id)
    }
}

impl Default for Scheduler {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn program() -> Program {
        // locals[0] = 3; suspend; locals[0] = locals[0] * 2 + resume_value; complete
        Program::new(
            vec![
                Instr::Push(3),
                Instr::Store(0),
                Instr::Suspend,
                Instr::Load(0),
                Instr::Push(2),
                Instr::Mul,
                Instr::Add,
                Instr::Complete,
            ],
            1,
        )
    }

    #[test]
    fn liveness_tracks_locals_across_suspension() {
        let live = live_at_suspensions(&program());
        assert_eq!(live.len(), 1);
        assert_eq!(live[0], BTreeSet::from([0]));
    }

    #[test]
    fn liveness_drops_dead_locals() {
        let p = Program::new(
            vec![
                Instr::Push(1),
                Instr::Store(0),
                Instr::Push(2),
                Instr::Store(0),
                Instr::Suspend,
                Instr::Load(0),
                Instr::Complete,
            ],
            1,
        );
        // locals[0] is overwritten before the suspension, so it is live
        // only through the second store; the set still contains 0 because
        // it is read after the suspension.
        assert_eq!(live_at_suspensions(&p)[0], BTreeSet::from([0]));
        let p2 = Program::new(
            vec![
                Instr::Push(1),
                Instr::Store(0),
                Instr::Suspend,
                Instr::Push(9),
                Instr::Complete,
            ],
            1,
        );
        assert!(live_at_suspensions(&p2)[0].is_empty());
    }

    #[test]
    fn frame_suspends_and_resumes_with_completion() {
        let p = program();
        let live = live_at_suspensions(&p);
        let mut frame = Frame::new(1, 1, 1);
        assert_eq!(
            frame.run_to_suspension(&p, &live),
            Ok(StepOutcome::Suspended)
        );
        assert_eq!(frame.state(), ContinuationState::Suspended);
        assert_eq!(frame.live_locals, BTreeSet::from([0]));
        frame.resume(1, 10).unwrap();
        assert_eq!(
            frame.run_to_suspension(&p, &live),
            Ok(StepOutcome::Completed(16))
        );
    }

    #[test]
    fn resume_after_retire_is_rejected() {
        let p = program();
        let live = live_at_suspensions(&p);
        let mut frame = Frame::new(1, 1, 1);
        frame.run_to_suspension(&p, &live).unwrap();
        frame.resume(1, 1).unwrap();
        frame.run_to_suspension(&p, &live).unwrap();
        frame.cleanup().unwrap();
        frame.retire().unwrap();
        assert_eq!(frame.resume(1, 1), Err(FrameError::NotSuspended));
        assert_eq!(
            frame.run_to_suspension(&p, &live),
            Err(FrameError::Continuation(
                ContinuationError::InvalidTransition
            ))
        );
    }

    #[test]
    fn double_execution_is_rejected() {
        // A Running continuation cannot be started again: concurrent
        // double execution is rejected at the lifecycle layer.
        let mut frame = Frame::new(1, 1, 1);
        frame.continuation.run().unwrap();
        assert_eq!(
            frame.continuation.run(),
            Err(ContinuationError::InvalidTransition)
        );
        assert_eq!(frame.state(), ContinuationState::Running);
    }

    #[test]
    fn stale_generation_delivery_is_rejected() {
        let mut frame = Frame::new(1, 2, 1);
        frame.continuation.run().unwrap();
        frame.continuation.suspend().unwrap();
        assert_eq!(frame.resume(1, 5), Err(FrameError::StaleGeneration));
        assert_eq!(frame.state(), ContinuationState::Suspended);
    }

    #[test]
    fn scheduler_drops_stale_completions() {
        let mut scheduler = Scheduler::new();
        let mut frame = Frame::new(7, 2, 1);
        frame.continuation.run().unwrap();
        frame.continuation.suspend().unwrap();
        scheduler.add_frame(frame);
        scheduler.complete(Completion {
            frame_id: 7,
            generation: 1,
            value: 99,
        });
        assert_eq!(scheduler.deliver(), 0);
        assert_eq!(scheduler.dropped_stale(), 1);
        assert_eq!(scheduler.frame(7).unwrap().stack.len(), 0);
    }

    #[test]
    fn scheduler_holds_completion_until_suspension() {
        let mut scheduler = Scheduler::new();
        scheduler.add_frame(Frame::new(3, 1, 1));
        scheduler.complete(Completion {
            frame_id: 3,
            generation: 1,
            value: 42,
        });
        // Frame is Ready, not suspended: completion is held, not lost.
        assert_eq!(scheduler.deliver(), 0);
        assert_eq!(scheduler.dropped_stale(), 0);
        let p = program();
        let live = live_at_suspensions(&p);
        scheduler.step_all(&p, &live);
        assert_eq!(
            scheduler.frame(3).unwrap().state(),
            ContinuationState::Suspended
        );
        // The held completion was delivered on the next step.
        scheduler.step_all(&p, &live);
        assert_eq!(
            scheduler.frame(3).unwrap().state(),
            ContinuationState::Completed
        );
    }

    #[test]
    fn cancellation_releases_resources_exactly_once() {
        let mut scheduler = Scheduler::new();
        let mut frame = Frame::new(5, 1, 1);
        frame.resources.push("lock".to_owned());
        frame.resources.push("file".to_owned());
        frame.continuation.run().unwrap();
        frame.continuation.suspend().unwrap();
        scheduler.add_frame(frame);
        scheduler.cancel_frame(5).unwrap();
        let frame = scheduler.frame(5).unwrap();
        assert_eq!(frame.state(), ContinuationState::Retired);
        assert!(frame.resources.is_empty());
        assert_eq!(
            scheduler.cancel_frame(5),
            Err(FrameError::Continuation(
                ContinuationError::InvalidTransition
            ))
        );
    }

    #[test]
    fn fail_terminates_frame() {
        let p = Program::new(vec![Instr::Fail], 0);
        let live = live_at_suspensions(&p);
        let mut frame = Frame::new(9, 1, 0);
        assert_eq!(frame.run_to_suspension(&p, &live), Ok(StepOutcome::Failed));
        assert_eq!(frame.state(), ContinuationState::Failed);
    }
}
