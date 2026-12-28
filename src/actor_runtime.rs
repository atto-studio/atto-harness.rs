//! Wave 1 actor-runtime primitives for the isolated, stackless guest
//! execution pipeline.
//!
//! This module implements the ownership and bounding rules the runtime
//! scheduler depends on, before any guest code runs:
//!
//! * [`BoundedMailbox`] bounds both the number of pending frames *and* the
//!   total payload bytes they occupy. Bounding frames alone is not enough:
//!   100 messages of 100 MB each would otherwise consume 10 GB.
//! * [`ActorRef`] carries a generation so a reference issued to a previous
//!   incarnation of an actor is rejected after restart.
//! * [`Continuation`] enforces the suspension lifecycle: a continuation can
//!   only be resumed from `Suspended`, never from `Retired`, and cleanup
//!   runs exactly once.
//! * [`GranddadContext`] owns actor registration, retirement, and the
//!   initial 4 GiB per-actor heap limit, and only retires after draining.
//! * [`LeaseSlot`] grants exclusive ownership of a context to one holder
//!   at a time; a second acquisition fails instead of aliasing state.
//!
//! Everything here is host-side, synchronous, and dependency-free. Guest
//! execution, NIO, and worker pools build on these primitives.

use std::collections::{BTreeMap, VecDeque};
use std::fmt;

/// Initial per-actor heap limit: 4 GiB.
pub const MAX_ACTOR_HEAP_BYTES: u64 = 4 * 1024 * 1024 * 1024;

/// Default maximum pending frames in a [`BoundedMailbox`].
pub const DEFAULT_MAX_FRAMES: usize = 64;

/// Default maximum total payload bytes in a [`BoundedMailbox`].
pub const DEFAULT_MAX_MAILBOX_BYTES: u64 = 16 * 1024 * 1024;

/// Opaque actor identifier, unique within a [`GranddadContext`].
pub type ActorId = u64;

/// A generation-safe reference to an actor.
///
/// A reference is only valid for the incarnation whose `generation` it
/// carries. After an actor is retired and re-registered, references issued
/// to the previous incarnation are stale and must be rejected.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ActorRef {
    /// Actor identifier within its context.
    pub id: ActorId,
    /// Incarnation generation this reference was issued for.
    pub generation: u64,
}

impl ActorRef {
    /// Issue a reference for `id` at `generation`.
    pub fn new(id: ActorId, generation: u64) -> Self {
        Self { id, generation }
    }

    /// Whether this reference predates the actor's current incarnation.
    pub fn is_stale(&self, current_generation: u64) -> bool {
        self.generation != current_generation
    }
}

impl fmt::Display for ActorRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "actor#{}@gen{}", self.id, self.generation)
    }
}

/// Why a [`BoundedMailbox`] push was rejected.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MailboxError {
    /// The frame-count bound was reached.
    FrameLimit,
    /// The total payload-byte bound would be exceeded.
    ByteLimit,
}

impl fmt::Display for MailboxError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::FrameLimit => write!(f, "mailbox frame limit reached"),
            Self::ByteLimit => write!(f, "mailbox byte limit would be exceeded"),
        }
    }
}

impl std::error::Error for MailboxError {}

/// A FIFO mailbox bounded by both frame count and total payload bytes.
///
/// `payload_bytes` is caller-accounted: the host measures the serialized
/// frame before enqueueing. Pushing is all-or-nothing — a rejected push
/// leaves the mailbox unchanged.
#[derive(Debug)]
pub struct BoundedMailbox<T> {
    max_frames: usize,
    max_bytes: u64,
    frames: VecDeque<(T, u64)>,
    pending_bytes: u64,
}

impl<T> BoundedMailbox<T> {
    /// Create an empty mailbox with the given frame and byte bounds.
    pub fn new(max_frames: usize, max_bytes: u64) -> Self {
        Self {
            max_frames,
            max_bytes,
            frames: VecDeque::new(),
            pending_bytes: 0,
        }
    }

    /// Create a mailbox with [`DEFAULT_MAX_FRAMES`] and
    /// [`DEFAULT_MAX_MAILBOX_BYTES`].
    pub fn default_bounds() -> Self {
        Self::new(DEFAULT_MAX_FRAMES, DEFAULT_MAX_MAILBOX_BYTES)
    }

    /// Enqueue `item`, accounting `payload_bytes` against the byte bound.
    ///
    /// Returns [`MailboxError::FrameLimit`] when the frame bound is
    /// reached and [`MailboxError::ByteLimit`] when the byte bound would
    /// be exceeded. The frame bound is checked first.
    pub fn try_push(&mut self, item: T, payload_bytes: u64) -> Result<(), MailboxError> {
        if self.frames.len() >= self.max_frames {
            return Err(MailboxError::FrameLimit);
        }
        if self.pending_bytes.saturating_add(payload_bytes) > self.max_bytes {
            return Err(MailboxError::ByteLimit);
        }
        self.pending_bytes = self.pending_bytes.saturating_add(payload_bytes);
        self.frames.push_back((item, payload_bytes));
        Ok(())
    }

    /// Remove and return the oldest frame, releasing its byte accounting.
    pub fn pop(&mut self) -> Option<T> {
        let (item, bytes) = self.frames.pop_front()?;
        self.pending_bytes = self.pending_bytes.saturating_sub(bytes);
        Some(item)
    }

    /// Number of pending frames.
    pub fn len(&self) -> usize {
        self.frames.len()
    }

    /// Whether the mailbox holds no frames.
    pub fn is_empty(&self) -> bool {
        self.frames.is_empty()
    }

    /// Total payload bytes currently accounted.
    pub fn pending_bytes(&self) -> u64 {
        self.pending_bytes
    }

    /// Configured frame bound.
    pub fn max_frames(&self) -> usize {
        self.max_frames
    }

    /// Configured byte bound.
    pub fn max_bytes(&self) -> u64 {
        self.max_bytes
    }
}

/// Lifecycle state of a suspended guest continuation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ContinuationState {
    /// Ready to run.
    Ready,
    /// Currently executing.
    Running,
    /// Suspended at a suspension point, awaiting resumption.
    Suspended,
    /// Cancellation requested; cleanup is pending.
    Cancelling,
    /// Finished successfully.
    Completed,
    /// Finished with a failure.
    Failed,
    /// Cleanup in progress; exactly-once.
    Cleanup,
    /// Fully retired; never resumable.
    Retired,
}

/// Why a [`Continuation`] transition was rejected.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ContinuationError {
    /// The transition is not legal from the current state.
    InvalidTransition,
    /// Cleanup has already run; it must run exactly once.
    AlreadyCleanedUp,
}

impl fmt::Display for ContinuationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidTransition => write!(f, "invalid continuation transition"),
            Self::AlreadyCleanedUp => write!(f, "continuation cleanup already ran"),
        }
    }
}

impl std::error::Error for ContinuationError {}

/// A stackless guest continuation with a strictly enforced lifecycle.
///
/// Legal transitions:
///
/// * `Ready -> Running` (start), `Suspended -> Running` (resume)
/// * `Running -> Suspended` (suspend), `Running -> Completed` / `Failed`
/// * `Running | Suspended -> Cancelling` (cancel)
/// * `Completed | Failed | Cancelling -> Cleanup` (exactly once)
/// * `Cleanup -> Retired`
///
/// Resuming a retired continuation, executing one twice concurrently, or
/// cleaning up twice are all rejected.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Continuation {
    /// Continuation identifier.
    pub id: u64,
    /// Generation of the actor incarnation that owns this continuation.
    pub generation: u64,
    /// Current lifecycle state.
    pub state: ContinuationState,
    cleanup_done: bool,
}

impl Continuation {
    /// Create a continuation in the `Ready` state.
    pub fn new(id: u64, generation: u64) -> Self {
        Self {
            id,
            generation,
            state: ContinuationState::Ready,
            cleanup_done: false,
        }
    }

    /// Start execution from `Ready`, or resume from `Suspended`.
    pub fn run(&mut self) -> Result<(), ContinuationError> {
        match self.state {
            ContinuationState::Ready | ContinuationState::Suspended => {
                self.state = ContinuationState::Running;
                Ok(())
            }
            _ => Err(ContinuationError::InvalidTransition),
        }
    }

    /// Suspend at a suspension point. Only legal from `Running`.
    pub fn suspend(&mut self) -> Result<(), ContinuationError> {
        if self.state == ContinuationState::Running {
            self.state = ContinuationState::Suspended;
            Ok(())
        } else {
            Err(ContinuationError::InvalidTransition)
        }
    }

    /// Complete successfully. Only legal from `Running`.
    pub fn complete(&mut self) -> Result<(), ContinuationError> {
        if self.state == ContinuationState::Running {
            self.state = ContinuationState::Completed;
            Ok(())
        } else {
            Err(ContinuationError::InvalidTransition)
        }
    }

    /// Fail. Only legal from `Running`.
    pub fn fail(&mut self) -> Result<(), ContinuationError> {
        if self.state == ContinuationState::Running {
            self.state = ContinuationState::Failed;
            Ok(())
        } else {
            Err(ContinuationError::InvalidTransition)
        }
    }

    /// Request cancellation from `Running` or `Suspended`.
    pub fn cancel(&mut self) -> Result<(), ContinuationError> {
        match self.state {
            ContinuationState::Running | ContinuationState::Suspended => {
                self.state = ContinuationState::Cancelling;
                Ok(())
            }
            _ => Err(ContinuationError::InvalidTransition),
        }
    }

    /// Begin cleanup. Legal exactly once, from `Completed`, `Failed`, or
    /// `Cancelling`. A second attempt returns
    /// [`ContinuationError::AlreadyCleanedUp`].
    pub fn begin_cleanup(&mut self) -> Result<(), ContinuationError> {
        if self.cleanup_done {
            return Err(ContinuationError::AlreadyCleanedUp);
        }
        match self.state {
            ContinuationState::Completed
            | ContinuationState::Failed
            | ContinuationState::Cancelling => {
                self.cleanup_done = true;
                self.state = ContinuationState::Cleanup;
                Ok(())
            }
            _ => Err(ContinuationError::InvalidTransition),
        }
    }

    /// Retire after cleanup. Only legal from `Cleanup`.
    pub fn retire(&mut self) -> Result<(), ContinuationError> {
        if self.state == ContinuationState::Cleanup {
            self.state = ContinuationState::Retired;
            Ok(())
        } else {
            Err(ContinuationError::InvalidTransition)
        }
    }
}

/// Lifecycle state of a [`GranddadContext`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ContextState {
    /// Created but not yet activated.
    New,
    /// Accepting actor registrations.
    Active,
    /// No new registrations; existing actors are finishing.
    Draining,
    /// Fully retired; no further operations.
    Retired,
}

/// Why a [`GranddadContext`] operation was rejected.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ContextError {
    /// The operation is not legal in the current context state.
    InvalidState,
    /// The reference belongs to a previous incarnation.
    StaleGeneration,
    /// The actor does not exist in this context.
    UnknownActor,
    /// The actor is already retired.
    AlreadyRetired,
    /// The reservation would exceed [`MAX_ACTOR_HEAP_BYTES`].
    HeapLimit,
}

impl fmt::Display for ContextError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidState => write!(f, "invalid context state for operation"),
            Self::StaleGeneration => write!(f, "stale actor generation"),
            Self::UnknownActor => write!(f, "unknown actor"),
            Self::AlreadyRetired => write!(f, "actor already retired"),
            Self::HeapLimit => write!(f, "actor heap limit would be exceeded"),
        }
    }
}

impl std::error::Error for ContextError {}

#[derive(Debug, Clone, Copy)]
struct ActorRecord {
    generation: u64,
    heap_bytes: u64,
    retired: bool,
}

/// The root execution context ("granddad") that owns actor registration,
/// retirement, and per-actor heap accounting.
///
/// Every context maintains exclusive ownership of its mutable state:
/// actors are registered and retired only through this type, heap
/// reservations are accounted centrally, and stale-generation references
/// are rejected at every entry point.
#[derive(Debug)]
pub struct GranddadContext {
    state: ContextState,
    next_actor_id: ActorId,
    actors: BTreeMap<ActorId, ActorRecord>,
}

impl GranddadContext {
    /// Create a context in the `New` state.
    pub fn new() -> Self {
        Self {
            state: ContextState::New,
            next_actor_id: 1,
            actors: BTreeMap::new(),
        }
    }

    /// Current lifecycle state.
    pub fn state(&self) -> ContextState {
        self.state
    }

    /// Activate the context. Only legal from `New`.
    pub fn activate(&mut self) -> Result<(), ContextError> {
        if self.state == ContextState::New {
            self.state = ContextState::Active;
            Ok(())
        } else {
            Err(ContextError::InvalidState)
        }
    }

    /// Register a new actor, returning its first-generation reference.
    /// Only legal while `Active`.
    pub fn register(&mut self) -> Result<ActorRef, ContextError> {
        if self.state != ContextState::Active {
            return Err(ContextError::InvalidState);
        }
        let id = self.next_actor_id;
        self.next_actor_id += 1;
        self.actors.insert(
            id,
            ActorRecord {
                generation: 1,
                heap_bytes: 0,
                retired: false,
            },
        );
        Ok(ActorRef::new(id, 1))
    }

    /// Retire an actor. Stale-generation references are rejected, and a
    /// retired actor cannot be retired twice.
    pub fn retire(&mut self, reference: ActorRef) -> Result<(), ContextError> {
        let record = self
            .actors
            .get_mut(&reference.id)
            .ok_or(ContextError::UnknownActor)?;
        if record.retired {
            return Err(ContextError::AlreadyRetired);
        }
        if record.generation != reference.generation {
            return Err(ContextError::StaleGeneration);
        }
        record.retired = true;
        Ok(())
    }

    /// Reserve `bytes` of heap for the actor behind `reference`.
    ///
    /// Rejects stale generations and any reservation that would push the
    /// actor past [`MAX_ACTOR_HEAP_BYTES`]. Reservations are all-or-nothing.
    pub fn reserve_heap(&mut self, reference: ActorRef, bytes: u64) -> Result<(), ContextError> {
        let record = self
            .actors
            .get_mut(&reference.id)
            .ok_or(ContextError::UnknownActor)?;
        if record.retired {
            return Err(ContextError::AlreadyRetired);
        }
        if record.generation != reference.generation {
            return Err(ContextError::StaleGeneration);
        }
        if record.heap_bytes.saturating_add(bytes) > MAX_ACTOR_HEAP_BYTES {
            return Err(ContextError::HeapLimit);
        }
        record.heap_bytes = record.heap_bytes.saturating_add(bytes);
        Ok(())
    }

    /// Release previously reserved heap. Releasing more than reserved is
    /// clamped to zero rather than underflowing.
    pub fn release_heap(&mut self, reference: ActorRef, bytes: u64) -> Result<(), ContextError> {
        let record = self
            .actors
            .get_mut(&reference.id)
            .ok_or(ContextError::UnknownActor)?;
        if record.generation != reference.generation {
            return Err(ContextError::StaleGeneration);
        }
        record.heap_bytes = record.heap_bytes.saturating_sub(bytes);
        Ok(())
    }

    /// Heap bytes currently reserved for the actor behind `reference`.
    pub fn heap_bytes(&self, reference: ActorRef) -> Result<u64, ContextError> {
        let record = self
            .actors
            .get(&reference.id)
            .ok_or(ContextError::UnknownActor)?;
        if record.generation != reference.generation {
            return Err(ContextError::StaleGeneration);
        }
        Ok(record.heap_bytes)
    }

    /// Begin draining: no new registrations. Only legal from `Active`.
    pub fn drain(&mut self) -> Result<(), ContextError> {
        if self.state == ContextState::Active {
            self.state = ContextState::Draining;
            Ok(())
        } else {
            Err(ContextError::InvalidState)
        }
    }

    /// Retire the context. Only legal from `Draining`.
    pub fn retire_context(&mut self) -> Result<(), ContextError> {
        if self.state == ContextState::Draining {
            self.state = ContextState::Retired;
            Ok(())
        } else {
            Err(ContextError::InvalidState)
        }
    }
}

impl Default for GranddadContext {
    fn default() -> Self {
        Self::new()
    }
}

/// An exclusive execution lease over a context.
///
/// At most one lease may be held at a time. Acquiring while a lease is
/// active fails instead of aliasing the context's mutable state.
#[derive(Debug)]
pub struct LeaseSlot {
    holder: Option<u64>,
}

impl LeaseSlot {
    /// Create an unleased slot.
    pub fn new() -> Self {
        Self { holder: None }
    }

    /// Acquire the lease for `owner`. Fails while another lease is held.
    pub fn acquire(&mut self, owner: u64) -> Result<Lease, LeaseError> {
        if self.holder.is_some() {
            return Err(LeaseError::AlreadyLeased);
        }
        self.holder = Some(owner);
        Ok(Lease { owner })
    }

    /// Whether a lease is currently held.
    pub fn is_leased(&self) -> bool {
        self.holder.is_some()
    }

    /// Current holder, if any.
    pub fn holder(&self) -> Option<u64> {
        self.holder
    }

    /// Release `lease`, clearing the holder. Returns the lease owner.
    /// Releasing a lease that is not the current holder is a no-op that
    /// still returns its owner.
    pub fn release(&mut self, lease: Lease) -> u64 {
        if self.holder == Some(lease.owner) {
            self.holder = None;
        }
        lease.owner
    }
}

impl Default for LeaseSlot {
    fn default() -> Self {
        Self::new()
    }
}

/// Why a lease acquisition was rejected.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LeaseError {
    /// Another lease is already held.
    AlreadyLeased,
}

impl fmt::Display for LeaseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AlreadyLeased => write!(f, "context already leased"),
        }
    }
}

impl std::error::Error for LeaseError {}

/// An exclusive lease token. Release it through
/// [`LeaseSlot::release`].
#[derive(Debug, PartialEq)]
pub struct Lease {
    owner: u64,
}

impl Lease {
    /// Owning context holder identifier.
    pub fn owner(&self) -> u64 {
        self.owner
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mailbox_bounds_bytes_independently_of_frames() {
        // 100 frames of 100 bytes each would be 10_000 bytes; a frame-only
        // bound of 64 would admit them, the byte bound of 1_000 must not.
        let mut mailbox = BoundedMailbox::new(64, 1_000);
        for _ in 0..10 {
            mailbox.try_push((), 100).unwrap();
        }
        assert_eq!(mailbox.try_push((), 100), Err(MailboxError::ByteLimit));
        assert_eq!(mailbox.len(), 10);
        assert_eq!(mailbox.pending_bytes(), 1_000);
    }

    #[test]
    fn mailbox_frame_limit_and_pop_releases_bytes() {
        let mut mailbox = BoundedMailbox::new(2, 10_000);
        mailbox.try_push(1, 10).unwrap();
        mailbox.try_push(2, 20).unwrap();
        assert_eq!(mailbox.try_push(3, 10), Err(MailboxError::FrameLimit));
        assert_eq!(mailbox.pop(), Some(1));
        assert_eq!(mailbox.pending_bytes(), 20);
        mailbox.try_push(3, 10).unwrap();
        assert_eq!(mailbox.pop(), Some(2));
        assert_eq!(mailbox.pop(), Some(3));
        assert_eq!(mailbox.pop(), None);
        assert_eq!(mailbox.pending_bytes(), 0);
    }

    #[test]
    fn continuation_suspend_resume_cycle() {
        let mut c = Continuation::new(1, 1);
        c.run().unwrap();
        c.suspend().unwrap();
        assert_eq!(c.state, ContinuationState::Suspended);
        c.run().unwrap();
        c.complete().unwrap();
        c.begin_cleanup().unwrap();
        c.retire().unwrap();
        assert_eq!(c.state, ContinuationState::Retired);
    }

    #[test]
    fn continuation_cannot_resume_after_retire() {
        let mut c = Continuation::new(1, 1);
        c.run().unwrap();
        c.complete().unwrap();
        c.begin_cleanup().unwrap();
        c.retire().unwrap();
        assert_eq!(c.run(), Err(ContinuationError::InvalidTransition));
    }

    #[test]
    fn continuation_cleanup_is_exactly_once() {
        let mut c = Continuation::new(1, 1);
        c.run().unwrap();
        c.cancel().unwrap();
        c.begin_cleanup().unwrap();
        assert_eq!(c.begin_cleanup(), Err(ContinuationError::AlreadyCleanedUp));
    }

    #[test]
    fn continuation_cannot_run_twice_concurrently() {
        let mut c = Continuation::new(1, 1);
        c.run().unwrap();
        assert_eq!(c.run(), Err(ContinuationError::InvalidTransition));
    }

    #[test]
    fn context_rejects_stale_generation() {
        let mut ctx = GranddadContext::new();
        ctx.activate().unwrap();
        let reference = ctx.register().unwrap();
        let stale = ActorRef::new(reference.id, reference.generation + 1);
        assert_eq!(
            ctx.reserve_heap(stale, 1),
            Err(ContextError::StaleGeneration)
        );
        assert_eq!(ctx.retire(stale), Err(ContextError::StaleGeneration));
        ctx.retire(reference).unwrap();
        assert_eq!(ctx.retire(reference), Err(ContextError::AlreadyRetired));
    }

    #[test]
    fn context_enforces_four_gib_heap_limit() {
        let mut ctx = GranddadContext::new();
        ctx.activate().unwrap();
        let reference = ctx.register().unwrap();
        ctx.reserve_heap(reference, MAX_ACTOR_HEAP_BYTES).unwrap();
        assert_eq!(ctx.reserve_heap(reference, 1), Err(ContextError::HeapLimit));
        ctx.release_heap(reference, MAX_ACTOR_HEAP_BYTES).unwrap();
        assert_eq!(ctx.heap_bytes(reference).unwrap(), 0);
    }

    #[test]
    fn context_retires_only_after_draining() {
        let mut ctx = GranddadContext::new();
        assert_eq!(ctx.retire_context(), Err(ContextError::InvalidState));
        ctx.activate().unwrap();
        assert_eq!(ctx.retire_context(), Err(ContextError::InvalidState));
        ctx.drain().unwrap();
        assert_eq!(ctx.register(), Err(ContextError::InvalidState));
        ctx.retire_context().unwrap();
        assert_eq!(ctx.state(), ContextState::Retired);
    }

    #[test]
    fn lease_is_exclusive() {
        let mut slot = LeaseSlot::new();
        let lease = slot.acquire(7).unwrap();
        assert_eq!(slot.acquire(8), Err(LeaseError::AlreadyLeased));
        assert_eq!(slot.holder(), Some(7));
        assert_eq!(slot.release(lease), 7);
        assert!(!slot.is_leased());
        assert!(slot.acquire(8).is_ok());
    }
}
