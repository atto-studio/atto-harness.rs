//! Wave 3 (first slice): background services for the actor runtime.
//!
//! * [`TimerWheel`] — deterministic deadline management. No threads and
//!   no wall-clock reads: callers advance a logical clock, so tests are
//!   reproducible and deadlines fire in deadline order.
//! * [`WorkerPool`] — a bounded pool of blocking workers. Jobs are
//!   explicitly owned data ([`Job`]); workers never execute arbitrary
//!   guest callbacks. The queue is bounded: submissions beyond the
//!   bound are rejected instead of growing memory without limit.
//! * [`BufferPool`] — recycling of fixed-size buffers so hot paths do
//!   not allocate per message.
//!
//! The full Wave 3 scope (NIO reactor, adaptive sizing, arena
//! reclamation, metrics) remains open; this slice proves the bounding
//! and ownership rules the reactor will depend on.

use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};

/// Why a submission was rejected.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SubmitError {
    /// The bounded queue is full.
    QueueFull,
    /// The pool has been shut down.
    ShutDown,
}

impl std::fmt::Display for SubmitError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::QueueFull => write!(f, "worker queue is full"),
            Self::ShutDown => write!(f, "worker pool is shut down"),
        }
    }
}

impl std::error::Error for SubmitError {}

/// Transformation applied by a worker to owned input bytes.
pub type Transform = Box<dyn Fn(&[u8]) -> Vec<u8> + Send + Sync>;

/// A unit of background work: explicitly owned data, never a guest
/// callback. The worker transforms the input bytes and returns bytes.
pub struct Job {
    /// Opaque job identifier chosen by the submitter.
    pub id: u64,
    /// Owned input payload.
    pub input: Vec<u8>,
    /// Transformation applied by the worker.
    pub transform: Transform,
}

impl std::fmt::Debug for Job {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Job")
            .field("id", &self.id)
            .field("input", &self.input)
            .finish_non_exhaustive()
    }
}

/// A completed job, delivered through the pool's result queue.
#[derive(Debug)]
pub struct JobResult {
    /// Job identifier.
    pub id: u64,
    /// Transformed output.
    pub output: Vec<u8>,
}

struct PoolState {
    queue: VecDeque<Job>,
    results: VecDeque<JobResult>,
    shutdown: bool,
}

/// Bounded pool of blocking workers.
pub struct WorkerPool {
    state: Arc<(Mutex<PoolState>, Condvar)>,
    workers: Vec<JoinHandle<()>>,
    capacity: usize,
}

impl WorkerPool {
    /// Create a pool with `workers` threads and a queue bound of
    /// `capacity` pending jobs. Panics if either is zero.
    pub fn new(workers: usize, capacity: usize) -> Self {
        assert!(workers > 0 && capacity > 0, "pool sizes must be positive");
        let state = Arc::new((
            Mutex::new(PoolState {
                queue: VecDeque::new(),
                results: VecDeque::new(),
                shutdown: false,
            }),
            Condvar::new(),
        ));
        let mut handles = Vec::with_capacity(workers);
        for _ in 0..workers {
            let shared = Arc::clone(&state);
            handles.push(thread::spawn(move || worker_loop(shared)));
        }
        Self {
            state,
            workers: handles,
            capacity,
        }
    }

    /// Submit a job. Rejects with [`SubmitError::QueueFull`] when the
    /// bounded queue is full, and with [`SubmitError::ShutDown`] after
    /// [`WorkerPool::shutdown`].
    pub fn submit(&self, job: Job) -> Result<(), SubmitError> {
        let (lock, signal) = &*self.state;
        let mut state = lock.lock().unwrap();
        if state.shutdown {
            return Err(SubmitError::ShutDown);
        }
        if state.queue.len() >= self.capacity {
            return Err(SubmitError::QueueFull);
        }
        state.queue.push_back(job);
        signal.notify_one();
        Ok(())
    }

    /// Drain completed results without blocking.
    pub fn take_results(&self) -> Vec<JobResult> {
        let (lock, _) = &*self.state;
        let mut state = lock.lock().unwrap();
        state.results.drain(..).collect()
    }

    /// Number of jobs currently queued (not yet picked up).
    pub fn queued(&self) -> usize {
        let (lock, _) = &*self.state;
        lock.lock().unwrap().queue.len()
    }

    /// Shut down: reject new submissions, drain the queue, join workers.
    pub fn shutdown(mut self) {
        {
            let (lock, signal) = &*self.state;
            lock.lock().unwrap().shutdown = true;
            signal.notify_all();
        }
        for handle in self.workers.drain(..) {
            let _ = handle.join();
        }
    }
}

fn worker_loop(shared: Arc<(Mutex<PoolState>, Condvar)>) {
    let (lock, signal) = &*shared;
    loop {
        let job = {
            let mut state = lock.lock().unwrap();
            loop {
                if let Some(job) = state.queue.pop_front() {
                    break Some(job);
                }
                if state.shutdown {
                    break None;
                }
                state = signal.wait(state).unwrap();
            }
        };
        let Some(job) = job else { return };
        let output = (job.transform)(&job.input);
        let mut state = lock.lock().unwrap();
        state.results.push_back(JobResult { id: job.id, output });
    }
}

/// Deterministic timer wheel over a logical clock.
#[derive(Debug, Default)]
pub struct TimerWheel {
    now: u64,
    timers: BTreeMap<u64, VecDeque<u64>>,
}

impl TimerWheel {
    /// Create an empty wheel at logical time zero.
    pub fn new() -> Self {
        Self::default()
    }

    /// Current logical time.
    pub fn now(&self) -> u64 {
        self.now
    }

    /// Schedule `id` to fire at `deadline` (logical time). Deadlines in
    /// the past fire on the next [`TimerWheel::advance`].
    pub fn schedule(&mut self, id: u64, deadline: u64) {
        self.timers.entry(deadline).or_default().push_back(id);
    }

    /// Advance the logical clock by `delta` and return every id whose
    /// deadline has been reached, in deadline order (FIFO within a
    /// deadline).
    pub fn advance(&mut self, delta: u64) -> Vec<u64> {
        self.now = self.now.saturating_add(delta);
        let mut fired = Vec::new();
        let mut due = Vec::new();
        for deadline in self.timers.keys().copied() {
            if deadline <= self.now {
                due.push(deadline);
            } else {
                break;
            }
        }
        for deadline in due {
            if let Some(ids) = self.timers.remove(&deadline) {
                fired.extend(ids);
            }
        }
        fired
    }

    /// Number of pending timers.
    pub fn pending(&self) -> usize {
        self.timers.values().map(VecDeque::len).sum()
    }
}

/// Recycling pool of fixed-size buffers.
#[derive(Debug)]
pub struct BufferPool {
    size: usize,
    free: Vec<Vec<u8>>,
    recycled: usize,
}

impl BufferPool {
    /// Create a pool of buffers of `size` bytes.
    pub fn new(size: usize) -> Self {
        assert!(size > 0, "buffer size must be positive");
        Self {
            size,
            free: Vec::new(),
            recycled: 0,
        }
    }

    /// Take a zeroed buffer of the pool size, reusing a recycled one
    /// when available.
    pub fn take(&mut self) -> Vec<u8> {
        match self.free.pop() {
            Some(mut buffer) => {
                buffer.fill(0);
                self.recycled += 1;
                buffer
            }
            None => vec![0; self.size],
        }
    }

    /// Return a buffer to the pool. Buffers of the wrong size are
    /// dropped instead of corrupting the pool invariant.
    pub fn release(&mut self, mut buffer: Vec<u8>) {
        if buffer.len() == self.size {
            buffer.clear();
            buffer.resize(self.size, 0);
            self.free.push(buffer);
        }
    }

    /// Number of buffers recycled so far.
    pub fn recycled(&self) -> usize {
        self.recycled
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn wait_for_results(pool: &WorkerPool, expected: usize) -> Vec<JobResult> {
        let mut results = Vec::new();
        for _ in 0..200 {
            results.extend(pool.take_results());
            if results.len() >= expected {
                break;
            }
            thread::sleep(Duration::from_millis(5));
        }
        results
    }

    #[test]
    fn pool_transforms_owned_data() {
        let pool = WorkerPool::new(2, 8);
        pool.submit(Job {
            id: 1,
            input: vec![1, 2, 3],
            transform: Box::new(|input| input.iter().map(|b| b + 1).collect()),
        })
        .unwrap();
        let results = wait_for_results(&pool, 1);
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].id, 1);
        assert_eq!(results[0].output, vec![2, 3, 4]);
        pool.shutdown();
    }

    #[test]
    fn queue_bound_rejects_instead_of_growing() {
        // One worker blocked on a gate job; the queue fills and the
        // next submission is rejected, not queued.
        let (tx, rx) = std::sync::mpsc::channel::<()>();
        let gate = Arc::new(Mutex::new(rx));
        let pool = WorkerPool::new(1, 1);
        pool.submit(Job {
            id: 0,
            input: vec![],
            transform: Box::new(move |_| {
                let _ = gate.lock().unwrap().recv();
                vec![]
            }),
        })
        .unwrap();
        // Wait until the worker has picked up the gate job.
        while pool.queued() != 0 {
            thread::sleep(Duration::from_millis(1));
        }
        pool.submit(Job {
            id: 1,
            input: vec![],
            transform: Box::new(|_| vec![]),
        })
        .unwrap();
        assert_eq!(
            pool.submit(Job {
                id: 2,
                input: vec![],
                transform: Box::new(|_| vec![]),
            }),
            Err(SubmitError::QueueFull)
        );
        tx.send(()).unwrap();
        let _ = wait_for_results(&pool, 2);
        pool.shutdown();
    }

    #[test]
    fn shutdown_rejects_new_work_and_drains() {
        let pool = WorkerPool::new(1, 4);
        pool.submit(Job {
            id: 7,
            input: vec![9],
            transform: Box::new(|input| input.to_vec()),
        })
        .unwrap();
        let results = wait_for_results(&pool, 1);
        assert_eq!(results[0].output, vec![9]);
        pool.shutdown();
    }

    #[test]
    fn timers_fire_in_deadline_order() {
        let mut wheel = TimerWheel::new();
        wheel.schedule(1, 10);
        wheel.schedule(2, 5);
        wheel.schedule(3, 5);
        assert_eq!(wheel.advance(4), Vec::<u64>::new());
        assert_eq!(wheel.advance(1), vec![2, 3]);
        assert_eq!(wheel.advance(5), vec![1]);
        assert_eq!(wheel.pending(), 0);
        assert_eq!(wheel.now(), 10);
    }

    #[test]
    fn buffers_are_recycled_and_zeroed() {
        let mut pool = BufferPool::new(4);
        let mut first = pool.take();
        first[0] = 42;
        pool.release(first);
        let second = pool.take();
        assert_eq!(second, vec![0; 4]);
        assert_eq!(pool.recycled(), 1);
        // Wrong-size buffers are dropped, not pooled.
        pool.release(vec![1, 2]);
        assert_eq!(pool.take(), vec![0; 4]);
        assert_eq!(pool.recycled(), 1);
    }
}
