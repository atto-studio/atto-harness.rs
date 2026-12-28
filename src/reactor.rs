//! Wave 3 (second slice): a single-threaded, non-blocking I/O reactor.
//!
//! The reactor owns a set of [`Source`]s and drives them cooperatively:
//! each [`Reactor::poll_once`] attempts one bounded read and one bounded
//! write per source, advances the shared [`TimerWheel`] by a caller
//! supplied logical-time delta, and drains completed [`WorkerPool`]
//! results. No threads are spawned by the reactor itself and no wall
//! clock is read, so behaviour is deterministic in tests.
//!
//! Bounding rules (the invariants the first Wave 3 slice established):
//!
//! * At most `max_sources` sources are registered at once.
//! * At most `max_read_bytes` / `max_write_bytes` are moved per source
//!   per poll, and at most `max_events_per_poll` events are produced,
//!   so one busy source cannot starve the others.
//! * Outbound queues are capped per source; excess writes are rejected
//!   with [`ReactorError::OutboundFull`] instead of growing memory.
//! * Read buffers come from a [`BufferPool`] and are recycled.
//! * A source that reports end-of-stream is reported once as
//!   [`ReactorEvent::Closed`] and deregistered; it is never polled again.
//!
//! Sources are transport-agnostic: [`MemorySource`] is an in-memory
//! duplex for tests and embedding, and [`FileSource`] adapts a regular
//! file. Real socket polling (`poll`/`epoll`/`kqueue`) needs a libc
//! binding and is deliberately left to a later slice.

use crate::workers::{BufferPool, Job, TimerWheel, Transform, WorkerPool};
use std::collections::VecDeque;
use std::io::{self, Read, Write};
use std::path::Path;

/// Opaque handle for a registered source.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct SourceId(pub u64);

/// A non-blocking byte source.
///
/// Implementations must return `Err(io::ErrorKind::WouldBlock)` when no
/// data is currently available, and `Ok(0)` on read to signal
/// end-of-stream. Writes may accept fewer bytes than offered.
pub trait Source: Send {
    /// Read up to `buf.len()` bytes.
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize>;
    /// Write up to `buf.len()` bytes, returning how many were accepted.
    fn write(&mut self, buf: &[u8]) -> io::Result<usize>;
}

/// Why a reactor operation was rejected.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReactorError {
    /// The source limit is reached.
    TooManySources,
    /// The source's outbound queue is full.
    OutboundFull,
    /// No source with that id is registered.
    UnknownSource,
    /// The worker pool rejected the offload (queue full or shut down).
    WorkerRejected,
}

impl std::fmt::Display for ReactorError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::TooManySources => write!(f, "reactor source limit reached"),
            Self::OutboundFull => write!(f, "source outbound queue is full"),
            Self::UnknownSource => write!(f, "unknown source id"),
            Self::WorkerRejected => write!(f, "worker pool rejected the offload"),
        }
    }
}

impl std::error::Error for ReactorError {}

/// Bounds for a [`Reactor`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReactorConfig {
    /// Maximum registered sources.
    pub max_sources: usize,
    /// Maximum bytes read from one source per poll.
    pub max_read_bytes: usize,
    /// Maximum bytes written to one source per poll.
    pub max_write_bytes: usize,
    /// Maximum bytes queued outbound per source.
    pub max_outbound_bytes: usize,
    /// Maximum events produced by one poll.
    pub max_events_per_poll: usize,
    /// Size of pooled read buffers.
    pub buffer_size: usize,
}

impl Default for ReactorConfig {
    fn default() -> Self {
        Self {
            max_sources: 64,
            max_read_bytes: 4096,
            max_write_bytes: 4096,
            max_outbound_bytes: 65_536,
            max_events_per_poll: 128,
            buffer_size: 4096,
        }
    }
}

/// One thing that happened during a poll.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReactorEvent {
    /// Bytes were read from a source.
    Readable {
        /// Source that produced the bytes.
        id: SourceId,
        /// Bytes read (owned copy; the pooled buffer was recycled).
        bytes: Vec<u8>,
    },
    /// Bytes were written to a source.
    Writable {
        /// Source that accepted the bytes.
        id: SourceId,
        /// Bytes accepted.
        written: usize,
    },
    /// A timer deadline was reached.
    TimerFired {
        /// Timer id scheduled on the wheel.
        id: u64,
    },
    /// A worker offload completed.
    JobDone {
        /// Job id submitted via [`Reactor::offload`].
        id: u64,
        /// Transformed output.
        output: Vec<u8>,
    },
    /// A source reached end-of-stream and was deregistered.
    Closed {
        /// Source that closed.
        id: SourceId,
    },
    /// A source read or write failed.
    Error {
        /// Source that failed.
        id: SourceId,
        /// Error kind (e.g. `Interrupted`, `BrokenPipe`).
        kind: io::ErrorKind,
    },
}

struct Registered {
    id: SourceId,
    source: Box<dyn Source>,
    outbound: VecDeque<u8>,
}

/// Single-threaded non-blocking reactor over owned sources.
pub struct Reactor {
    config: ReactorConfig,
    next_id: u64,
    sources: Vec<Registered>,
    timers: TimerWheel,
    buffers: BufferPool,
    workers: Option<WorkerPool>,
}

impl Default for Reactor {
    fn default() -> Self {
        Self::new()
    }
}

impl Reactor {
    /// Create an empty reactor with the default bounds.
    pub fn new() -> Self {
        Self::with_config(ReactorConfig::default())
    }

    /// Create an empty reactor with explicit bounds. Panics if any bound
    /// is zero.
    pub fn with_config(config: ReactorConfig) -> Self {
        assert!(
            config.max_sources > 0
                && config.max_read_bytes > 0
                && config.max_write_bytes > 0
                && config.max_outbound_bytes > 0
                && config.max_events_per_poll > 0
                && config.buffer_size > 0,
            "reactor bounds must be positive"
        );
        Self {
            config,
            next_id: 1,
            sources: Vec::new(),
            timers: TimerWheel::new(),
            buffers: BufferPool::new(config.buffer_size),
            workers: None,
        }
    }

    /// Attach a worker pool for [`Reactor::offload`]. The pool is owned
    /// by the reactor and shut down when the reactor is dropped.
    pub fn attach_workers(&mut self, pool: WorkerPool) {
        self.workers = Some(pool);
    }

    /// Register a source, returning its id. Rejects with
    /// [`ReactorError::TooManySources`] at the configured limit.
    pub fn register(&mut self, source: Box<dyn Source>) -> Result<SourceId, ReactorError> {
        if self.sources.len() >= self.config.max_sources {
            return Err(ReactorError::TooManySources);
        }
        let id = SourceId(self.next_id);
        self.next_id = self.next_id.saturating_add(1);
        self.sources.push(Registered {
            id,
            source,
            outbound: VecDeque::new(),
        });
        Ok(id)
    }

    /// Deregister a source, dropping any queued outbound bytes.
    /// Returns `false` when the id is not registered.
    pub fn deregister(&mut self, id: SourceId) -> bool {
        let before = self.sources.len();
        self.sources.retain(|entry| entry.id != id);
        self.sources.len() != before
    }

    /// Number of registered sources.
    pub fn source_count(&self) -> usize {
        self.sources.len()
    }

    /// Queue bytes for writing to a source. Rejects with
    /// [`ReactorError::OutboundFull`] when the per-source cap would be
    /// exceeded, and with [`ReactorError::UnknownSource`] for unknown
    /// ids.
    pub fn queue_write(&mut self, id: SourceId, bytes: &[u8]) -> Result<(), ReactorError> {
        let entry = self
            .sources
            .iter_mut()
            .find(|entry| entry.id == id)
            .ok_or(ReactorError::UnknownSource)?;
        if entry.outbound.len() + bytes.len() > self.config.max_outbound_bytes {
            return Err(ReactorError::OutboundFull);
        }
        entry.outbound.extend(bytes.iter().copied());
        Ok(())
    }

    /// Bytes currently queued outbound for a source, or `None` when the
    /// id is not registered.
    pub fn outbound_len(&self, id: SourceId) -> Option<usize> {
        self.sources
            .iter()
            .find(|entry| entry.id == id)
            .map(|entry| entry.outbound.len())
    }

    /// Schedule a timer on the reactor's wheel.
    pub fn schedule_timer(&mut self, id: u64, deadline: u64) {
        self.timers.schedule(id, deadline);
    }

    /// Current logical time on the reactor's wheel.
    pub fn now(&self) -> u64 {
        self.timers.now()
    }

    /// Offload owned bytes to the attached worker pool. The result is
    /// delivered as [`ReactorEvent::JobDone`] on a later poll.
    pub fn offload(
        &self,
        id: u64,
        input: Vec<u8>,
        transform: Transform,
    ) -> Result<(), ReactorError> {
        let Some(pool) = &self.workers else {
            return Err(ReactorError::WorkerRejected);
        };
        pool.submit(Job {
            id,
            input,
            transform,
        })
        .map_err(|_| ReactorError::WorkerRejected)
    }

    /// Run one bounded poll: advance timers by `delta`, attempt one
    /// bounded read and write per source, then drain worker results.
    /// Returns at most `max_events_per_poll` events.
    pub fn poll_once(&mut self, delta: u64) -> Vec<ReactorEvent> {
        let mut events: Vec<ReactorEvent> = Vec::new();
        let max_events = self.config.max_events_per_poll;
        let push = |events: &mut Vec<ReactorEvent>, event: ReactorEvent| -> bool {
            if events.len() >= max_events {
                return false;
            }
            events.push(event);
            true
        };

        for id in self.timers.advance(delta) {
            if !push(&mut events, ReactorEvent::TimerFired { id }) {
                return events;
            }
        }

        let mut closed: Vec<SourceId> = Vec::new();
        for entry in self.sources.iter_mut() {
            if events.len() >= self.config.max_events_per_poll {
                break;
            }
            // Bounded read into a pooled buffer.
            let mut buffer = self.buffers.take();
            let read_len = self.config.max_read_bytes.min(buffer.len());
            match entry.source.read(&mut buffer[..read_len]) {
                Ok(0) => {
                    closed.push(entry.id);
                    if !push(&mut events, ReactorEvent::Closed { id: entry.id }) {
                        break;
                    }
                }
                Ok(n) => {
                    let bytes = buffer[..n].to_vec();
                    self.buffers.release(buffer);
                    if !push(
                        &mut events,
                        ReactorEvent::Readable {
                            id: entry.id,
                            bytes,
                        },
                    ) {
                        break;
                    }
                }
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                    self.buffers.release(buffer);
                }
                Err(error) => {
                    self.buffers.release(buffer);
                    if !push(
                        &mut events,
                        ReactorEvent::Error {
                            id: entry.id,
                            kind: error.kind(),
                        },
                    ) {
                        break;
                    }
                }
            }
            // Bounded write from the outbound queue.
            if !entry.outbound.is_empty() && events.len() < self.config.max_events_per_poll {
                let take = self.config.max_write_bytes.min(entry.outbound.len());
                let chunk: Vec<u8> = entry.outbound.drain(..take).collect();
                match entry.source.write(&chunk) {
                    Ok(n) => {
                        // Unwritten bytes go back to the front, in order.
                        if n < chunk.len() {
                            let mut rest = chunk[n..].to_vec();
                            rest.extend(entry.outbound.drain(..).collect::<Vec<u8>>());
                            entry.outbound = rest.into_iter().collect();
                        }
                        if n > 0 {
                            let _ = push(
                                &mut events,
                                ReactorEvent::Writable {
                                    id: entry.id,
                                    written: n,
                                },
                            );
                        }
                    }
                    Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                        // Put the chunk back; retry next poll.
                        let mut rest = chunk;
                        rest.extend(entry.outbound.drain(..).collect::<Vec<u8>>());
                        entry.outbound = rest.into_iter().collect();
                    }
                    Err(error) => {
                        let mut rest = chunk;
                        rest.extend(entry.outbound.drain(..).collect::<Vec<u8>>());
                        entry.outbound = rest.into_iter().collect();
                        let _ = push(
                            &mut events,
                            ReactorEvent::Error {
                                id: entry.id,
                                kind: error.kind(),
                            },
                        );
                    }
                }
            }
        }
        for id in closed {
            self.deregister(id);
        }

        if let Some(pool) = &self.workers {
            for result in pool.take_results() {
                if !push(
                    &mut events,
                    ReactorEvent::JobDone {
                        id: result.id,
                        output: result.output,
                    },
                ) {
                    break;
                }
            }
        }
        events
    }
}

impl Drop for Reactor {
    fn drop(&mut self) {
        if let Some(pool) = self.workers.take() {
            pool.shutdown();
        }
    }
}

/// In-memory duplex source for tests and embedding.
///
/// Inbound bytes are fed with [`MemorySource::feed`]; reads return
/// `WouldBlock` when empty and `Ok(0)` once [`MemorySource::close`] has
/// been called and the inbound queue is drained. Written bytes are
/// collected in [`MemorySource::written`].
#[derive(Debug, Default)]
pub struct MemorySource {
    inbound: VecDeque<u8>,
    written: Vec<u8>,
    closed: bool,
    write_limit: Option<usize>,
}

impl MemorySource {
    /// Create an empty source.
    pub fn new() -> Self {
        Self::default()
    }

    /// Feed bytes that the next reads will return.
    pub fn feed(&mut self, bytes: &[u8]) {
        self.inbound.extend(bytes.iter().copied());
    }

    /// Mark end-of-stream: reads return `Ok(0)` once inbound is drained.
    pub fn close(&mut self) {
        self.closed = true;
    }

    /// Bytes accepted by writes so far.
    pub fn written(&self) -> &[u8] {
        &self.written
    }

    /// Cap how many bytes each write accepts (partial-write testing).
    pub fn with_write_limit(mut self, limit: usize) -> Self {
        self.write_limit = Some(limit);
        self
    }
}

impl Source for MemorySource {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.inbound.is_empty() {
            return if self.closed {
                Ok(0)
            } else {
                Err(io::Error::from(io::ErrorKind::WouldBlock))
            };
        }
        let n = buf.len().min(self.inbound.len());
        for slot in &mut buf[..n] {
            *slot = self.inbound.pop_front().unwrap_or(0);
        }
        Ok(n)
    }

    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let n = match self.write_limit {
            Some(limit) => buf.len().min(limit),
            None => buf.len(),
        };
        self.written.extend_from_slice(&buf[..n]);
        Ok(n)
    }
}

/// Adapter over a regular file, using separate read and write handles
/// so writes append without disturbing the read cursor. Regular files
/// never report `WouldBlock`, so this is for embedding and tests rather
/// than live socket I/O.
pub struct FileSource {
    reader: std::fs::File,
    writer: std::fs::File,
}

impl FileSource {
    /// Open `path` for reading and appending.
    pub fn open(path: &Path) -> io::Result<Self> {
        Ok(Self {
            reader: std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .open(path)?,
            writer: std::fs::OpenOptions::new()
                .append(true)
                .create(true)
                .truncate(false)
                .open(path)?,
        })
    }
}

impl Source for FileSource {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.reader.read(buf)
    }

    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.writer.write(buf)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn reactor_with(config: ReactorConfig) -> Reactor {
        Reactor::with_config(config)
    }

    #[test]
    fn reads_and_writes_round_trip_through_memory_source() {
        let mut reactor = reactor_with(ReactorConfig::default());
        let mut source = MemorySource::new();
        source.feed(b"hello");
        let id = reactor.register(Box::new(source)).unwrap();
        reactor.queue_write(id, b"world").unwrap();
        let events = reactor.poll_once(0);
        assert_eq!(
            events,
            vec![
                ReactorEvent::Readable {
                    id,
                    bytes: b"hello".to_vec()
                },
                ReactorEvent::Writable { id, written: 5 },
            ]
        );
        assert_eq!(reactor.outbound_len(id), Some(0));
        // Second poll: nothing left to move.
        assert!(reactor.poll_once(0).is_empty());
    }

    #[test]
    fn closed_source_is_reported_once_and_deregistered() {
        let mut reactor = reactor_with(ReactorConfig::default());
        let mut source = MemorySource::new();
        source.feed(b"x");
        source.close();
        let id = reactor.register(Box::new(source)).unwrap();
        assert_eq!(
            reactor.poll_once(0),
            vec![ReactorEvent::Readable {
                id,
                bytes: b"x".to_vec()
            }]
        );
        assert_eq!(reactor.poll_once(0), vec![ReactorEvent::Closed { id }]);
        assert_eq!(reactor.source_count(), 0);
        assert!(!reactor.deregister(id));
    }

    #[test]
    fn outbound_cap_rejects_instead_of_growing() {
        let config = ReactorConfig {
            max_outbound_bytes: 4,
            ..Default::default()
        };
        let mut reactor = reactor_with(config);
        let id = reactor.register(Box::new(MemorySource::new())).unwrap();
        reactor.queue_write(id, b"ab").unwrap();
        assert_eq!(
            reactor.queue_write(id, b"cde"),
            Err(ReactorError::OutboundFull)
        );
        assert_eq!(reactor.outbound_len(id), Some(2));
        assert_eq!(
            reactor.queue_write(SourceId(999), b"a"),
            Err(ReactorError::UnknownSource)
        );
    }

    #[test]
    fn partial_writes_keep_remaining_bytes_in_order() {
        let config = ReactorConfig {
            max_write_bytes: 64,
            ..Default::default()
        };
        let mut reactor = reactor_with(config);
        let id = reactor
            .register(Box::new(MemorySource::new().with_write_limit(2)))
            .unwrap();
        reactor.queue_write(id, b"abcdef").unwrap();
        assert_eq!(
            reactor.poll_once(0),
            vec![ReactorEvent::Writable { id, written: 2 }]
        );
        assert_eq!(reactor.outbound_len(id), Some(4));
        reactor.poll_once(0);
        reactor.poll_once(0);
        assert_eq!(reactor.outbound_len(id), Some(0));
    }

    #[test]
    fn timers_fire_through_the_reactor() {
        let mut reactor = reactor_with(ReactorConfig::default());
        reactor.schedule_timer(7, 10);
        assert!(reactor.poll_once(9).is_empty());
        assert_eq!(
            reactor.poll_once(1),
            vec![ReactorEvent::TimerFired { id: 7 }]
        );
        assert_eq!(reactor.now(), 10);
    }

    #[test]
    fn event_cap_bounds_a_busy_poll() {
        let config = ReactorConfig {
            max_events_per_poll: 2,
            ..Default::default()
        };
        let mut reactor = reactor_with(config);
        for _ in 0..5 {
            let mut source = MemorySource::new();
            source.feed(b"data");
            reactor.register(Box::new(source)).unwrap();
        }
        let events = reactor.poll_once(0);
        assert_eq!(events.len(), 2);
        assert!(events
            .iter()
            .all(|event| matches!(event, ReactorEvent::Readable { .. })));
        // Remaining sources are served on the next poll.
        assert_eq!(reactor.poll_once(0).len(), 2);
    }

    #[test]
    fn source_limit_is_enforced() {
        let config = ReactorConfig {
            max_sources: 1,
            ..Default::default()
        };
        let mut reactor = reactor_with(config);
        reactor.register(Box::new(MemorySource::new())).unwrap();
        assert_eq!(
            reactor.register(Box::new(MemorySource::new())),
            Err(ReactorError::TooManySources)
        );
    }

    #[test]
    fn offload_results_arrive_as_job_done_events() {
        let mut reactor = reactor_with(ReactorConfig::default());
        reactor.attach_workers(WorkerPool::new(1, 4));
        reactor
            .offload(
                42,
                vec![1, 2, 3],
                Box::new(|input| input.iter().map(|b| b + 1).collect()),
            )
            .unwrap();
        let mut events = Vec::new();
        for _ in 0..200 {
            events.extend(reactor.poll_once(0));
            if events
                .iter()
                .any(|event| matches!(event, ReactorEvent::JobDone { .. }))
            {
                break;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(
            events,
            vec![ReactorEvent::JobDone {
                id: 42,
                output: vec![2, 3, 4]
            }]
        );
    }

    #[test]
    fn offload_without_workers_is_rejected() {
        let reactor = reactor_with(ReactorConfig::default());
        assert_eq!(
            reactor.offload(1, vec![], Box::new(|input| input.to_vec())),
            Err(ReactorError::WorkerRejected)
        );
    }

    #[test]
    fn file_source_reads_prepopulated_content() {
        let path =
            std::env::temp_dir().join(format!("atto-reactor-read-{}.bin", std::process::id()));
        std::fs::write(&path, b"file-bytes").unwrap();
        let mut reactor = reactor_with(ReactorConfig::default());
        let id = reactor
            .register(Box::new(FileSource::open(&path).unwrap()))
            .unwrap();
        assert_eq!(
            reactor.poll_once(0),
            vec![ReactorEvent::Readable {
                id,
                bytes: b"file-bytes".to_vec()
            }]
        );
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn file_source_writes_append_to_the_file() {
        let path =
            std::env::temp_dir().join(format!("atto-reactor-write-{}.bin", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let mut reactor = reactor_with(ReactorConfig::default());
        let id = reactor
            .register(Box::new(FileSource::open(&path).unwrap()))
            .unwrap();
        reactor.queue_write(id, b"file-bytes").unwrap();
        // The read attempt hits EOF first (Closed), then the write lands.
        let events = reactor.poll_once(0);
        assert!(events.contains(&ReactorEvent::Writable { id, written: 10 }));
        assert_eq!(std::fs::read(&path).unwrap(), b"file-bytes");
        let _ = std::fs::remove_file(&path);
    }
}
