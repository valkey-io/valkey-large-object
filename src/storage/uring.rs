//! io_uring engine — one independent instance PER POOL (Tiered mode only).
//!
//! Each engine owns its own ring, registered-buffer table, and CQ poller thread.
//! `submit(PoolType, IoRequest)` routes to that pool's ring; the poller submits
//! ReadFixed/WriteFixed and returns results on a oneshot channel. The two tables
//! are independent (IORING_REGISTER_BUFFERS is per-ring-fd) and `iovec_index` is
//! pool-local. Every op names exactly one buffer + a raw file fd/offset, so no op
//! spans both pools. Only the DRAM pool scales, so only the DRAM ring rebuilds —
//! the NVMe ring never stalls.

use std::collections::HashMap;
use std::os::unix::io::RawFd;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::thread;
use std::time::Instant;

use crossbeam_channel::{bounded, Receiver, Sender};
use tokio::sync::oneshot;

use super::StorageError;

// ─── Pool identity ───────────────────────────────────────────────────────────

/// Which pool's ring an op or rebuild targets. The whole generic seam: one
/// `UringEngine` type, two instances keyed by this field — no trait, no dyn.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PoolType {
    Dram,
    Nvme,
}

// ─── Request Types ───────────────────────────────────────────────────────────

/// A single buffer operation descriptor for io_uring ReadFixed/WriteFixed.
/// Constructed from ObjectContext or StreamingContext + their owning pool.
#[derive(Debug)]
pub struct UringOp {
    /// Segment's position in the registered iovec array (IORING_REGISTER_BUFFERS).
    pub iovec_index: u16,
    /// Pointer to the buffer within the segment (absolute address).
    pub buf_ptr: *mut u8,
    /// Offset within the NVMe file.
    pub file_offset: u64,
    /// Number of bytes to read/write.
    pub len: u64,
    /// Whether this op's buffer segment is registered in the io_uring kernel
    /// table. `true` → ReadFixed/WriteFixed (fast path, segment in the
    /// IORING_REGISTER_BUFFERS set); `false` → plain Read/Write (a segment
    /// added after startup that is not yet kernel-registered). Set by the caller
    /// from the owning segment's registration flag at construction time.
    pub use_fixed: bool,
}

/// I/O request — internal transport to the poller thread.
/// Contains the oneshot sender directly — no callback boxing.
enum IoRequest {
    Read {
        fd: RawFd,
        op: UringOp,
        tx: oneshot::Sender<Result<u64, StorageError>>,
    },
    Write {
        fd: RawFd,
        op: UringOp,
        tx: oneshot::Sender<Result<(), StorageError>>,
    },
    /// Rebuild this ring's fixed-buffer table from its segments. 5.10 can only
    /// register a whole table: the poller sets `REBUILD_PENDING` (new promotions are
    /// refused), waits for in-progress promotions to finish, then renumbers the
    /// segments and runs unregister + register. Fire-and-forget from expand()/release().
    Rebuild,
    /// No work: wakes the poller so it re-checks a rebuild that waits on promotions.
    Wake,
}

// SAFETY: IoRequest contains raw pointers (inside UringOp) referring to segment-allocated memory
// that is stable for module lifetime. oneshot::Sender is Send. Only sent across a
// bounded channel to the single poller thread.
unsafe impl Send for IoRequest {}

// ─── Pending Operation Tracking ──────────────────────────────────────────────

enum PendingOp {
    Read {
        tx: oneshot::Sender<Result<u64, StorageError>>,
        /// Expected byte count for this I/O op. Short reads are rejected.
        expected_bytes: u64,
        /// Readv iovec, kept until the CQE: the kernel may read it after submit.
        _iov: Option<Box<libc::iovec>>,
    },
    Write {
        tx: oneshot::Sender<Result<(), StorageError>>,
        /// Expected byte count for this I/O op. Short writes are rejected.
        expected_bytes: u64,
        /// Writev iovec, kept until the CQE (see `Read::_iov`).
        _iov: Option<Box<libc::iovec>>,
    },
}

impl PendingOp {
    /// Send an error to the waiting caller. Used when submit fails fatally.
    fn send_error(self, code: i32) {
        match self {
            PendingOp::Read { tx, .. } => {
                let _ = tx.send(Err(StorageError::IoError { code }));
            }
            PendingOp::Write { tx, .. } => {
                let _ = tx.send(Err(StorageError::IoError { code }));
            }
        }
    }
}

// ─── Per-Pool Engines ────────────────────────────────────────────────────────

/// One engine per pool: the DRAM ring and the NVMe ring are fully independent
/// (separate ring fd, separate registered-buffer table, separate poller thread).
static DRAM_ENGINE: OnceLock<UringEngine> = OnceLock::new();
static NVME_ENGINE: OnceLock<UringEngine> = OnceLock::new();

/// True from the DRAM poller receiving `Rebuild` until the rebuild has run.
/// Never set to true by the NVMe poller (fixed-size pool, no rebuilds).
/// The DRAM poller is the single writer; `promotion_guard` reads it.
static REBUILD_PENDING: AtomicBool = AtomicBool::new(false);

/// Promotions that started before the pending rebuild was requested and have not finished.
/// The rebuild blocks the DRAM poller, so it waits for these: their remaining chunk reads
/// would otherwise queue behind it. SeqCst pairs with REBUILD_PENDING: a promotion
/// increments then reads the flag, the poller sets the flag then reads this.
static ACTIVE_PROMOTIONS: AtomicUsize = AtomicUsize::new(0);

/// Counts one promotion in ACTIVE_PROMOTIONS until it drops.
pub struct PromotionGuard(());

impl Drop for PromotionGuard {
    fn drop(&mut self) {
        // The last one out wakes a poller whose rebuild was waiting on it.
        if ACTIVE_PROMOTIONS.fetch_sub(1, Ordering::SeqCst) == 1
            && REBUILD_PENDING.load(Ordering::SeqCst)
            && engine(PoolType::Dram).is_some()
        {
            crate::runtime_handle().spawn(async {
                let _ = submit(PoolType::Dram, IoRequest::Wake);
            });
        }
    }
}

/// Whether the DRAM ring may rebuild now: no promotion partway through its reads.
/// Promotions are the only ops on the DRAM ring and each awaits all its reads before
/// it finishes, so none is in the kernel and none holds an index the rebuild renumbers.
fn drained_for_rebuild() -> bool {
    ACTIVE_PROMOTIONS.load(Ordering::SeqCst) == 0
}

/// Hold this for a whole promotion. `None` when a rebuild is already pending: the
/// promotion is then not counted, so the rebuild never waits on promotions that
/// start after it was requested.
pub fn promotion_guard() -> Option<PromotionGuard> {
    // Checked before counting, so a GET refused during a rebuild never wakes the poller.
    if REBUILD_PENDING.load(Ordering::SeqCst) {
        return None;
    }
    ACTIVE_PROMOTIONS.fetch_add(1, Ordering::SeqCst);
    let guard = PromotionGuard(());
    // The poller may have set the flag between the check and the increment.
    (!REBUILD_PENDING.load(Ordering::SeqCst)).then_some(guard)
}

/// Install the engine for `pool`. Panics if already set (init runs once).
pub fn set_engine(pool: PoolType, engine: UringEngine) {
    let slot = match pool {
        PoolType::Dram => &DRAM_ENGINE,
        PoolType::Nvme => &NVME_ENGINE,
    };
    if slot.set(engine).is_err() {
        panic!("{:?} engine already initialized", pool);
    }
}

fn engine(pool: PoolType) -> Option<&'static UringEngine> {
    match pool {
        PoolType::Dram => DRAM_ENGINE.get(),
        PoolType::Nvme => NVME_ENGINE.get(),
    }
}

/// Submit an IoRequest to the poller thread of `pool`'s ring.
/// Returns SendError with the request back on failure (channel disconnected)
/// so the caller can extract the oneshot sender and fire an explicit error.
fn submit(pool: PoolType, req: IoRequest) -> Result<(), crossbeam_channel::SendError<IoRequest>> {
    match engine(pool) {
        Some(engine) => engine.tx.send(req),
        None => Err(crossbeam_channel::SendError(req)),
    }
}

// ─── Async submit helpers ────────────────────────────────────────────────────
//
// Create a oneshot channel, send the tx inside the IoRequest to the pool's poller.
// Poller fires tx.send() on CQE completion. Caller awaits rx.

/// Submit a ReadFixed to `pool`'s ring and return a oneshot receiver.
/// If the poller is dead, sends an explicit error on the oneshot.
pub fn submit_read(
    pool: PoolType,
    fd: RawFd,
    op: UringOp,
) -> oneshot::Receiver<Result<u64, StorageError>> {
    let (tx, rx) = oneshot::channel();
    if let Err(crossbeam_channel::SendError(IoRequest::Read { tx, .. })) =
        submit(pool, IoRequest::Read { fd, op, tx })
    {
        let _ = tx.send(Err(StorageError::IoError { code: libc::EIO }));
    }
    rx
}

/// Submit a WriteFixed to `pool`'s ring and return a oneshot receiver.
/// If the poller is dead, sends an explicit error on the oneshot.
pub fn submit_write(
    pool: PoolType,
    fd: RawFd,
    op: UringOp,
) -> oneshot::Receiver<Result<(), StorageError>> {
    let (tx, rx) = oneshot::channel();
    if let Err(crossbeam_channel::SendError(IoRequest::Write { tx, .. })) =
        submit(pool, IoRequest::Write { fd, op, tx })
    {
        let _ = tx.send(Err(StorageError::IoError { code: libc::EIO }));
    }
    rx
}

/// Ask `pool`'s poller to rebuild its fixed-buffer table after an expand/release.
/// Fire-and-forget; no-op if that pool has no engine (Dram mode). Only `Dram` in
/// practice — the NVMe pool is fixed-size.
///
/// Spawned on a tokio worker, not the caller: crossbeam's send inits a
/// thread-local reclaimed only on thread exit, and the main valkey thread (the
/// caller) never exits — a worker does.
pub fn submit_rebuild(pool: PoolType) {
    if engine(pool).is_none() {
        return; // Dram mode / not initialized — nothing to rebuild.
    }
    crate::runtime_handle().spawn(async move {
        let _ = submit(pool, IoRequest::Rebuild);
    });
}

// ─── UringEngine ─────────────────────────────────────────────────────────────

pub struct UringEngine {
    tx: Sender<IoRequest>,
    shutdown: Arc<AtomicBool>,
    _poller: Option<thread::JoinHandle<()>>,
}

impl Drop for UringEngine {
    fn drop(&mut self) {
        // Set shutdown flag BEFORE tx drops. This ensures the poller sees
        // shutdown=true when the channel disconnects, and exits cleanly
        // instead of panicking on unexpected disconnect.
        // Fires on init failure (local engine dropped) upon the rollback.
        self.shutdown.store(true, Ordering::Relaxed);
    }
}

impl UringEngine {
    /// Create an engine for `pool`: init the ring, register its buffers, spawn the
    /// CQ poller. Err if the kernel lacks io_uring or registration fails.
    pub fn new(pool: PoolType, iovecs: Vec<libc::iovec>) -> Result<Self, String> {
        // Create ring on main thread — fail gracefully instead of panicking.
        let ring =
            io_uring::IoUring::new(256).map_err(|e| format!("io_uring init failed: {}", e))?;
        // The DRAM ring grows and shrinks. Where the kernel has sparse tables (5.19+), its
        // segments sit at their slot and a change updates only that slot. Otherwise (5.10)
        // the table is dense and every change re-registers it whole.
        let sparse = pool == PoolType::Dram
            && ring
                .submitter()
                .register_buffers_sparse(super::MAX_SEGMENTS as u32)
                .is_ok();
        // Register buffers on main thread. Startup segments are slots 0..n, so the dense
        // table and a sparse one starting at slot 0 match.
        if sparse {
            if !iovecs.is_empty() {
                unsafe { ring.submitter().register_buffers_update(0, &iovecs, None) }
                    .map_err(|e| format!("IORING_REGISTER_BUFFERS_UPDATE failed: {}", e))?;
            }
        } else if !iovecs.is_empty() {
            unsafe { ring.submitter().register_buffers(&iovecs) }
                .map_err(|e| format!("IORING_REGISTER_BUFFERS failed: {}", e))?;
        }
        if pool == PoolType::Dram {
            valkey_module::logging::log_notice(if sparse {
                "largeobj: DRAM io_uring table is sparse: a grow or shrink updates one slot"
            } else {
                "largeobj: DRAM io_uring table is dense: a grow or shrink rebuilds it whole"
            });
        }
        let startup_segments = iovecs.len();
        let (tx, rx) = bounded::<IoRequest>(4096);
        let shutdown = Arc::new(AtomicBool::new(false));
        let shutdown_clone = shutdown.clone();
        // Pass the fully initialized ring to the poller thread.
        let poller = thread::Builder::new()
            .name(format!("lo-uring-poller-{:?}", pool))
            .spawn(move || {
                Self::poller_loop(pool, rx, shutdown_clone, ring, sparse, startup_segments);
            })
            .expect("failed to spawn io_uring poller thread");
        Ok(Self {
            tx,
            shutdown,
            _poller: Some(poller),
        })
    }

    /// Sparse DRAM table: register each new segment at its slot and clear each released
    /// one, then mark the new ones registered so their I/O takes the fixed path. Only the
    /// changed slots are pinned, so a grow costs one segment, not the whole table.
    fn update_sparse(ring: &io_uring::IoUring, in_kernel: &mut [bool]) {
        let dram_pool = super::get_dram_pool();
        let updates = dram_pool.sparse_updates(in_kernel);
        for (slot, iov) in &updates {
            // SAFETY: a new segment's memory lives until it is released, and a released
            // segment's slot is cleared here before the slot takes another.
            unsafe {
                ring.submitter()
                    .register_buffers_update(*slot as u32, &[*iov], None)
            }
            .expect("largeobj: io_uring sparse buffer update failed");
            in_kernel[*slot as usize] = !iov.iov_base.is_null();
        }
        dram_pool.mark_sparse_registered(&updates);
    }

    /// The CQ poller loop — owns one pool's io_uring ring (received fully
    /// initialized). `pool` selects which pool's table a rebuild rebuilds.
    fn poller_loop(
        pool: PoolType,
        rx: Receiver<IoRequest>,
        shutdown: Arc<AtomicBool>,
        mut ring: io_uring::IoUring,
        sparse: bool,
        startup_segments: usize,
    ) {
        // Sparse table: which slots the kernel holds a buffer at.
        let mut in_kernel = vec![false; if sparse { super::MAX_SEGMENTS } else { 0 }];
        in_kernel
            .iter_mut()
            .take(startup_segments)
            .for_each(|r| *r = true);
        let mut pending: HashMap<u64, PendingOp> = HashMap::new();
        let mut next_token: u64 = 1;
        let mut channel_alive = true;
        let mut submit_error: Option<i32> = None;
        // When the pending rebuild was requested, for its log line.
        let mut rebuild_requested: Option<Instant> = None;
        loop {
            // Exit when shutdown requested and all in-flight ops are drained.
            if shutdown.load(Ordering::Relaxed) && pending.is_empty() {
                break;
            }
            // Rebuild the table once drained.
            // Only the DRAM ring rebuilds (NVMe is fixed-size).
            if pool == PoolType::Dram
                && REBUILD_PENDING.load(Ordering::SeqCst)
                && drained_for_rebuild()
            {
                let started = Instant::now();
                let iovecs = super::rebuild_dense_iovecs_for(pool);
                unsafe {
                    let _ = ring.submitter().unregister_buffers();
                    if !iovecs.is_empty() {
                        ring.submitter()
                            .register_buffers(&iovecs)
                            .expect("largeobj: io_uring register_buffers failed during a rebuild");
                    }
                }
                // Logged before the flag clears, so a reader that does not see this line
                // knows the rebuild is still pending.
                let waited = rebuild_requested
                    .take()
                    .map_or(0, |at| (started - at).as_millis());
                valkey_module::logging::log_notice(format!(
                    "largeobj: rebuilt the DRAM io_uring table: {} segments, waited {waited} ms \
                     for promotions, rebuild took {} ms",
                    iovecs.len(),
                    started.elapsed().as_millis()
                ));
                REBUILD_PENDING.store(false, Ordering::Relaxed);
            }
            // Channel disconnected without shutdown flag = bug. The sender lives
            // in an OnceLock for the entire process lifetime. If it's gone without
            // shutdown being set, something is seriously wrong.
            if !channel_alive && pending.is_empty() {
                if !shutdown.load(Ordering::Relaxed) {
                    panic!(
                        "largeobj: io_uring poller channel disconnected unexpectedly \
                         (shutdown flag not set)"
                    );
                }
                break;
            }
            // Phase 1: Drain channel → build SQEs.
            // Track which tokens belong to this batch so Phase 3b only errors
            // ops from this batch, not in-flight ops from previous iterations
            // whose buffers the kernel may still be accessing.
            let batch_start_token = next_token;
            let mut batch = 0;
            while batch < 64 {
                // If nothing is pending and this is the first iteration, block until
                // a request arrives. Zero CPU when idle, instant wakeup on work.
                // Once we have at least one pending op or one batched SQE, use try_recv
                // to drain without blocking.
                let req = if pending.is_empty() && batch == 0 {
                    match rx.recv() {
                        Ok(req) => req,
                        Err(_) => {
                            channel_alive = false;
                            break;
                        }
                    }
                } else {
                    match rx.try_recv() {
                        Ok(req) => req,
                        Err(crossbeam_channel::TryRecvError::Disconnected) => {
                            channel_alive = false;
                            break;
                        }
                        Err(crossbeam_channel::TryRecvError::Empty) => break,
                    }
                };
                let token = next_token;
                next_token += 1;
                let (sqe, op) = match req {
                    // Sparse table: update the changed slots now. Ops in flight use other
                    // slots, and a slot is cleared only once its segment is released, so
                    // nothing waits.
                    IoRequest::Rebuild if sparse => {
                        Self::update_sparse(&ring, &mut in_kernel);
                        continue;
                    }
                    IoRequest::Rebuild => {
                        // The rebuild is now pending. New promotions are skipped
                        // (REBUILD_PENDING) and the top-of-loop check rebuilds the
                        // table once in-progress promotions finish. No SQE to build.
                        // A request while one is already pending folds into it.
                        if !REBUILD_PENDING.swap(true, Ordering::SeqCst) {
                            rebuild_requested = Some(Instant::now());
                            valkey_module::logging::log_notice(format!(
                                "largeobj: DRAM io_uring table rebuild pending, waiting for {} \
                                 in-progress promotions",
                                ACTIVE_PROMOTIONS.load(Ordering::SeqCst)
                            ));
                        }
                        // When drained (`drained_for_rebuild`), break out of Phase 1
                        // so the outer loop hits the rebuild check immediately.
                        // Otherwise continue draining — the rebuild fires once
                        // promotions complete. (Without this break, recv()
                        // blocks waiting for a message that never comes: reads
                        // falling through to the NVMe pool during the rebuild go to the
                        // NVMe ring, not this one, so REBUILD_PENDING stays true
                        // and promotion never comes back through the DRAM pool.)
                        if drained_for_rebuild() {
                            break;
                        }
                        continue;
                    }
                    // The last in-progress promotion finished: same drain check.
                    IoRequest::Wake => {
                        if drained_for_rebuild() {
                            break;
                        }
                        continue;
                    }
                    IoRequest::Read { fd, op, tx } => {
                        let read_len = super::align_up(op.len as usize) as u32;
                        let mut iov = None;
                        let sqe = if op.use_fixed {
                            io_uring::opcode::ReadFixed::new(
                                io_uring::types::Fd(fd),
                                op.buf_ptr,
                                read_len,
                                op.iovec_index,
                            )
                            .offset(op.file_offset)
                            .build()
                            .user_data(token)
                        } else {
                            let v = iov.insert(Box::new(libc::iovec {
                                iov_base: op.buf_ptr as *mut libc::c_void,
                                iov_len: read_len as usize,
                            }));
                            io_uring::opcode::Readv::new(
                                io_uring::types::Fd(fd),
                                &**v as *const libc::iovec,
                                1,
                            )
                            .offset(op.file_offset)
                            .build()
                            .user_data(token)
                        };
                        (
                            sqe,
                            PendingOp::Read {
                                tx,
                                expected_bytes: op.len,
                                _iov: iov,
                            },
                        )
                    }
                    IoRequest::Write { fd, op, tx } => {
                        let write_len = super::align_up(op.len as usize) as u32;
                        let mut iov = None;
                        let sqe = if op.use_fixed {
                            io_uring::opcode::WriteFixed::new(
                                io_uring::types::Fd(fd),
                                op.buf_ptr as *const u8,
                                write_len,
                                op.iovec_index,
                            )
                            .offset(op.file_offset)
                            .build()
                            .user_data(token)
                        } else {
                            let v = iov.insert(Box::new(libc::iovec {
                                iov_base: op.buf_ptr as *mut libc::c_void,
                                iov_len: write_len as usize,
                            }));
                            io_uring::opcode::Writev::new(
                                io_uring::types::Fd(fd),
                                &**v as *const libc::iovec,
                                1,
                            )
                            .offset(op.file_offset)
                            .build()
                            .user_data(token)
                        };
                        (
                            sqe,
                            PendingOp::Write {
                                tx,
                                expected_bytes: op.len,
                                _iov: iov,
                            },
                        )
                    }
                };
                unsafe {
                    if ring.submission().is_full() {
                        let _ = ring.submit();
                    }
                    if ring.submission().push(&sqe).is_err() {
                        // SQ full even after flush — error the caller directly.
                        op.send_error(libc::EAGAIN);
                    } else {
                        pending.insert(token, op);
                    }
                }
                batch += 1;
            }
            // Phase 2: Submit + wait. Retry on EINTR (max 3 attempts).
            if !pending.is_empty() {
                for _ in 0..3 {
                    match ring.submit_and_wait(1) {
                        Ok(_) => break,
                        // Signal interrupted — normal, retry immediately.
                        Err(ref e) if e.raw_os_error() == Some(libc::EINTR) => continue,
                        // Kernel backpressure — reap CQEs in Phase 3, retry next loop.
                        // Self-resolving: kernel is actively processing, just needs time.
                        Err(ref e)
                            if e.raw_os_error() == Some(libc::EBUSY)
                                || e.raw_os_error() == Some(libc::EAGAIN) =>
                        {
                            break;
                        }
                        // Kernel can't allocate internal resources. Not self-resolving —
                        // reaping CQEs won't free the right memory. Flag it; Phase 3
                        // will error all remaining pending ops after reaping what it can.
                        Err(ref e) if e.raw_os_error() == Some(libc::ENOMEM) => {
                            submit_error = Some(libc::ENOMEM);
                            break;
                        }
                        // Unrecoverable: EFAULT (bad pointer), EINVAL (bad SQE),
                        // EBADF (ring dead), EPERM (environment broken).
                        Err(ref e) => {
                            panic!("largeobj: io_uring submit_and_wait unrecoverable: {}", e);
                        }
                    }
                }
            } else if shutdown.load(Ordering::Relaxed) {
                break;
            }
            // Phase 3: Reap CQEs → send results on oneshot channels.
            let mut completed = Vec::new();
            for cqe in ring.completion() {
                completed.push((cqe.user_data(), cqe.result()));
            }
            for (token, result) in completed {
                if let Some(op) = pending.remove(&token) {
                    match op {
                        PendingOp::Read {
                            tx, expected_bytes, ..
                        } => {
                            if result >= 0 && result as u64 >= expected_bytes {
                                let _ = tx.send(Ok(result as u64));
                            } else if result < 0 {
                                let _ = tx.send(Err(StorageError::IoError { code: -result }));
                            } else {
                                // Short read.
                                let _ = tx.send(Err(StorageError::IoError { code: libc::EIO }));
                            }
                        }
                        PendingOp::Write {
                            tx, expected_bytes, ..
                        } => {
                            if result >= 0 && result as u64 >= expected_bytes {
                                let _ = tx.send(Ok(()));
                            } else if result < 0 {
                                let _ = tx.send(Err(StorageError::IoError { code: -result }));
                            } else {
                                // Short write.
                                let _ = tx.send(Err(StorageError::IoError { code: libc::EIO }));
                            }
                        }
                    }
                }
            }
            // Phase 3b: If submit failed fatally (ENOMEM), error ops from this
            // batch only. In-flight ops from previous iterations stay in pending —
            // their buffers are still being accessed by the kernel via DMA, and
            // erroring them would let callers free buffers mid-I/O (corruption).
            if let Some(code) = submit_error.take() {
                let batch_tokens: Vec<u64> = pending
                    .keys()
                    .filter(|&&t| t >= batch_start_token)
                    .copied()
                    .collect();
                for token in batch_tokens {
                    if let Some(op) = pending.remove(&token) {
                        op.send_error(code);
                    }
                }
            }
            // Phase 4: CQ overflow detection — if the kernel dropped completions,
            // pending ops will never complete and tasks will hang forever.
            if ring.completion().overflow() > 0 {
                panic!(
                    "largeobj: io_uring CQ overflow detected ({} dropped). \
                     Pending ops will never complete. Aborting.",
                    ring.completion().overflow()
                );
            }
        }
    }
}
