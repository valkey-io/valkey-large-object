//! Unified streaming I/O driver — ONE driver for every GET/SET path.
//!
//! Every streaming operation moves an object's chunks from a **source** to a
//! **target**, one bounded window of chunks at a time:
//!
//! ```text
//!            ┌────────┐   per-chunk ready stream    ┌────────┐
//!   bytes ──▶│ Source │ ─────────────────────────▶ │ Target │──▶ bytes
//!            └────────┘   (produce as each ready)   └────────┘   (consume as each arrives)
//! ```
//!
//! The eight paths are just source/target pairs. `run_get` and `run_set` are thin
//! wrappers over one shared window loop (`drive_window`); each carries only its own
//! verb's work (GET verifies the on-disk header and may run a promotion progress
//! hook; SET computes the object CRC — TCP over the whole payload, EFA by combining
//! per-chunk transport CRCs; its caller writes the header), so neither signature carries
//! fields inert to the other.
//!
//! | Op  | Mode   | Transport | Source                 | Target                |
//! |-----|--------|-----------|------------------------|-----------------------|
//! | GET | Tiered | TCP       | `Source::NvmeRead`     | `Target::TcpReply`    |
//! | GET | Tiered | EFA       | `Source::NvmeRead`     | `Target::EfaWrite`    |
//! | GET | Dram   | TCP       | `Source::DramResident` | `Target::TcpReply`    |
//! | GET | Dram   | EFA       | `Source::DramResident` | `Target::EfaWrite`    |
//! | SET | Tiered | TCP       | `Source::TcpInline`    | `Target::NvmeWrite`   |
//! | SET | Tiered | EFA       | `Source::EfaRead`      | `Target::NvmeWrite`   |
//! | SET | Dram   | TCP       | `Source::TcpInline`    | `Target::DramResident`|
//! | SET | Dram   | EFA       | `Source::EfaRead`      | `Target::DramResident`|
//!
//! ## The seam is a per-chunk ready stream, so interleave falls out for free
//!
//! `drive_window` does NOT "produce the whole batch, then consume the whole batch".
//! Each of its `batch_width` lanes runs a chunk's `Source::produce` and, **as soon
//! as it resolves**, hands that chunk to `Target::consume`, then starts its next
//! chunk. So the target acts on chunk *i* the instant its source
//! read lands — the Tiered-EFA SET network↔disk overlap that used to be a
//! hand-written special case is now the generic behaviour of every path.
//!
//! DRAM is the degenerate case: `Source::DramResident::produce` resolves
//! immediately (bytes already resident) and `Target::DramResident::consume` is a
//! no-op (bytes land in the pool buffer directly). No spawn, no wait — the same
//! loop, trivially fast.
//!
//! ## Window = backpressure = buffer-reuse safety
//!
//! At most `batch_width` chunks are in flight, one per lane. With a rotating window
//! of `batch_width` pool buffers, each lane owns one buffer and reuses it only after
//! its previous chunk's consume completed, so a buffer is never overwritten while an
//! in-flight WriteFixed / fi_write still references it. A lane refills as soon as its
//! chunk is done, so the window stays full instead of draining between batches. The
//! lane count IS the bound; there is no separate channel to size.
//!
//! ## Cleanup model
//!
//! The write targets take a raw `fd`; the CALLER owns the `Arc<ObjectFile>` (and
//! its `OwnedFd`), whose Drop unlinks the file and releases the NVMe disk budget,
//! and keeps that owner alive for the whole transfer. The driver does NO teardown
//! — on any error it returns it and the caller's early `return` drops the
//! ObjectFile (closing the fd, unlinking, releasing budget). On success the target
//! yields the object CRC to commit.

// The pool/transport seams are internal traits used only within this crate; the
// raw-pointer buffer accessors and async trait methods are idiomatic here.
#![allow(async_fn_in_trait)]

use std::os::unix::io::RawFd;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use futures::stream::FuturesUnordered;
use futures::StreamExt;

use valkey_module::{ValkeyError, ValkeyValue};

use crate::data_type::ObjectId;
use crate::storage::{
    self, uring, ChunkIterator, ChunkRef, ClientEFAAddress, Crc, ObjectContext, SegmentBuffer,
};
use crate::transport::Session;

// `Crc` (a CRC32C checksum value) is defined in `storage` and imported below —
// `produce` returns `Option<Crc>` so the value reads as "maybe a checksum".

// ═══════════════════════════════════════════════════════════════════════════
//  Source: where each chunk's bytes come from (a closed set of 4 behaviours)
// ═══════════════════════════════════════════════════════════════════════════

/// The four ways a chunk's bytes become present in its window buffer. `produce`
/// resolves when the chunk is ready; the driver fires a batch of them and consumes
/// each as it lands, so a slow source (NVMe/EFA read) interleaves with the target
/// while a resident source (DRAM) resolves instantly. `pool` backs the buffers
/// (Nvme streaming vs Dram promotion for NvmeRead; Nvme vs Dram SET for the rest).
pub enum Source<'a> {
    /// io_uring ReadFixed from the NVMe file (GET). Same read whether the buffers
    /// are the NVMe streaming window or the DRAM promotion buffers.
    NvmeRead {
        buffers: &'a [SegmentBuffer],
        pool: Pool,
    },
    /// Bytes already resident in the DRAM object buffers (GET) — nothing to fetch.
    DramResident {
        buffers: &'a [SegmentBuffer],
        pool: Pool,
    },
    /// fi_read each chunk from the client into its buffer (SET).
    EfaRead {
        buffers: &'a [SegmentBuffer],
        pool: Pool,
        session: Arc<Session>,
    },
    /// memcpy inline command bytes into the buffer (SET); resolves immediately.
    TcpInline {
        buffers: &'a [SegmentBuffer],
        pool: Pool,
        data: &'a [u8],
    },
}

impl Source<'_> {
    /// The window buffers and their backing pool — shared by every variant.
    fn parts(&self) -> (&[SegmentBuffer], Pool) {
        match self {
            Source::NvmeRead { buffers, pool }
            | Source::DramResident { buffers, pool }
            | Source::EfaRead { buffers, pool, .. }
            | Source::TcpInline { buffers, pool, .. } => (buffers, *pool),
        }
    }

    fn buffer_ptr(&self, i: usize) -> *mut u8 {
        let (buffers, pool) = self.parts();
        pool.ptr(&buffers[i])
    }

    /// Make `chunk`'s bytes present in its buffer. `Ok(Some(crc))` carries the
    /// transport CRC for an EFA read (SET); the other sources return `Ok(None)`.
    ///
    /// "produce" is the stream's term, not the client data direction: GET produces
    /// from NVMe or DRAM (DRAM is a no-op — bytes already resident); SET produces
    /// from EFA (fi_read from the client) or TCP (memcpy the inline payload).
    async fn produce(
        &self,
        fd: Option<RawFd>,
        chunk: &ChunkRef,
        chunk_size: usize,
    ) -> Result<Option<Crc>, StreamError> {
        let (buffers, pool) = self.parts();
        let buf = &buffers[chunk.buffer_idx];
        match self {
            Source::NvmeRead { .. } => {
                let rx = uring::submit_read(
                    pool.pool_id(),
                    fd.expect("NvmeRead requires an fd"),
                    uring::UringOp {
                        iovec_index: pool.iovec(buf),
                        buf_ptr: pool.ptr(buf),
                        file_offset: chunk.index as u64 * chunk_size as u64,
                        len: chunk.user_data_len as u64,
                        use_fixed: pool.is_io_uring_registered(buf),
                    },
                );
                match rx.await {
                    Ok(Ok(_)) => Ok(None),
                    _ => Err(StreamError::NvmeRead),
                }
            }
            Source::DramResident { .. } => Ok(None), // resident
            Source::EfaRead { session, .. } => {
                let addrs = chunk.addrs.as_ref().expect("EFA chunk missing addrs");
                let crc =
                    efa_transfer_addrs(session, pool.ptr(buf) as usize, addrs, EfaDirection::Read)
                        .await
                        .map_err(|_| StreamError::EfaRead)?;
                Ok(Some(crc))
            }
            Source::TcpInline { data, .. } => {
                let src_offset = chunk.index as usize * chunk_size;
                let src = &data[src_offset..src_offset + chunk.user_data_len];
                // SAFETY: dst is this chunk's pool buffer (>= chunk.user_data_len); src in-bounds.
                unsafe {
                    std::ptr::copy_nonoverlapping(src.as_ptr(), pool.ptr(buf), chunk.user_data_len)
                };
                Ok(None)
            }
        }
    }
}

// ═══════════════════════════════════════════════════════════════════════════
//  Target: what happens to each chunk once its bytes are ready (closed set of 4)
// ═══════════════════════════════════════════════════════════════════════════

/// The four ways a ready chunk is consumed. `consume` returns a future so a slow
/// target (NVMe/EFA write) interleaves with the next chunk's source; a resident
/// target (DRAM) is a no-op.
///
/// Mirror of `produce`: GET consumes to the client — accumulate into the reply
/// (TCP) or fi_write to the client (EFA); SET consumes to storage — WriteFixed to
/// NVMe (Tiered) or a no-op (DRAM, bytes already landed in the pool buffer).
pub enum Target<'a> {
    /// Copy each chunk to its offset in the reply buffer (GET TCP); bench = size only.
    /// Chunks complete in any order, so the reply is filled by offset, not appended;
    /// `filled` counts the bytes written so `into_reply` can set the length safely.
    TcpReply {
        reply: std::sync::Mutex<(Vec<u8>, usize)>,
        bench: bool,
    },
    /// fi_write each ready chunk to the client (GET EFA).
    EfaWrite { session: Arc<Session> },
    /// io_uring WriteFixed each ready chunk to the NVMe file (SET tiered).
    /// `pool` backs `buffers`: the staging window, or the DRAM object (write-back flush).
    NvmeWrite {
        buffers: &'a [SegmentBuffer],
        pool: Pool,
    },
    /// Bytes already landed in the DRAM buffer via the source (SET dram) — no-op.
    DramResident,
}

impl Target<'_> {
    /// GET TCP reply constructor.
    pub fn tcp_reply(obj_len: u64, bench: bool) -> Self {
        Target::TcpReply {
            reply: std::sync::Mutex::new((
                if bench {
                    Vec::new()
                } else {
                    Vec::with_capacity(obj_len as usize)
                },
                0,
            )),
            bench,
        }
    }

    /// GET reply after the loop: collected bytes, or obj_len in bench mode.
    /// Only valid on `TcpReply`; the EFA GET reply is [obj_len, crc32c] built by the caller.
    pub fn into_reply(self, obj_len: u64) -> ValkeyValue {
        match self {
            Target::TcpReply { reply, bench } => {
                if bench {
                    ValkeyValue::Integer(obj_len as i64)
                } else {
                    let (mut data, filled) = reply.into_inner().expect("reply lock poisoned");
                    assert_eq!(filled as u64, obj_len, "TCP GET reply not fully filled");
                    // SAFETY: every chunk was copied to its own offset, and together they
                    // cover all `obj_len` bytes of the capacity reserved in `tcp_reply`.
                    unsafe { data.set_len(filled) };
                    ValkeyValue::StringBuffer(data)
                }
            }
            _ => unreachable!("into_reply is only called on the TcpReply GET target"),
        }
    }

    async fn consume(
        &self,
        fd: Option<RawFd>,
        chunk: &ChunkRef,
        buf_ptr: usize,
        chunk_size: usize,
    ) -> Result<(), StreamError> {
        match self {
            Target::TcpReply { reply, bench } => {
                if !*bench {
                    let offset = chunk.index as usize * chunk_size;
                    let mut guard = reply.lock().expect("reply lock poisoned");
                    let (data, filled) = &mut *guard;
                    assert!(
                        offset + chunk.user_data_len <= data.capacity(),
                        "TCP GET chunk past the reply buffer"
                    );
                    // SAFETY: the source buffer holds `chunk.user_data_len` bytes it just
                    // produced, and the destination range is inside the reserved capacity.
                    unsafe {
                        std::ptr::copy_nonoverlapping(
                            buf_ptr as *const u8,
                            data.as_mut_ptr().add(offset),
                            chunk.user_data_len,
                        );
                    }
                    *filled += chunk.user_data_len;
                }
                Ok(())
            }
            Target::EfaWrite { session } => {
                let addrs = chunk.addrs.as_ref().expect("EFA chunk missing addrs");
                efa_transfer_addrs(session, buf_ptr, addrs, EfaDirection::Write)
                    .await
                    .map(|_| ())
                    .map_err(|_| StreamError::EfaWrite)
            }
            Target::NvmeWrite { buffers, pool } => {
                let buf = &buffers[chunk.buffer_idx];
                let rx = uring::submit_write(
                    pool.pool_id(),
                    fd.expect("NvmeWrite requires an fd"),
                    uring::UringOp {
                        iovec_index: pool.iovec(buf),
                        buf_ptr: pool.ptr(buf),
                        file_offset: chunk.index as u64 * chunk_size as u64,
                        len: chunk.user_data_len as u64,
                        use_fixed: pool.is_io_uring_registered(buf),
                    },
                );
                match rx.await {
                    Ok(Ok(())) => Ok(()),
                    _ => Err(StreamError::NvmeWrite),
                }
            }
            Target::DramResident => Ok(()),
        }
    }
}

// ═══════════════════════════════════════════════════════════════════════════
//  Pool selector: which pool backs a source's buffers
// ═══════════════════════════════════════════════════════════════════════════

/// `NvmeSource` and `EfaSource` each serve buffers backed by EITHER pool (NVMe
/// streaming vs DRAM promotion for NvmeSource; Tiered vs Dram SET for EfaSource).
/// Two known variants, resolved statically — no trait, no vtable, no generic on
/// the driver. The two methods forward to the accessors both pools already expose.
#[derive(Clone, Copy)]
pub enum Pool {
    Nvme(&'static storage::NVMePool),
    Dram(&'static storage::DRAMPool),
}
impl Pool {
    pub(crate) fn ptr(&self, b: &SegmentBuffer) -> *mut u8 {
        match self {
            Pool::Nvme(p) => p.buffer_ptr(b),
            Pool::Dram(p) => p.buffer_ptr(b),
        }
    }
    pub(crate) fn iovec(&self, b: &SegmentBuffer) -> u16 {
        match self {
            Pool::Nvme(p) => p.iovec_index_for_buf(b),
            Pool::Dram(p) => p.iovec_index_for_buf(b),
        }
    }
    /// Whether the buffer's segment is registered in the kernel io_uring buffer
    /// table — drives the per-op fixed vs non-fixed path. Startup segments are
    /// registered; a segment added by expand() is not until the pool's poller
    /// rebuilds the table.
    pub(crate) fn is_io_uring_registered(&self, b: &SegmentBuffer) -> bool {
        match self {
            Pool::Nvme(p) => p.is_buf_io_uring_registered(b),
            Pool::Dram(p) => p.is_buf_io_uring_registered(b),
        }
    }
    /// Which pool's io_uring ring backs these buffers — routes each op to the
    /// engine that owns its buffer's registered table.
    pub(crate) fn pool_id(&self) -> uring::PoolType {
        match self {
            Pool::Nvme(_) => uring::PoolType::Nvme,
            Pool::Dram(_) => uring::PoolType::Dram,
        }
    }
}

// ═══════════════════════════════════════════════════════════════════════════
//  Errors + progress policy
// ═══════════════════════════════════════════════════════════════════════════

/// Which stage failed — the caller maps this to its reply string + metric.
#[derive(Clone, Copy)]
pub enum StreamError {
    NvmeRead,
    NvmeWrite,
    EfaRead,
    EfaWrite,
}

/// Map a `StreamError` to its metric + reply string and send the error.
/// One place, so every path that drives `run_get` / `run_set` reports failures
/// identically.
pub(crate) fn reply_stream_err(
    thread_ctx: &valkey_module::ThreadSafeContext<valkey_module::BlockedClient>,
    e: StreamError,
) {
    use StreamError::*;
    let (metric, err): (&std::sync::atomic::AtomicU64, &str) = match e {
        NvmeRead => (&crate::info::DISK_READ_ERRORS, crate::errors::ERR_DISK_READ),
        NvmeWrite => (
            &crate::info::DISK_WRITE_ERRORS,
            crate::errors::ERR_DISK_WRITE,
        ),
        EfaRead => (&crate::info::RDMA_READ_ERRORS, crate::errors::ERR_RDMA_READ),
        EfaWrite => (
            &crate::info::RDMA_WRITE_ERRORS,
            crate::errors::ERR_RDMA_WRITE,
        ),
    };
    crate::engine::reply_err(thread_ctx, metric, ValkeyError::Str(err));
}

/// DRAM-promotion side effects run around the batch loop (GET only). When present,
/// the driver marks Ready on completion and, on a source (NVMe) error,
/// evicts the half-filled DRAM entry; on a target (EFA) error it keeps reading so
/// the DRAM copy still fills for coalesced waiters, replying the error at the end.
pub struct PromotionProgress<'a> {
    pub obj_ctx: &'a Arc<ObjectContext>,
    pub dram_pool: &'static storage::DRAMPool,
    pub object_id: ObjectId,
}

// ═══════════════════════════════════════════════════════════════════════════
//  The driver job + the ONE run() loop
// ═══════════════════════════════════════════════════════════════════════════

/// Everything the loop needs that isn't the source/target themselves.
pub struct StreamJob {
    /// NVMe file fd — `Some` on NVMe GET/SET, `None` on DRAM (no file). Only the
    /// `NvmeRead`/`NvmeWrite` arms read it; other arms never touch it.
    pub fd: Option<RawFd>,
    pub obj_len: u64,
    pub chunk_size: usize,
    /// NVMe object id — `Some` on NVMe GET/SET, whose file header GET reads;
    /// `None` on DRAM (no file, no header).
    pub object_id: Option<ObjectId>,
    /// GET verifies this against the file header; 0 on SET.
    pub crc32c_expected: Crc,
    /// Window width — SQEs/transfers in flight per batch, and the buffer-reuse bound.
    pub batch_width: usize,
}

impl StreamJob {
    /// A StreamJob for the DRAM path (GET serve from resident buffers, or DRAM
    /// SET): no file, so no fd, no `object_id` and no file-header work.
    /// `crc32c_expected` is the GET's expected CRC, or 0 on SET.
    pub fn for_dram(
        obj_len: u64,
        chunk_size: usize,
        crc32c_expected: Crc,
        batch_width: usize,
    ) -> Self {
        StreamJob {
            fd: None,
            obj_len,
            chunk_size,
            object_id: None,
            crc32c_expected,
            batch_width,
        }
    }

    /// A StreamJob for the NVMe path: GET verifies the file header before the data
    /// reads; a SET's caller writes it after `run_set`. `crc32c_expected` is the GET's
    /// expected CRC, or 0 on SET (its CRC is computed after the loop).
    pub fn for_nvme(
        fd: RawFd,
        obj_len: u64,
        chunk_size: usize,
        object_id: ObjectId,
        crc32c_expected: Crc,
        batch_width: usize,
    ) -> Self {
        StreamJob {
            fd: Some(fd),
            obj_len,
            chunk_size,
            object_id: Some(object_id),
            crc32c_expected,
            batch_width,
        }
    }
}

/// The single streaming driver. Moves every chunk from `source` to `target`,
/// interleaving per chunk within a window, preserving all of main's semantics.
///
/// Test hook: inject a synthetic promotion failure before any NVMe reads start.
/// Mimics drive_window's source-error path (set_promotion_failure → remove_object)
/// but inserts a configurable pause between the two to widen the race window so a
/// concurrent GET deterministically sees the failed Filling entry before removal.
/// Callers gate on `progress.is_some() && test_fail_promotion_read()` to avoid
/// constructing the future in production.
async fn test_inject_promotion_failure(p: &PromotionProgress<'_>) -> Result<(), StreamError> {
    p.obj_ctx
        .set_promotion_failure(storage::PromotionFailureReason::ReadError);
    let pause_ms = crate::test_pause_after_promotion_failure_ms();
    if pause_ms > 0 {
        tokio::task::spawn_blocking(move || {
            std::thread::sleep(std::time::Duration::from_millis(pause_ms));
        })
        .await
        .ok();
    }
    p.dram_pool.remove_object(&p.object_id);
    Err(StreamError::NvmeRead)
}

/// The shared window loop for BOTH verbs. The window is `batch_width` lanes; lane `j`
/// moves chunks `j`, `j + width`, `j + 2*width`, ... one at a time, each produce →
/// (record CRC) → consume. A lane starts its next chunk as soon as its last one is
/// done, so the window stays full until the object runs out of chunks: one slow chunk
/// holds back only its own lane, not every chunk after it. This is the only code GET
/// and SET share, so it lives here once; `run_get` / `run_set` wrap it with their own
/// pre/post work.
///
/// Buffer reuse: a lane's chunks share one buffer when the buffers are a rotating
/// window (`buffer_idx == index % width`), and each chunk has its own when the buffers
/// hold the whole object (`buffer_idx == index`). Either way no two chunks in flight
/// share a buffer, and a lane reuses its buffer only after its last chunk's consume
/// (the WriteFixed / fi_write that references it) completed.
///
/// `progress` present ⇒ DRAM promotion (a GET): a target (EFA-write) error is
/// latched but the lanes keep filling DRAM for coalesced waiters, and the loop
/// marks Ready on completion. Absent ⇒ a target error stops every lane.
/// A source error always stops every lane and aborts (evicting the half-filled DRAM
/// entry under `progress`). Every lane finishes its chunk in flight before the loop
/// returns, so no buffer is released while the kernel or the NIC still uses it.
///
/// Returns the (advanced) iterator — so the caller can compute the object CRC from
/// its recorded per-chunk checksums — and the latched target error, if any.
async fn drive_window(
    job: &StreamJob,
    mut chunk_iter: ChunkIterator,
    source: &Source<'_>,
    target: &Target<'_>,
    progress: Option<&PromotionProgress<'_>>,
) -> Result<(ChunkIterator, Option<StreamError>), StreamError> {
    if let Some(p) = progress {
        if crate::test_fail_promotion_read() {
            test_inject_promotion_failure(p).await?;
        }
    }
    let total_chunks = chunk_iter.total_chunks() as usize;
    let width = job.batch_width.min(total_chunks);
    // Snapshot every chunk up front (next_chunk lazily maps the EFA addrs).
    let chunks: Vec<ChunkRef> = (0..total_chunks)
        .map(|_| {
            let c = chunk_iter
                .next_chunk()
                .expect("ChunkIterator out of bounds")
                .clone();
            let i = c.index as usize;
            assert!(
                c.buffer_idx == i || c.buffer_idx == i % width,
                "drive_window: chunk {i} in buffer {} would share it with another lane",
                c.buffer_idx
            );
            c
        })
        .collect();

    let stop = AtomicBool::new(false);
    let source_err: Mutex<Option<StreamError>> = Mutex::new(None);
    let target_err: Mutex<Option<StreamError>> = Mutex::new(None);
    let crcs: Mutex<Vec<(u32, Crc)>> = Mutex::new(Vec::new());
    let latch = |slot: &Mutex<Option<StreamError>>, e: StreamError| {
        slot.lock()
            .expect("stream error lock poisoned")
            .get_or_insert(e);
    };
    let target_failed = || {
        target_err
            .lock()
            .expect("stream error lock poisoned")
            .is_some()
    };

    let lane = |first: usize| {
        let (chunks, stop, source_err, target_err, crcs) =
            (&chunks, &stop, &source_err, &target_err, &crcs);
        async move {
            for chunk in chunks[first..].iter().step_by(width) {
                if stop.load(Ordering::Relaxed) {
                    return;
                }
                match source.produce(job.fd, chunk, job.chunk_size).await {
                    // Once a target error is latched, stop feeding the target but keep
                    // producing so a promotion's DRAM copy still fills for waiters.
                    Ok(produced_crc) => {
                        // EFA-read SET yields a per-chunk transport CRC; run_set combines them.
                        if let Some(crc) = produced_crc {
                            crcs.lock()
                                .expect("crc lock poisoned")
                                .push((chunk.index, crc));
                        }
                        if target_failed() {
                            continue;
                        }
                        let buf_ptr = source.buffer_ptr(chunk.buffer_idx) as usize;
                        if let Err(e) = target.consume(job.fd, chunk, buf_ptr, job.chunk_size).await
                        {
                            latch(target_err, e);
                            if progress.is_none() {
                                stop.store(true, Ordering::Relaxed);
                            }
                        }
                    }
                    Err(e) => {
                        latch(source_err, e);
                        stop.store(true, Ordering::Relaxed);
                    }
                }
            }
        }
    };
    futures::future::join_all((0..width).map(lane)).await;

    for (index, crc) in crcs.into_inner().expect("crc lock poisoned") {
        chunk_iter.record_checksum(index, crc);
    }
    let target_err = target_err.into_inner().expect("stream error lock poisoned");

    // A source error is fatal to the whole op (bad disk read / lost client read).
    if let Some(e) = source_err.into_inner().expect("stream error lock poisoned") {
        if let Some(p) = progress {
            p.obj_ctx
                .set_promotion_failure(storage::PromotionFailureReason::ReadError);
            p.dram_pool.remove_object(&p.object_id); // evict half-filled DRAM entry
        }
        return Err(e);
    }

    // A target (client-transfer) error: without a progress hook (streaming GET
    // or any SET) abort; a DRAM promotion surfaces it to the caller after filling.
    if let Some(e) = target_err {
        if progress.is_none() {
            return Err(e);
        }
    }

    if let Some(p) = progress {
        p.obj_ctx.mark_ready();
    }
    Ok((chunk_iter, target_err))
}

/// GET driver: verify the on-disk FileHeader, then move every chunk source →
/// target through the shared window. No header write, no committed CRC — the
/// caller builds the reply from the target. Returns the latched target error
/// (`Some` only for a DRAM promotion whose client transfer failed mid-fill).
pub async fn run_get(
    job: &StreamJob,
    chunk_iter: ChunkIterator,
    source: &Source<'_>,
    target: &Target<'_>,
    progress: Option<&PromotionProgress<'_>>,
) -> Result<Option<StreamError>, StreamError> {
    // GET pairs a GET source with a GET target; callers guarantee this.
    assert!(
        matches!(
            source,
            Source::NvmeRead { .. } | Source::DramResident { .. }
        ) && matches!(target, Target::TcpReply { .. } | Target::EfaWrite { .. }),
        "run_get called with a non-GET source/target pairing"
    );
    if let Some(object_id) = job.object_id {
        // NVMe GET verifies the file header before the data reads.
        storage::read_and_verify_file_header(
            job.fd.expect("GET header read requires an fd"),
            object_id,
            job.obj_len,
            job.crc32c_expected,
        );
    }
    let (_chunk_iter, target_err) = drive_window(job, chunk_iter, source, target, progress).await?;
    Ok(target_err)
}

/// SET driver: move every chunk source → target through the shared window, then
/// compute the object CRC (`object_crc`). No header, no progress, no target-error
/// latching (a SET has no progress hook, so any target error already aborted in
/// `drive_window`). Returns the object CRC; an NVMe SET's caller then writes the
/// FileHeader (`ObjectFile::write_header`).
///
/// `object_crc`: SET-TCP checksums the whole payload post-hoc (one pass over the
/// full `data`, ignoring the iterator); SET-EFA combines the per-chunk transport
/// CRCs. TCP's closure takes `|_|` because it has the whole payload in `data`; only
/// EFA needs the iterator's per-chunk CRCs.
pub async fn run_set(
    job: &StreamJob,
    chunk_iter: ChunkIterator,
    source: &Source<'_>,
    target: &Target<'_>,
    object_crc: impl FnOnce(&ChunkIterator) -> Crc,
) -> Result<u32, StreamError> {
    // SET pairs a SET source with a SET target; callers guarantee this.
    assert!(
        matches!(
            source,
            Source::EfaRead { .. } | Source::TcpInline { .. } | Source::DramResident { .. }
        ) && matches!(target, Target::NvmeWrite { .. } | Target::DramResident),
        "run_set called with a non-SET source/target pairing"
    );
    let (chunk_iter, _target_err) = drive_window(job, chunk_iter, source, target, None).await?;
    Ok(object_crc(&chunk_iter))
}

// ═══════════════════════════════════════════════════════════════════════════
//  EFA transport primitive (moved here from engine.rs — its only callers are the
//  EfaSource / EfaTarget above, so it lives with them)
// ═══════════════════════════════════════════════════════════════════════════

/// Direction for EFA multi-address transfers.
#[derive(Clone, Copy, PartialEq)]
pub enum EfaDirection {
    Read,
    Write,
}

/// EFA transfer for ONE chunk. Called once per chunk — from `Source::produce`
/// (Read, the SET path) and `Target::consume` (Write, the GET path). `addrs` is
/// that single chunk's client-side scatter list: a chunk may map to several client
/// memory regions, one `(remote_addr, len, rkey)` sub-transfer each.
///
/// Fires this chunk's sub-transfers in parallel via `FuturesUnordered` and returns
/// the chunk's combined transport CRC32C (Read/SET) or 0 (Write/GET, checksum
/// unneeded). This is the INTRA-chunk combination (across one chunk's addresses);
/// the caller's `combine_checksums` later does the INTER-chunk combination
/// (across all chunks) into the whole-object CRC.
pub(crate) async fn efa_transfer_addrs(
    session: &Arc<Session>,
    buf_ptr: usize,
    addrs: &[ClientEFAAddress],
    direction: EfaDirection,
) -> Result<u32, ValkeyError> {
    // TODO: Track specific EFA error types (e.g. timeout, connection reset) before
    // collapsing to the generic ERR_RDMA_READ/ERR_RDMA_WRITE reply string.
    let (err_str, moved_bytes) = match direction {
        EfaDirection::Write => (
            crate::errors::ERR_RDMA_WRITE,
            &crate::info::RDMA_WRITE_BYTES,
        ),
        EfaDirection::Read => (crate::errors::ERR_RDMA_READ, &crate::info::RDMA_READ_BYTES),
    };
    let mut indexed_futures = FuturesUnordered::new();
    let mut buf_offset = 0usize;
    let mut failed = false;
    let fail_partial = crate::test_rdma_fail_partial();
    for (i, &(addr, len, rkey)) in addrs.iter().enumerate() {
        // Hidden test hook: after the first successful post, inject a failure
        // so the await loop exercises the inline drain path. Only takes effect
        // when addrs has more than one entry, meaning a chunk spans more
        // than one client address.
        if fail_partial && i > 0 {
            failed = true;
            break;
        }
        let transfer = match direction {
            EfaDirection::Write => {
                session.write((buf_ptr + buf_offset) as *mut u8, len, rkey, addr)
            }
            EfaDirection::Read => session.read((buf_ptr + buf_offset) as *mut u8, len, rkey, addr),
        };
        match transfer {
            Ok(t) => {
                indexed_futures.push(async move { (i, t.await) });
                buf_offset += len;
            }
            // Posted RMAs can't be aborted, so break and let the await loop
            // drain already-submitted transfers before returning the error.
            Err(e) => {
                valkey_module::logging::log_debug(format!(
                    "EFA submit failed on sub-transfer {i}: {e}"
                ));
                failed = true;
                break;
            }
        }
    }
    let mut results: Vec<Option<u32>> = vec![None; addrs.len()];
    while let Some((idx, (outcome, _operand))) = indexed_futures.next().await {
        // Drained transfers count too: their bytes still moved.
        if outcome.is_ok() {
            moved_bytes.fetch_add(addrs[idx].1 as u64, Ordering::Relaxed);
        }
        // Already failing — remaining futures are in-flight RMAs being drained.
        if failed {
            crate::info::RDMA_DISCARDED_TRANSFERS.fetch_add(1, Ordering::Relaxed);
            continue;
        }
        let done = match outcome {
            Ok(d) => d,
            Err(e) => {
                valkey_module::logging::log_debug(format!(
                    "EFA transfer {idx} completed with error: {e}"
                ));
                failed = true;
                continue;
            }
        };
        results[idx] = match direction {
            // SET path: transport must provide a checksum for CRC combination.
            EfaDirection::Read => Some(
                done.checksum
                    .expect("EFA Read completion missing checksum — transport must provide CRC"),
            ),
            // GET path: checksum not needed (already stored in FileHeader).
            EfaDirection::Write => Some(0),
        };
    }
    // All in-flight RMAs have completed. If any failed, return the error now
    // that no DMA is outstanding and buffers are safe to release.
    if failed {
        return Err(ValkeyError::Str(err_str));
    }
    // GET (Write) path: callers ignore the returned CRC — skip combination.
    if matches!(direction, EfaDirection::Write) {
        return Ok(0);
    }
    // Intra-chunk checksum accumulation: combine the CRCs of this chunk's
    // sub-transfers (one per client address) into a single per-chunk CRC.
    let mut combined = results[0].expect("EFA transfer result missing") as u64;
    for i in 1..results.len() {
        combined = crc_fast::checksum_combine(
            crc_fast::CrcAlgorithm::Crc32Iscsi,
            combined,
            results[i].expect("EFA transfer result missing") as u64,
            addrs[i].1 as u64,
        );
    }
    Ok(combined as u32)
}
