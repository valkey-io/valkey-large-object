//! Command Engine — routes GET/SET through the correct path based on
//! operating mode (DRAM-only vs Tiered) and transport (TCP vs EFA).
//!
//! Architecture:
//!   TCP GET, DRAMPool hit       → serve inline (no tokio)
//!   TCP GET, DRAMPool miss      → tokio task (Tiered: NVMe read; DRAM-only: impossible)
//!   TCP SET, DRAM-only          → inline (alloc + memcpy, no NVMe)
//!   TCP SET, Tiered             → tokio task (NVMe write)
//!   EFA anything                → tokio task
//!
//! Streaming:
//!   All paths use multi-buffer chunked I/O via ChunkIterator. NVMe paths
//!   keep the FileHeader in an xattr, data from offset 0. SET computes CRC
//!   incrementally per chunk; GET verifies CRC via FileHeader comparison only
//!   (no rolling hash on the read path).
//!
//! Promotion (Tiered GET miss):
//!   If admission policy says yes → alloc ObjectContext in DRAMPool,
//!   ReadFixed directly into DRAMPool buffers, mark Filling→Ready.
//!   Concurrent GETs coalesce on Filling ObjectContext.

use std::os::unix::io::{AsRawFd, RawFd};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use valkey_module::{raw, NotifyEvent, ValkeyError, ValkeyValue, VALKEY_OK};

use crate::data_type::{LoValue, ObjectId, LO_TYPE};
use crate::errors;
use crate::info;
use crate::storage::{self, nvme, ChunkIterator, Crc, ObjectContext, ObjectFile};
use crate::transport::Session;
use crate::OperatingMode;

// ─── In-flight pin invariant ─────────────────────────────────────────────────
//
// A DEL / overwrite / expiry / eviction / flush runs `lo_free`, which drops the
// keyspace's refs — the DRAM map's `Arc<ObjectContext>` and `LoValue.file` — at
// any await point of an in-flight request. So any async request that reads or
// writes keyspace-reachable backing state across an `.await` MUST hold its own
// clone of that state for the whole operation.
//
// Must pin `Arc<ObjectContext>` (owns the DRAM buffer; its Drop frees it):
//   - Every DRAM serve that transfers a map-resident object — `cmd_get_from_dram`
//     (TCP and EFA, both on a worker), and the promotion serve in `cmd_get_tiered` /
//     `cmd_get_tiered_run`.
//   - The promotion read, whose target buffer lives in the Filling `ObjectContext`
//     already inserted in the map — the task moves that Arc in for the read.
//   NOT needed on SET: the buffer is private until `set_value` + `insert_object`
//   commit it, so no concurrent free can reach it.
//
// Must pin `Arc<ObjectFile>` (the object's on-disk existence; its Drop unlinks). The
// open fd is a separate `Arc<ObjectFd>` from `ensure_open`, held for the read's duration:
//   - Every Tiered request that READS the object: the NVMe promotion read and the
//     transient NVMe read (both in `cmd_get_tiered` / `cmd_get_tiered_run`), and — by the
//     blanket rule — the DRAM serve that follows a promotion. The `ObjectFile` pin
//     is held for the whole request, read plus transfer, via `_keep_alive = (file, fd)`.
//   NOT needed in Dram mode (there is no `ObjectFile`), and NOT on the SET write
//   path: the `ObjectFile` is moved into the `LoValue` at commit (`commit_lo_value`),
//   never read during the write. An overwritten old `ObjectFile` is protected by refcount
//   on the replaced `LoValue` (via `lo_free`), not by the writer.
// ─────────────────────────────────────────────────────────────────────────────

// ─── Transport context passed to engine ──────────────────────────────────────

pub enum Transport {
    Tcp,
    Efa {
        session: Arc<Session>,
        /// The client's memory regions, in the order it listed them. ChunkIterator
        /// consumes them front to back and straddles their boundaries.
        addrs: Vec<storage::ClientEFAAddress>,
    },
}

/// Resolved object identity for GET operations — the subset of LoValue fields
/// needed by async read tasks.
struct GetObjectInfo {
    object_id: ObjectId,
    obj_len: u64,
    crc32c: Crc,
}

/// Object identity for SET operations — shared fields passed to async write tasks.
struct SetObjectInfo {
    object_id: ObjectId,
    obj_len: u64,
    key_name: Vec<u8>,
    /// Optional client-supplied CRC32C for end-to-end integrity verification.
    /// When Some, the server compares the post-transfer CRC against this value
    /// and rejects the SET on mismatch.
    client_crc: Option<u32>,
}

// ─── Blocked Request ─────────────────────────────────────────────────────────

/// INFO `inflight_requests`: `BlockedRequest::new` counts a request in, its `Drop` counts it out.
static INFLIGHT_REQUESTS: AtomicU64 = AtomicU64::new(0);

pub fn inflight_requests() -> u64 {
    INFLIGHT_REQUESTS.load(Ordering::Relaxed)
}

/// An async GET or SET, over TCP or RDMA. Its client stays blocked until this drops, and
/// `commandstats` counts the time in between toward the command.
pub(crate) struct BlockedRequest {
    thread_ctx: valkey_module::ThreadSafeContext<valkey_module::BlockedClient>,
    /// The client's selected db when it blocked.
    db: i32,
}

impl BlockedRequest {
    fn new(ctx: &valkey_module::Context) -> Self {
        INFLIGHT_REQUESTS.fetch_add(1, Ordering::Relaxed);
        let mut blocked_client = ctx.block_client();
        blocked_client.measure_time_start();
        // SAFETY: `ctx` is the live command context, on the main thread.
        let db = unsafe { raw::RedisModule_GetSelectedDb.unwrap()(ctx.get_raw()) };
        Self {
            thread_ctx: valkey_module::ThreadSafeContext::with_blocked_client(blocked_client),
            db,
        }
    }

    /// Lock the server on the client's db. Shadows `ThreadSafeContext::lock`, whose
    /// guard is a fresh detached context on db 0.
    pub(crate) fn lock(&self) -> valkey_module::ContextGuard {
        let guard = self.thread_ctx.lock();
        // SAFETY: the guard's context is live and holds the server lock. `db` came from
        // GetSelectedDb and the db count is fixed at startup, so it is in range.
        unsafe { raw::RedisModule_SelectDb.unwrap()(guard.get_raw(), self.db) };
        guard
    }
}

impl BlockedRequest {
    /// Run `f` on the main thread, on the client's db, and await its result. The main thread
    /// holds the server lock, so `f` may use any Valkey API. Unlike `lock`, the calling
    /// worker does not block: a busy main thread rarely releases the lock, and a worker
    /// waiting for it can run none of its other tasks.
    pub(crate) async fn on_main_thread<R: Send + 'static>(
        &self,
        f: impl FnOnce(&valkey_module::Context) -> R + Send + 'static,
    ) -> R {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let db = self.db;
        let job: Box<dyn FnOnce() + Send> = Box::new(move || {
            // SAFETY: on the main thread, which holds the server lock. A detached
            // thread-safe context, as `lock` uses, but without taking the lock again.
            unsafe {
                let raw_ctx = raw::RedisModule_GetThreadSafeContext.unwrap()(std::ptr::null_mut());
                raw::RedisModule_SelectDb.unwrap()(raw_ctx, db);
                let result = f(&valkey_module::Context::new(raw_ctx));
                raw::RedisModule_FreeThreadSafeContext.unwrap()(raw_ctx);
                let _ = tx.send(result);
            }
        });
        extern "C" fn run(job: *mut std::os::raw::c_void) {
            // SAFETY: `job` is the Box leaked below, run exactly once.
            unsafe { Box::from_raw(job as *mut Box<dyn FnOnce() + Send>)() };
        }
        let job = Box::into_raw(Box::new(job)) as *mut std::os::raw::c_void;
        // SAFETY: EventLoopAddOneShot may be called from any thread; it runs `run(job)` on
        // the main thread.
        let added = unsafe { raw::RedisModule_EventLoopAddOneShot.unwrap()(Some(run), job) };
        assert_eq!(
            added,
            raw::REDISMODULE_OK as i32,
            "largeobj: EventLoopAddOneShot failed"
        );
        rx.await
            .expect("largeobj: a main-thread job was dropped without running")
    }
}

impl std::ops::Deref for BlockedRequest {
    type Target = valkey_module::ThreadSafeContext<valkey_module::BlockedClient>;

    fn deref(&self) -> &Self::Target {
        &self.thread_ctx
    }
}

impl Drop for BlockedRequest {
    fn drop(&mut self) {
        INFLIGHT_REQUESTS.fetch_sub(1, Ordering::Relaxed);
    }
}

// ─── Helpers ─────────────────────────────────────────────────────────────────

/// Increment a metric counter and reply with an error.
/// Consolidates the most common error-reply pattern in the engine.
pub(crate) fn reply_err(
    thread_ctx: &valkey_module::ThreadSafeContext<valkey_module::BlockedClient>,
    metric: &std::sync::atomic::AtomicU64,
    err: ValkeyError,
) {
    metric.fetch_add(1, Ordering::Relaxed);
    thread_ctx.reply(Err(err));
}

/// Test hook: pause between NVMe write completion and the commit (`commit_lo_value`) to allow
/// integration tests to inject a DEL and deterministically exercise the
/// delete-during-SET race. Controlled by `test-pause-before-finalize-set-ms`
/// config. 0 = disabled (production default).
async fn test_pause_before_finalize() {
    let pause_ms = crate::test_pause_before_finalize_set_ms();
    if pause_ms > 0 {
        tokio::task::spawn_blocking(move || {
            std::thread::sleep(std::time::Duration::from_millis(pause_ms));
        })
        .await
        .ok();
    }
}

/// Test hook: pause the promotion leader after the Filling ObjectContext is in
/// the map but before NVMe reads start. Widens the window so concurrent GETs
/// deterministically register as coalesced waiters. Controlled by
/// `test-pause-during-promotion-ms` config. 0 = disabled (production default).
/// Callers gate on `test_pause_during_promotion_ms() > 0` to avoid constructing
/// the future in production.
async fn test_pause_during_promotion(pause_ms: u64) {
    tokio::task::spawn_blocking(move || {
        std::thread::sleep(std::time::Duration::from_millis(pause_ms));
    })
    .await
    .ok();
}

/// Collect all DRAMPool buffers into a contiguous Vec for TCP reply.
fn collect_dram_bytes(
    dram_pool: &storage::DRAMPool,
    obj_ctx: &ObjectContext,
    obj_len: u64,
    chunk_iter: &mut ChunkIterator,
) -> Vec<u8> {
    chunk_iter.reset_cursor();
    let mut data = Vec::with_capacity(obj_len as usize);
    while let Some(chunk) = chunk_iter.next_chunk() {
        let buf = &obj_ctx.buffers[chunk.buffer_idx];
        let ptr = dram_pool.buffer_ptr(buf);
        let slice = unsafe { std::slice::from_raw_parts(ptr, chunk.user_data_len) };
        data.extend_from_slice(slice);
    }
    data
}

/// The EFA GET success reply: a two-element array `[obj_len, crc32c]`. The regions may
/// cover more than the object, so `obj_len` is how the client bounds the valid bytes.
fn efa_get_reply(obj_len: u64, crc32c: Crc) -> ValkeyValue {
    ValkeyValue::Array(vec![
        ValkeyValue::Integer(obj_len as i64),
        ValkeyValue::Integer(crc32c as i64),
    ])
}

/// Outcome of `commit_lo_value` — distinguishes a successful write from a stale discard.
enum CommitOutcome {
    /// Value was written and attached to the key.
    ValueSet,
    /// A newer version already existed; this write was silently discarded.
    StaleDiscarded,
}

/// The one shared SET commit: version-guarded `set_value`. Knows nothing about
/// files, DRAM, accounting, metrics or replies — the caller builds the `LoValue`
/// (with `file: Some`/`None`), does any accounting BEFORE calling, and handles its
/// own cleanup/metric/reply on each outcome. On `StaleDiscarded`/`Err` the moved-in
/// `LoValue` drops here; for NVMe that drops its `ObjectFile` → unlink + budget release.
fn commit_lo_value(
    ctx: &valkey_module::Context,
    key_name: &[u8],
    object_id: ObjectId,
    lo_value: LoValue,
) -> Result<CommitOutcome, ValkeyError> {
    let key_str = valkey_module::ValkeyString::create_from_slice(ctx.get_raw(), key_name);
    let key = ctx.open_key_writable(&key_str);
    // One lookup drives both the version guard and the create/update event.
    let event = match key.get_value::<LoValue>(&LO_TYPE) {
        Ok(Some(existing)) if existing.object_id > object_id => {
            return Ok(CommitOutcome::StaleDiscarded);
        }
        Ok(Some(_)) => EVENT_UPDATE,
        Ok(None) => EVENT_CREATE,
        Err(_) => return Err(ValkeyError::WrongType),
    };
    if key.set_value(&LO_TYPE, lo_value).is_err() {
        return Err(ValkeyError::Str(errors::ERR_SET_VALUE));
    }
    ctx.notify_keyspace_event(NotifyEvent::MODULE, event, &key_str);
    Ok(CommitOutcome::ValueSet)
}

/// Keyspace event names published after a successful BLOB.TCP_SET / BLOB.RDMA_SET.
pub(crate) const EVENT_CREATE: &str = "largeobj.create";
pub(crate) const EVENT_UPDATE: &str = "largeobj.update";

// ═══════════════════════════════════════════════════════════════════════════════
// GET Engine
// ═══════════════════════════════════════════════════════════════════════════════

/// Execute BLOB.TCP_GET / BLOB.RDMA_GET with mode + transport routing. Always async:
/// blocks the client and dispatches to tokio; the reply comes from the task.
pub fn execute_get(
    ctx: &valkey_module::Context,
    object_id: ObjectId,
    obj_len: u64,
    crc32c: Crc,
    file: Option<Arc<ObjectFile>>,
    transport: Transport,
) {
    let thread_ctx = BlockedRequest::new(ctx);
    match crate::operating_mode() {
        OperatingMode::Dram => {
            cmd_get_dram(object_id, obj_len, crc32c, transport, thread_ctx);
        }
        OperatingMode::Tiered => {
            let file = file.expect("Tiered GET: LoValue.file must be Some (created at commit)");
            cmd_get_tiered(object_id, obj_len, crc32c, file, transport, thread_ctx);
        }
    }
}

// ─── DRAM-only GET ────────────────────────────────────────────────

/// DRAM-only GET (TCP or EFA): object MUST be in DRAMPool. If not found → key doesn't exist
/// (shouldn't happen — LoValue exists implies ObjectContext exists in DRAM-only mode).
fn cmd_get_dram(
    object_id: ObjectId,
    obj_len: u64,
    crc32c: Crc,
    transport: Transport,
    thread_ctx: BlockedRequest,
) {
    let dram_pool = storage::get_dram_pool();
    match dram_pool.get_object(&object_id) {
        Some(obj_ctx) if obj_ctx.is_ready() => {
            // Eviction ranks by use, as for a Tiered cache hit.
            storage::eviction_candidates::touch(object_id);
            // Serve from DRAMPool.
            cmd_get_from_dram(
                dram_pool, &obj_ctx, obj_len, crc32c, transport, thread_ctx, None,
            );
        }
        Some(_) => {
            panic!("DRAM-only GET: object in Filling state — only Tiered promotion creates Filling objects")
        }
        None => panic!("DRAM-only GET: LoValue exists but ObjectContext missing — logic bug"),
    }
}

// ─── Tiered GET ──────────────────────────────────────────────

/// Tiered GET: check DRAMPool → try promote → fall back to NVMe.
/// `file` pins the object's `ObjectFile` (existence) for the whole GET operation; the
/// open fd is a separate `Arc<ObjectFd>` obtained via `ensure_open`.
fn cmd_get_tiered(
    object_id: ObjectId,
    obj_len: u64,
    crc32c: Crc,
    file: Arc<ObjectFile>,
    transport: Transport,
    thread_ctx: BlockedRequest,
) {
    // We do not allow the eviction of files that are inflight.
    let unevictable = storage::UnevictableOID::new(object_id);
    storage::eviction_candidates::touch(object_id);
    let dram_pool = storage::get_dram_pool();
    let cache = dram_pool.tiered_cache();
    // ─── DRAMPool hit ────────────────────────────────────────────────────
    let (transport, thread_ctx) = match try_serve_dram_hit(
        dram_pool,
        &object_id,
        obj_len,
        crc32c,
        transport,
        thread_ctx,
        &file,
        &unevictable,
    ) {
        None => return,     // served (Ready or coalesced waiter)
        Some(args) => args, // not in DRAMPool — continue to promotion / fallback
    };
    // Everything below reads from NVMe, whether or not it also promotes.
    cache.stats.record_miss();
    // ─── Try DRAMPool promotion ──────────────────────────────────────────
    // Admit via the admission filter, then allocate (reclaiming cold copies if full).
    // Skip both while a rebuild of the DRAM ring's iovec table is pending: the rebuild
    // blocks that ring, so promotion reads would queue behind it. Fall back to the
    // NVMe streaming path, whose ring never rebuilds. The guard, held for the
    // whole promotion, makes the rebuild wait for it. None while a rebuild is pending.
    let rebuild_guard = storage::uring::promotion_guard();
    let promoted = if rebuild_guard.is_some() && cache.admission.admit(object_id, obj_len) {
        dram_pool.try_promote_object(object_id, obj_len)
    } else {
        None
    };
    if let Some(obj_ctx) = promoted {
        let fd_pool = storage::get_fd_pool();
        let fd = match file.ensure_open(fd_pool, crate::storage::disk_dir()) {
            Some(fd) => fd,
            None => {
                // remove_object drops the map's Arc; obj_ctx drops at end of scope
                // → ObjectContext::Drop frees the buffer automatically.
                dram_pool.remove_object(&object_id);
                reply_err(
                    &thread_ctx,
                    &info::DISK_READ_ERRORS,
                    ValkeyError::Str(errors::ERR_DISK_READ),
                );
                return;
            }
        };
        let raw_fd = fd.as_raw_fd();
        // All N DRAMPool buffers are allocated upfront by try_promote_object.
        // max_sqes_per_batch throttles how many ReadFixed SQEs we submit per
        // io_uring_submit() call — it does NOT control buffer count.
        let max_sqes_per_batch = crate::max_buffers_per_op();
        let batch_width = obj_ctx.buffers.len();
        let get_info = GetObjectInfo {
            object_id,
            obj_len,
            crc32c,
        };
        let (chunk_iter, target) = cmd_get_transport_parts(transport, obj_len, batch_width);
        crate::runtime_handle().spawn(async move {
            // Drops before the captured thread_ctx: the fd clone is gone before
            // the client unblocks, so its next GET sees the fd unpinned.
            let _keep_alive = (file, fd, unevictable, rebuild_guard);
            // Test hook: pause before NVMe reads so concurrent GETs can subscribe.
            let pause_ms = crate::test_pause_during_promotion_ms();
            if pause_ms > 0 {
                test_pause_during_promotion(pause_ms).await;
            }
            // Promotion: read the NVMe file INTO the DRAM buffers (pool=Dram), and the
            // progress hook marks the cached entry Ready.
            let progress = crate::stream::PromotionProgress {
                obj_ctx: &obj_ctx,
                dram_pool,
                object_id,
            };
            cmd_get_tiered_run(
                get_info,
                &obj_ctx.buffers,
                crate::stream::Pool::Dram(dram_pool),
                Some(&progress),
                raw_fd,
                max_sqes_per_batch,
                chunk_iter,
                &thread_ctx,
                target,
            )
            .await;
        });
        return;
    }
    // ─── NVMePool fallback (promotion skipped) ───────────────────────────
    // Reaches here when admission is rejected or try_promote_object returns
    // None (pool full or object exceeds segment capacity after reclaim).
    // We are still on the main thread so no other GET can have modified the
    // DRAMPool map since our first check.
    let nvme_pool = storage::get_nvme_pool();
    let max_buffers = crate::max_buffers_per_op();
    let min_buffers = crate::min_buffers_per_op();
    let buffers = match nvme_pool.alloc_window(obj_len as usize, max_buffers, min_buffers) {
        Some(bufs) => bufs,
        None => {
            reply_err(
                &thread_ctx,
                &info::DISK_STAGING_BUFFER_EXHAUSTED,
                ValkeyError::Str(errors::ERR_DISK_STAGING_EXHAUSTED),
            );
            return;
        }
    };
    let stream_ctx = storage::StreamingContext::new(buffers);
    let fd_pool = storage::get_fd_pool();
    let fd = match file.ensure_open(fd_pool, crate::storage::disk_dir()) {
        Some(fd) => fd,
        None => {
            reply_err(
                &thread_ctx,
                &info::DISK_READ_ERRORS,
                ValkeyError::Str(errors::ERR_DISK_READ),
            );
            return;
        }
    };
    let raw_fd = fd.as_raw_fd();
    let batch_width = stream_ctx.buffers.len();
    let get_info = GetObjectInfo {
        object_id,
        obj_len,
        crc32c,
    };
    let nvme_pool = storage::get_nvme_pool();
    let (chunk_iter, target) = cmd_get_transport_parts(transport, obj_len, batch_width);
    crate::runtime_handle().spawn(async move {
        // StreamingContext owns the NVMe buffers (freed on drop). ObjectFile pin and
        // open fd are held alive for the read's duration. No promotion → no cache,
        // source reads straight from the NVMe pool window.
        // Drops before the captured thread_ctx (see the promotion path).
        let _keep_alive = (file, fd, unevictable);
        cmd_get_tiered_run(
            get_info,
            &stream_ctx.buffers,
            crate::stream::Pool::Nvme(nvme_pool),
            None,
            raw_fd,
            batch_width,
            chunk_iter,
            &thread_ctx,
            target,
        )
        .await;
    });
}

/// The per-transport variant of a GET's target — the ONLY thing that differs
/// between the TCP and EFA read paths. Matched once inside the GET envelopes to
/// build the target and produce the success reply.
enum GetTarget {
    /// TCP: accumulate chunks into a reply buffer; reply the collected bytes.
    Tcp,
    /// EFA: fi_write each chunk to the client; reply [obj_len, crc32c].
    Efa(Arc<Session>),
}

/// Build the per-transport GET pieces once: the chunk iterator (EFA carries the
/// client addresses, TCP does not) and the matching `GetTarget`. Used by both the
/// promotion and the streaming Tiered GET paths so the transport branch lives once.
fn cmd_get_transport_parts(
    transport: Transport,
    obj_len: u64,
    batch_width: usize,
) -> (ChunkIterator, GetTarget) {
    let chunk_size = crate::chunk_size();
    match transport {
        Transport::Tcp => (
            ChunkIterator::new(obj_len, chunk_size, batch_width, None),
            GetTarget::Tcp,
        ),
        Transport::Efa { session, addrs } => (
            ChunkIterator::new(obj_len, chunk_size, batch_width, Some(addrs)),
            GetTarget::Efa(session),
        ),
    }
}

/// The ONE Tiered GET body, for both promotion (read NVMe → DRAM cache, `progress`
/// set) and serve-and-discard streaming (`progress` None). `source_pool` is the
/// pool backing the buffers the NvmeSource reads into (DRAM for promotion, NVMe for
/// streaming). Builds the job + source, runs the driver, and replies: TCP the
/// collected bytes, EFA [obj_len, crc32c]. A latched target error (promotion
/// continue-filling) or a run error maps through `reply_stream_err`.
#[allow(clippy::too_many_arguments)]
async fn cmd_get_tiered_run(
    get_info: GetObjectInfo,
    buffers: &[storage::SegmentBuffer],
    source_pool: crate::stream::Pool,
    progress: Option<&crate::stream::PromotionProgress<'_>>,
    fd: RawFd,
    batch_width: usize,
    chunk_iter: ChunkIterator,
    thread_ctx: &valkey_module::ThreadSafeContext<valkey_module::BlockedClient>,
    target: GetTarget,
) {
    let GetObjectInfo {
        object_id,
        obj_len,
        crc32c: crc32c_expected,
    } = get_info;
    let job = crate::stream::StreamJob::for_nvme(
        fd,
        obj_len,
        crate::chunk_size(),
        object_id,
        crc32c_expected,
        batch_width,
    );
    let source = crate::stream::Source::NvmeRead {
        buffers,
        pool: source_pool,
    };
    // Build the target, run the driver, reply — TCP: collected bytes; EFA: [obj_len, crc32c].
    let outcome = match &target {
        GetTarget::Tcp => {
            let tgt = crate::stream::Target::tcp_reply(obj_len, crate::bench_mode());
            crate::stream::run_get(&job, chunk_iter, &source, &tgt, progress)
                .await
                .map(|target_err| (target_err, tgt.into_reply(obj_len)))
        }
        GetTarget::Efa(session) => {
            let tgt = crate::stream::Target::EfaWrite {
                session: session.clone(),
            };
            crate::stream::run_get(&job, chunk_iter, &source, &tgt, progress)
                .await
                .map(|target_err| (target_err, efa_get_reply(obj_len, crc32c_expected)))
        }
    };
    match outcome {
        Ok((Some(e), _)) => crate::stream::reply_stream_err(thread_ctx, e), // promotion continue-filling
        Ok((None, reply)) => {
            thread_ctx.reply(Ok(reply));
        }
        Err(e) => crate::stream::reply_stream_err(thread_ctx, e),
    }
}

// ═══════════════════════════════════════════════════════════════════════════════
// SET Engine
// ═══════════════════════════════════════════════════════════════════════════════

/// BLOB.TCP_SET routing. Always async, like every SET: the bytes move to a tokio worker,
/// which cannot borrow the arg, so it owns a copy.
pub fn execute_set_tcp(
    ctx: &valkey_module::Context,
    key_name: &valkey_module::ValkeyString,
    obj_len: u64,
    data: &[u8],
    old_oid: Option<ObjectId>,
) {
    execute_set(
        ctx,
        key_name,
        obj_len,
        DataSource::Tcp(data.to_vec()),
        old_oid,
    )
}

/// Execute BLOB.TCP_SET / BLOB.RDMA_SET with mode routing. Always async: the transfer
/// happens on a tokio worker.
pub fn execute_set(
    ctx: &valkey_module::Context,
    key_name: &valkey_module::ValkeyString,
    obj_len: u64,
    data_source: DataSource,
    old_oid: Option<ObjectId>,
) {
    let mode = crate::operating_mode();
    // Assign object_id at command dispatch time (main thread) — establishes
    // ordering by arrival, not completion. Used for version checks on async paths.
    let object_id = ObjectId::next();
    // Async — block client, dispatch to tokio.
    let thread_ctx = BlockedRequest::new(ctx);
    let key_name_bytes = key_name.as_slice().to_vec();
    match mode {
        OperatingMode::Dram => {
            cmd_set_dram(key_name_bytes, obj_len, data_source, thread_ctx, object_id);
        }
        OperatingMode::Tiered => {
            cmd_set_tiered(
                key_name_bytes,
                obj_len,
                data_source,
                thread_ctx,
                object_id,
                old_oid,
            );
        }
    }
}

pub enum DataSource {
    /// TCP: data is inline bytes from the RESP command args.
    Tcp(Vec<u8>),
    /// EFA: data pulled from client GPU via session.read.
    Efa {
        session: Arc<Session>,
        /// The client's memory regions, in the order it listed them.
        addrs: Vec<storage::ClientEFAAddress>,
        /// Optional client-supplied CRC32C for end-to-end verification.
        client_crc: Option<u32>,
    },
}

// ─── DRAM-only SET ───────────────────────────────────────────────────────────

/// DRAM-only SET (TCP or EFA): chunked alloc in DRAMPool, move the bytes in through the
/// streaming driver, create LoValue.
fn cmd_set_dram(
    key_name: Vec<u8>,
    obj_len: u64,
    data_source: DataSource,
    thread_ctx: BlockedRequest,
    object_id: ObjectId,
) {
    let dram_pool = storage::get_dram_pool();
    // Overwriting a key is safe: the winning commit's set_value fires lo_free on the
    // replaced LoValue, dropping its Arc<ObjectContext> (the DRAMPool entry). Dram mode
    // has no file, so there is no fd or .dat to tear down here.
    // `None`: the pool is full. The task below waits for a grow, or evicts if the pool cannot grow.
    let buffers = dram_pool.alloc_exact(obj_len);
    crate::runtime_handle().spawn(async move {
        let dram_pool = storage::get_dram_pool();
        let buffers = match buffers {
            Some(bufs) => bufs,
            None => {
                // Pool full. Wait for a grow; if the pool cannot grow, evict (under the server lock).
                let got = match dram_pool.alloc_exact_await_expand(obj_len).await {
                    Some(bufs) => Some(bufs),
                    None => dram_pool.alloc_exact_evict(&thread_ctx.lock(), obj_len),
                };
                let Some(bufs) = got else {
                    reply_err(
                        &thread_ctx,
                        &info::DRAM_POOL_EXHAUSTED,
                        ValkeyError::Str(errors::ERR_OOM),
                    );
                    return;
                };
                bufs
            }
        };
        let (crc, client_crc) = match stream_set_into_dram(&buffers, obj_len, data_source).await {
            Ok(done) => done,
            Err(e) => {
                crate::stream::reply_stream_err(&thread_ctx, e);
                dram_pool.free_n(&buffers);
                return;
            }
        };
        // Optional end-to-end CRC verification: reject before commit
        // so no corrupted data is persisted.
        if let Some(expected) = client_crc {
            if crc != expected {
                reply_err(
                    &thread_ctx,
                    &info::CRC_MISMATCH,
                    ValkeyError::Str(errors::ERR_CRC_MISMATCH),
                );
                dram_pool.free_n(&buffers);
                return;
            }
        }
        let lo_value = LoValue::new(object_id, obj_len, crc, None);
        // Insert and commit on the main thread, so no shrink lands between.
        let outcome = thread_ctx
            .on_main_thread(move |ctx| {
                if dram_pool.is_segment_draining(buffers[0].segment_idx) {
                    // A shrink took the segment during the transfer.
                    dram_pool.free_n(&buffers);
                    Err(ValkeyError::Str(errors::ERR_SET_VALUE))
                } else {
                    let obj_ctx = Arc::new(ObjectContext::new_ready(buffers));
                    dram_pool.insert_object(object_id, obj_ctx);
                    commit_lo_value(ctx, &key_name, object_id, lo_value)
                }
            })
            .await;
        match outcome {
            Ok(CommitOutcome::ValueSet) => {
                thread_ctx.reply(VALKEY_OK);
            }
            Ok(CommitOutcome::StaleDiscarded) => {
                // Stale write — a newer SET already completed.
                info::SET_FINALIZE_STALE.fetch_add(1, Ordering::Relaxed);
                dram_pool.remove_object(&object_id);
                thread_ctx.reply(VALKEY_OK);
            }
            Err(e) => {
                dram_pool.remove_object(&object_id);
                reply_err(&thread_ctx, &info::SET_VALUE_FAILURES, e);
            }
        }
    });
}

/// Move a SET's bytes into the DRAM `buffers` through the ONE streaming driver
/// (source = TCP payload or EFA client, target = DRAM resident). Returns the object CRC,
/// and the client's CRC if it sent one. Window capped like the other streams: a
/// whole-object batch floods the fabric's shared in-flight queue and starves concurrent
/// GET writes.
async fn stream_set_into_dram(
    buffers: &[storage::SegmentBuffer],
    obj_len: u64,
    data_source: DataSource,
) -> Result<(Crc, Option<u32>), crate::stream::StreamError> {
    let dram_pool = storage::get_dram_pool();
    let chunk_size = crate::chunk_size();
    let job = crate::stream::StreamJob::for_dram(
        obj_len,
        chunk_size,
        0,
        buffers.len().min(crate::max_buffers_per_op()),
    );
    let target = crate::stream::Target::DramResident;
    // The one per-transport branch: build the source + choose the object-CRC rule.
    match data_source {
        DataSource::Tcp(data) => {
            let chunk_iter = ChunkIterator::new(obj_len, chunk_size, buffers.len(), None);
            let source = crate::stream::Source::TcpInline {
                data: &data,
                buffers,
                pool: crate::stream::Pool::Dram(dram_pool),
            };
            let crc = crate::stream::run_set(&job, chunk_iter, &source, &target, |_| {
                crc_fast::checksum(crc_fast::CrcAlgorithm::Crc32Iscsi, &data) as u32
            })
            .await?;
            Ok((crc, None))
        }
        DataSource::Efa {
            session,
            addrs,
            client_crc,
        } => {
            let chunk_iter = ChunkIterator::new(obj_len, chunk_size, buffers.len(), Some(addrs));
            let source = crate::stream::Source::EfaRead {
                session,
                buffers,
                pool: crate::stream::Pool::Dram(dram_pool),
            };
            let crc = crate::stream::run_set(&job, chunk_iter, &source, &target, |ci| {
                ci.combine_checksums()
            })
            .await?;
            Ok((crc, client_crc))
        }
    }
}

// ─── Tiered SET ──────────────────────────────────────────────────────────────

/// Tiered SET: streaming batch write to NVMe via NVMePool buffer window.
fn cmd_set_tiered(
    key_name: Vec<u8>,
    obj_len: u64,
    data_source: DataSource,
    thread_ctx: BlockedRequest,
    object_id: ObjectId,
    old_oid: Option<ObjectId>,
) {
    // Write-back: ack from the DRAM cache and write the file in the background. A SET that
    // does not fit, or finds the DRAM pool full, growing, or mid-rebuild, takes the
    // staging path below like any other.
    //
    // A SET that finds the backlog full, after the backlog has stayed over half the cap for
    // `write-back-pause-after-ms`, means SETs arrive faster than the disk writes them.
    // Write-back then only queues SETs behind the backlog, so it turns off for
    // `write-back-pause-ms` and every SET takes the staging path; it turns back on after that
    // and trips again if the disk is still behind. A shorter spell over half is a dip in disk
    // throughput (gp3 drops about 20% for a few seconds), which the backlog absorbs.
    let now = monotonic_ms();
    if !crate::durable_sets()
        && obj_len <= crate::max_promote_size()
        && !WRITE_BACK_SWITCH.paused(now)
    {
        if let Some(backlog) = WriteBackBacklog::reserve(obj_len) {
            if let Some(buffers) = storage::get_dram_pool().alloc_without_waiting(obj_len) {
                cmd_set_write_back(
                    key_name,
                    obj_len,
                    data_source,
                    thread_ctx,
                    object_id,
                    old_oid,
                    buffers,
                    backlog,
                );
                return;
            }
        } else if obj_len <= crate::write_back_backlog_size()
            && WRITE_BACK_SWITCH.trip(
                now,
                crate::write_back_pause_ms(),
                crate::write_back_pause_after_ms(),
            )
        {
            // An object bigger than the whole cap never fits; that says nothing about the
            // disk, so only one that would fit an empty backlog trips the switch.
            info::WRITE_BACK_PAUSES.fetch_add(1, Ordering::Relaxed);
        }
    }
    let max_buffers = crate::max_buffers_per_op();
    let min_buffers = crate::min_buffers_per_op();
    let nvme_pool = storage::get_nvme_pool();
    let buffers = match nvme_pool.alloc_window(obj_len as usize, max_buffers, min_buffers) {
        Some(bufs) => bufs,
        None => {
            reply_err(
                &thread_ctx,
                &info::DISK_STAGING_BUFFER_EXHAUSTED,
                ValkeyError::Str(errors::ERR_DISK_STAGING_EXHAUSTED),
            );
            return;
        }
    };
    let stream_ctx = storage::StreamingContext::new(buffers);
    let chunk_size = crate::chunk_size();
    let batch_width = stream_ctx.buffers.len();
    // We do not allow the eviction of the new file until it is committed, nor of
    // the one it replaces.
    let unevictable = (
        storage::UnevictableOID::new(object_id),
        old_oid.map(storage::UnevictableOID::new),
    );
    match data_source {
        DataSource::Tcp(data) => {
            let chunk_iter = ChunkIterator::new(obj_len, chunk_size, batch_width, None);
            crate::runtime_handle().spawn(async move {
                let _unevictable = unevictable;
                let set_info = SetObjectInfo {
                    object_id,
                    obj_len,
                    key_name,
                    client_crc: None,
                };
                cmd_set_tiered_run(
                    set_info,
                    stream_ctx,
                    chunk_iter,
                    thread_ctx,
                    SetSource::Tcp(data),
                )
                .await;
            });
        }
        DataSource::Efa {
            session,
            addrs,
            client_crc,
        } => {
            let chunk_iter = ChunkIterator::new(obj_len, chunk_size, batch_width, Some(addrs));
            crate::runtime_handle().spawn(async move {
                let _unevictable = unevictable;
                let set_info = SetObjectInfo {
                    object_id,
                    obj_len,
                    key_name,
                    client_crc,
                };
                cmd_set_tiered_run(
                    set_info,
                    stream_ctx,
                    chunk_iter,
                    thread_ctx,
                    SetSource::Efa(session),
                )
                .await;
            });
        }
    }
}

/// Tiered SET acked from the DRAM cache (`durable-sets no`). The bytes land in DRAM
/// buffers, the disk is charged and the file opened (so ENOSPC and open errors still
/// fail the SET before the ack), the key commits, the client is acked, and only then the
/// file is written from the DRAM buffers. Its bytes count in the write-back backlog until
/// then. Once written, its DRAM copy is dropped unless a GET read it.
///
/// Until the write lands the object is unevictable: the task holds the `ObjectContext`
/// (the DRAM evictor takes only objects the map alone holds) and the file's
/// `UnevictableOID` (the disk evictor skips it). The write takes a `promotion_guard`, but
/// only after the ack: the ack must not depend on it, since a pending rebuild of the DRAM
/// ring waits for every guard holder, and a write queued behind the disk holds its guard
/// for seconds. If the write fails after the ack, the key
/// is abandoned: it reads as missing and the reaper deletes it. A crash before the write
/// lands loses the object the same way, by definition of this mode.
#[allow(clippy::too_many_arguments)]
fn cmd_set_write_back(
    key_name: Vec<u8>,
    obj_len: u64,
    data_source: DataSource,
    thread_ctx: BlockedRequest,
    object_id: ObjectId,
    old_oid: Option<ObjectId>,
    buffers: Vec<storage::SegmentBuffer>,
    backlog: WriteBackBacklog,
) {
    let unevictable = (
        storage::UnevictableOID::new(object_id),
        old_oid.map(storage::UnevictableOID::new),
    );
    // The context owns the buffers from here: every early return frees them by Drop.
    let obj_ctx = Arc::new(ObjectContext::new_ready(buffers));
    crate::runtime_handle().spawn(async move {
        // Both held until the task ends: the flush has landed or failed.
        let _keep = (unevictable, backlog);
        let dram_pool = storage::get_dram_pool();
        let chunk_size = crate::chunk_size();
        let (crc, client_crc) =
            match stream_set_into_dram(&obj_ctx.buffers, obj_len, data_source).await {
                Ok(done) => done,
                Err(e) => {
                    crate::stream::reply_stream_err(&thread_ctx, e);
                    return;
                }
            };
        if client_crc.is_some_and(|expected| crc != expected) {
            reply_err(
                &thread_ctx,
                &info::CRC_MISMATCH,
                ValkeyError::Str(errors::ERR_CRC_MISMATCH),
            );
            return;
        }
        // Charge the disk and open the file before the ack, as the staging path does.
        let mut chunk_iter = ChunkIterator::new(obj_len, chunk_size, obj_ctx.buffers.len(), None);
        let disk_len = storage::object_disk_len(&mut chunk_iter);
        if !nvme::try_reserve_nvme_disk_usage(nvme::allocated_disk_bytes(disk_len)) {
            reply_err(
                &thread_ctx,
                &info::DISK_CAPACITY_EXCEEDED,
                ValkeyError::Str(errors::ERR_OOM_DISK),
            );
            return;
        }
        let file_path = object_id.file_path(crate::storage::disk_dir());
        let fd = match storage::open_nvme_file_for_write(&file_path, disk_len) {
            Ok(fd) => fd,
            Err(_e) => {
                nvme::unlink(object_id);
                nvme::decrease_nvme_disk_usage(nvme::allocated_disk_bytes(disk_len));
                reply_err(
                    &thread_ctx,
                    &info::DISK_WRITE_ERRORS,
                    ValkeyError::Str(errors::ERR_DISK_WRITE),
                );
                return;
            }
        };
        // ObjectFile owns cleanup from here, once the last Arc (ours, the key's) drops.
        let object_file = Arc::new(ObjectFile::new(object_id, disk_len));
        let lo_value = LoValue::new(object_id, obj_len, crc, Some(object_file.clone()));
        // Insert and commit on the main thread, so no shrink lands between.
        let (commit_ctx, commit_key) = (obj_ctx.clone(), key_name.clone());
        let outcome = thread_ctx
            .on_main_thread(move |ctx| {
                if dram_pool.is_segment_draining(commit_ctx.buffers[0].segment_idx) {
                    // A shrink took the segment during the transfer.
                    Err(ValkeyError::Str(errors::ERR_SET_VALUE))
                } else {
                    dram_pool.insert_object(object_id, commit_ctx);
                    let outcome = commit_lo_value(ctx, &commit_key, object_id, lo_value);
                    if !matches!(outcome, Ok(CommitOutcome::ValueSet)) {
                        dram_pool.remove_object(&object_id);
                    }
                    outcome
                }
            })
            .await;
        match outcome {
            Ok(CommitOutcome::ValueSet) => {}
            Ok(CommitOutcome::StaleDiscarded) => {
                // A newer SET already completed. Our file goes with `object_file`.
                info::SET_FINALIZE_STALE.fetch_add(1, Ordering::Relaxed);
                thread_ctx.reply(VALKEY_OK);
                return;
            }
            Err(e) => {
                reply_err(&thread_ctx, &info::SET_VALUE_FAILURES, e);
                return;
            }
        }
        info::WRITE_BACK_SETS.fetch_add(1, Ordering::Relaxed);
        thread_ctx.reply(VALKEY_OK);
        let db = thread_ctx.db as u32;
        // Unblock the client now: the write below is off its latency.
        drop(thread_ctx);

        // The ack never waited on the DRAM ring, so a pending iovec-table rebuild must
        // not turn this SET away. Only the file write needs the ring: wait out the rebuild.
        let _rebuild_guard = loop {
            if let Some(guard) = storage::uring::promotion_guard() {
                break guard;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        };
        let buffers = &obj_ctx.buffers;
        let pool = crate::stream::Pool::Dram(dram_pool);
        let job = crate::stream::StreamJob::for_nvme(
            fd.as_raw_fd(),
            obj_len,
            chunk_size,
            object_id,
            0,
            buffers.len().min(crate::max_buffers_per_op()),
        );
        let source = crate::stream::Source::DramResident { buffers, pool };
        let target = crate::stream::Target::NvmeWrite { buffers, pool };
        let chunk_iter = ChunkIterator::new(obj_len, chunk_size, buffers.len(), None);
        let hint = storage::KeyHint::new(db, &key_name);
        let written = crate::stream::run_set(&job, chunk_iter, &source, &target, |_| crc)
            .await
            .is_ok()
            && object_file
                .write_header(fd.as_raw_fd(), disk_len, obj_len, crc, &hint)
                .is_ok();
        if !written {
            info::DISK_WRITE_ERRORS.fetch_add(1, Ordering::Relaxed);
            // Only we hold the file if the key is already gone: the drop unlinks it.
            if Arc::strong_count(&object_file) > 1 {
                nvme::abandon_unwritten(object_id, hint);
            }
        } else if !obj_ctx.read.load(Ordering::Relaxed) {
            // On disk now. Unless a GET read it meanwhile, drop the DRAM copy: SETs would
            // otherwise fill the cache with objects nobody read and push out the ones GETs
            // read. A later GET promotes it like any other object.
            dram_pool.remove_object(&object_id);
        }
    });
}

/// Bytes of write-back SETs whose file is not written yet. INFO `write_back_backlog_bytes`.
static WRITE_BACK_BACKLOG: AtomicU64 = AtomicU64::new(0);

pub fn write_back_backlog_bytes() -> u64 {
    WRITE_BACK_BACKLOG.load(Ordering::Relaxed)
}

/// One write-back SET's share of the backlog, released when its flush ends. The backlog is
/// capped at `write-back-backlog-size`: past it a SET takes the staging path.
struct WriteBackBacklog(u64);

impl WriteBackBacklog {
    fn reserve(bytes: u64) -> Option<Self> {
        let cap = crate::write_back_backlog_size();
        WRITE_BACK_BACKLOG
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |cur| {
                (cur + bytes <= cap).then_some(cur + bytes)
            })
            .ok()
            .map(|prev| {
                WRITE_BACK_SWITCH.note_backlog(monotonic_ms(), prev + bytes, cap);
                Self(bytes)
            })
    }
}

impl Drop for WriteBackBacklog {
    fn drop(&mut self) {
        let prev = WRITE_BACK_BACKLOG.fetch_sub(self.0, Ordering::Relaxed);
        WRITE_BACK_SWITCH.note_backlog(
            monotonic_ms(),
            prev - self.0,
            crate::write_back_backlog_size(),
        );
    }
}

static WRITE_BACK_SWITCH: WriteBackSwitch = WriteBackSwitch::new();

/// Whether write-back is paused. INFO `write_back_paused`.
pub fn write_back_paused() -> bool {
    WRITE_BACK_SWITCH.paused(monotonic_ms())
}

/// Milliseconds since the first call, from a monotonic clock.
fn monotonic_ms() -> u64 {
    static START: std::sync::LazyLock<std::time::Instant> =
        std::sync::LazyLock::new(std::time::Instant::now);
    START.elapsed().as_millis() as u64
}

/// Turns write-back off until a deadline. Times are `monotonic_ms` values.
struct WriteBackSwitch {
    paused_until: AtomicU64,
    /// Last time the backlog was at or under half the cap.
    under_half_at: AtomicU64,
}

impl WriteBackSwitch {
    const fn new() -> Self {
        Self {
            paused_until: AtomicU64::new(0),
            under_half_at: AtomicU64::new(0),
        }
    }

    fn note_backlog(&self, now: u64, backlog: u64, cap: u64) {
        if backlog <= cap / 2 {
            self.under_half_at.store(now, Ordering::Relaxed);
        }
    }

    fn paused(&self, now: u64) -> bool {
        now < self.paused_until.load(Ordering::Relaxed)
    }

    /// Pauses write-back for `pause_ms` from `now` if the backlog has been over half the cap
    /// for `after_ms`. True if it was on, so racing workers that hit the full backlog together
    /// count one pause; a `pause_ms` of 0 never pauses.
    fn trip(&self, now: u64, pause_ms: u64, after_ms: u64) -> bool {
        let under_half_at = self.under_half_at.load(Ordering::Relaxed);
        if pause_ms == 0 || now.saturating_sub(under_half_at) < after_ms {
            return false;
        }
        let prev = self
            .paused_until
            .fetch_max(now + pause_ms, Ordering::Relaxed);
        prev <= now
    }
}

/// The per-transport variant of a Tiered NVMe SET — the ONLY thing that differs
/// between the TCP and EFA write paths. `cmd_set_tiered_run` matches this once to build the
/// right source + object-CRC rule; everything else in the envelope is shared.
enum SetSource {
    /// TCP: inline payload memcpy'd into the buffers; CRC is over the whole payload.
    Tcp(Vec<u8>),
    /// EFA: each chunk fi_read from the client; CRC combines per-chunk transport CRCs.
    Efa(Arc<Session>),
}

/// Envelope shared by both Tiered NVMe-write SET paths (TCP + EFA). Reserve disk →
/// open write fd → ObjectFile (owns cleanup) → run(source → NvmeTarget) → finalize.
/// `variant` is the ONLY per-transport difference (source construction + CRC rule);
/// it is matched once here. On any error the fd + ObjectFile drop on return,
/// unlinking the file and releasing the disk budget.
async fn cmd_set_tiered_run(
    set_info: SetObjectInfo,
    stream_ctx: storage::StreamingContext,
    chunk_iter: ChunkIterator,
    thread_ctx: BlockedRequest,
    variant: SetSource,
) {
    let SetObjectInfo {
        object_id,
        obj_len,
        key_name,
        client_crc,
    } = set_info;
    let chunk_size = crate::chunk_size();
    let batch_width = stream_ctx.buffers.len();
    let nvme_pool = storage::get_nvme_pool();
    let mut chunk_iter = chunk_iter;
    let disk_len = storage::object_disk_len(&mut chunk_iter);
    if !nvme::try_reserve_nvme_disk_usage(nvme::allocated_disk_bytes(disk_len)) {
        reply_err(
            &thread_ctx,
            &info::DISK_CAPACITY_EXCEEDED,
            ValkeyError::Str(errors::ERR_OOM_DISK),
        );
        return;
    }
    // FdPool not used on SET: this write fd is short-lived and never cached.
    // FdPool caches read fds lazily on first GET via ensure_open.
    let file_path = object_id.file_path(crate::storage::disk_dir());
    let fd = match storage::open_nvme_file_for_write(&file_path, disk_len) {
        Ok(fd) => fd,
        Err(_e) => {
            // The open may have created the file before failing (fd placement, fallocate).
            // ENOENT is fine; like COPY's cleanup, any other unlink error aborts the node.
            nvme::unlink(object_id);
            nvme::decrease_nvme_disk_usage(nvme::allocated_disk_bytes(disk_len));
            reply_err(
                &thread_ctx,
                &info::DISK_WRITE_ERRORS,
                ValkeyError::Str(errors::ERR_DISK_WRITE),
            );
            return;
        }
    };
    // ObjectFile owns cleanup from here: Drop removes the file and releases disk budget.
    let object_file = Arc::new(ObjectFile::new(object_id, disk_len));
    let job = crate::stream::StreamJob::for_nvme(
        fd.as_raw_fd(),
        obj_len,
        chunk_size,
        object_id,
        0,
        batch_width,
    );
    let target = crate::stream::Target::NvmeWrite {
        buffers: &stream_ctx.buffers,
        pool: crate::stream::Pool::Nvme(nvme_pool),
    };
    // The one per-transport branch: build the source + choose the object-CRC rule.
    let result = match &variant {
        SetSource::Tcp(data) => {
            let source = crate::stream::Source::TcpInline {
                data,
                buffers: &stream_ctx.buffers,
                pool: crate::stream::Pool::Nvme(nvme_pool),
            };
            crate::stream::run_set(&job, chunk_iter, &source, &target, |_| {
                crc_fast::checksum(crc_fast::CrcAlgorithm::Crc32Iscsi, data) as u32
            })
            .await
        }
        SetSource::Efa(session) => {
            let source = crate::stream::Source::EfaRead {
                session: session.clone(),
                buffers: &stream_ctx.buffers,
                pool: crate::stream::Pool::Nvme(nvme_pool),
            };
            crate::stream::run_set(&job, chunk_iter, &source, &target, |ci| {
                ci.combine_checksums()
            })
            .await
        }
    };
    let crc = match result {
        Ok(crc) => crc,
        Err(e) => {
            crate::stream::reply_stream_err(&thread_ctx, e);
            return;
        }
    };
    // Optional end-to-end CRC verification: reject before commit
    // so no corrupted data is persisted. ObjectFile Drop handles
    // NVMe file removal and disk budget; StreamingContext Drop
    // returns staging buffers.
    if let Some(expected) = client_crc {
        if crc != expected {
            reply_err(
                &thread_ctx,
                &info::CRC_MISMATCH,
                ValkeyError::Str(errors::ERR_CRC_MISMATCH),
            );
            return;
        }
    }
    // After the CRC check, so a rejected SET skips it. A failure is an NVMe write
    // error; ObjectFile Drop unlinks the file and releases the budget.
    let hint = storage::KeyHint::new(thread_ctx.db as u32, &key_name);
    if object_file
        .write_header(fd.as_raw_fd(), disk_len, obj_len, crc, &hint)
        .is_err()
    {
        crate::stream::reply_stream_err(&thread_ctx, crate::stream::StreamError::NvmeWrite);
        return;
    }
    test_pause_before_finalize().await;
    let lo_value = LoValue::new(object_id, obj_len, crc, Some(object_file));
    let outcome = thread_ctx
        .on_main_thread(move |ctx| commit_lo_value(ctx, &key_name, object_id, lo_value))
        .await;
    match outcome {
        Ok(CommitOutcome::ValueSet) => {
            thread_ctx.reply(VALKEY_OK);
        }
        Ok(CommitOutcome::StaleDiscarded) => {
            // lo_value dropped in commit_lo_value → ObjectFile drop unlinks + frees budget.
            info::SET_FINALIZE_STALE.fetch_add(1, Ordering::Relaxed);
            thread_ctx.reply(VALKEY_OK);
        }
        Err(e) => {
            reply_err(&thread_ctx, &info::SET_VALUE_FAILURES, e);
        }
    }
}

// ─── Serve from DRAMPool ─────────────────────────────────────────────────────

/// Serve a Ready ObjectContext from DRAMPool. TCP copies into a Vec on a worker;
/// EFA writes per-chunk to client GPU (parallelized).
/// On both paths, `obj_ctx` and `file` are pinned for the async transfer's duration.
fn cmd_get_from_dram(
    dram_pool: &storage::DRAMPool,
    obj_ctx: &Arc<ObjectContext>,
    obj_len: u64,
    crc32c: Crc,
    transport: Transport,
    thread_ctx: BlockedRequest,
    file: Option<(Arc<ObjectFile>, Arc<storage::UnevictableOID>)>,
) {
    // Tiered mode: every DRAM serve is a cache hit — record it once here so
    // all paths (already-ready, subscribe-race, coalesced waiter) are covered.
    if let Some(cache) = &dram_pool.cache {
        cache.stats.record_hit(&obj_ctx.stats);
    }
    obj_ctx.read.store(true, Ordering::Relaxed);
    match transport {
        Transport::Tcp => {
            if crate::bench_mode() {
                thread_ctx.reply(Ok(ValkeyValue::Integer(obj_len as i64)));
            } else {
                // Copy and reply on a worker, as the NVMe path does, so a hit does not
                // hold the main thread for the whole value copy.
                let obj_ctx = obj_ctx.clone();
                crate::runtime_handle().spawn(async move {
                    let _keep_alive = (&obj_ctx, file);
                    let mut chunk_iter = ChunkIterator::new(
                        obj_len,
                        crate::chunk_size(),
                        obj_ctx.buffers.len(),
                        None,
                    );
                    let data = collect_dram_bytes(
                        storage::get_dram_pool(),
                        &obj_ctx,
                        obj_len,
                        &mut chunk_iter,
                    );
                    thread_ctx.reply(Ok(ValkeyValue::StringBuffer(data)));
                });
            }
        }
        Transport::Efa { session, addrs } => {
            // EFA: write every DRAM buffer to the client via the ONE streaming
            // driver (source=DRAM resident, target=EFA client).
            let obj_ctx = obj_ctx.clone();
            crate::runtime_handle().spawn(async move {
                let _keep_alive = (&obj_ctx, file);
                let dram_pool = storage::get_dram_pool();
                let chunk_size = crate::chunk_size();
                let chunk_iter =
                    ChunkIterator::new(obj_len, chunk_size, obj_ctx.buffers.len(), Some(addrs));
                // Cap the window like the NVMe GET paths: a whole-object batch floods
                // the fabric's shared in-flight queue and starves concurrent SET reads.
                let job = crate::stream::StreamJob::for_dram(
                    obj_len,
                    chunk_size,
                    crc32c,
                    obj_ctx.buffers.len().min(crate::max_buffers_per_op()),
                );
                let source = crate::stream::Source::DramResident {
                    buffers: &obj_ctx.buffers,
                    pool: crate::stream::Pool::Dram(dram_pool),
                };
                let target = crate::stream::Target::EfaWrite { session };
                match crate::stream::run_get(&job, chunk_iter, &source, &target, None).await {
                    // [obj_len, crc32c] on clean success; a Dram GET has no progress
                    // hook, so a target error already surfaced as Err below.
                    Ok(_) => {
                        thread_ctx.reply(Ok(efa_get_reply(obj_len, crc32c)));
                    }
                    Err(e) => crate::stream::reply_stream_err(&thread_ctx, e),
                }
            });
        }
    }
}

// ─── Coalesced Waiter Registration ───────────────────────────────────────────

/// Check DRAMPool for a cached object and serve it if found. Returns None if
/// the request was served (Ready → DRAM serve, Filling → coalesced waiter).
/// Returns Some((transport, thread_ctx)) if the object is not in the map,
/// giving ownership back to the caller for the next fallback path.
#[allow(clippy::too_many_arguments)]
fn try_serve_dram_hit(
    dram_pool: &'static storage::DRAMPool,
    object_id: &ObjectId,
    obj_len: u64,
    crc32c: Crc,
    transport: Transport,
    thread_ctx: BlockedRequest,
    file: &Arc<ObjectFile>,
    unevictable: &Arc<storage::UnevictableOID>,
) -> Option<(Transport, BlockedRequest)> {
    let obj_ctx = match dram_pool.get_object(object_id) {
        Some(ctx) => ctx,
        None => return Some((transport, thread_ctx)), // cache miss — caller continues
    };
    if obj_ctx.is_ready() {
        cmd_get_from_dram(
            dram_pool,
            &obj_ctx,
            obj_len,
            crc32c,
            transport,
            thread_ctx,
            Some((file.clone(), unevictable.clone())),
        );
        return None;
    }
    serve_filling_or_became_ready(
        dram_pool,
        obj_ctx,
        obj_len,
        crc32c,
        transport,
        thread_ctx,
        Some((file.clone(), unevictable.clone())),
    );
    None
}

/// Handle a Filling ObjectContext: try to subscribe as a coalesced waiter.
/// If subscribe succeeds, spawns a waiter task that waits for Ready then serves
/// via cmd_get_from_dram. If subscribe returns None (transitioned to Ready between
/// checks), serves directly.
fn serve_filling_or_became_ready(
    dram_pool: &'static storage::DRAMPool,
    obj_ctx: Arc<ObjectContext>,
    obj_len: u64,
    crc32c: Crc,
    transport: Transport,
    thread_ctx: BlockedRequest,
    file: Option<(Arc<ObjectFile>, Arc<storage::UnevictableOID>)>,
) {
    if let Some(rx) = obj_ctx.subscribe() {
        info::COALESCED_READS.fetch_add(1, Ordering::Relaxed);
        crate::runtime_handle().spawn(async move {
            serve_coalesced_waiter(obj_ctx, rx, obj_len, crc32c, transport, thread_ctx, file).await;
        });
    } else if obj_ctx.is_ready() {
        // subscribe() returned None → transitioned to Ready between checks.
        cmd_get_from_dram(
            dram_pool, &obj_ctx, obj_len, crc32c, transport, thread_ctx, file,
        );
    } else if obj_ctx.promotion_failure() != storage::PromotionFailureReason::None {
        // subscribe() returned None because the promotion leader failed and
        // dropped the sender (set_promotion_failure) before remove_object ran.
        // The DRAM buffers are half-filled — reply with a disk read error.
        reply_err(
            &thread_ctx,
            &info::DISK_READ_ERRORS,
            ValkeyError::Str(errors::ERR_DISK_READ),
        );
    } else {
        panic!("subscribe() returned None but object is neither Ready nor failed");
    }
}

/// Coalesced waiter: wait for the promotion leader to finish, then serve via the
/// standard DRAM path. Transport-agnostic — cmd_get_from_dram handles both TCP
/// (collect_dram_bytes) and EFA (run_get with Source::DramResident + Target::EfaWrite).
async fn serve_coalesced_waiter(
    obj_ctx: Arc<ObjectContext>,
    rx: tokio::sync::watch::Receiver<bool>,
    obj_len: u64,
    crc32c: Crc,
    transport: Transport,
    thread_ctx: BlockedRequest,
    file: Option<(Arc<ObjectFile>, Arc<storage::UnevictableOID>)>,
) {
    match obj_ctx.await_promotion(rx).await {
        Ok(()) => {
            let dram_pool = storage::get_dram_pool();
            cmd_get_from_dram(
                dram_pool, &obj_ctx, obj_len, crc32c, transport, thread_ctx, file,
            );
        }
        Err(_reason) => {
            // Promotion leader failed — reply error without bumping
            // DISK_READ_ERRORS (the leader already counted the real failure).
            thread_ctx.reply(Err(ValkeyError::Str(errors::ERR_DISK_READ)));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const PAUSE: u64 = 5_000;
    const AFTER: u64 = 2_000;
    const CAP: u64 = 1_000;

    /// A switch whose backlog was last under half the cap at time 0.
    fn switch() -> WriteBackSwitch {
        let switch = WriteBackSwitch::new();
        switch.note_backlog(0, CAP / 2, CAP);
        switch
    }

    #[test]
    fn write_back_switch_pauses_then_resumes() {
        let switch = switch();
        assert!(!switch.paused(AFTER));
        assert!(switch.trip(AFTER, PAUSE, AFTER));
        assert!(switch.paused(AFTER));
        assert!(switch.paused(AFTER + PAUSE - 1));
        assert!(!switch.paused(AFTER + PAUSE));
    }

    #[test]
    fn write_back_switch_counts_one_pause_per_trip() {
        let switch = switch();
        assert!(switch.trip(AFTER, PAUSE, AFTER));
        // A second worker hitting the full backlog while paused does not count again.
        assert!(!switch.trip(AFTER + 1, PAUSE, AFTER));
        assert!(switch.paused(AFTER + 1 + PAUSE - 1));
        // Once the pause ends, the next trip counts.
        assert!(switch.trip(AFTER + 100 + PAUSE, PAUSE, AFTER));
    }

    #[test]
    fn write_back_switch_with_zero_pause_never_pauses() {
        let switch = switch();
        assert!(!switch.trip(AFTER, 0, AFTER));
        assert!(!switch.paused(AFTER));
    }

    #[test]
    fn write_back_switch_ignores_a_short_spell_over_half() {
        let switch = switch();
        // Full backlog, but it was under half the cap less than AFTER ago: a dip, not saturation.
        assert!(!switch.trip(AFTER - 1, PAUSE, AFTER));
        assert!(!switch.paused(AFTER - 1));
        // It drains under half, then fills again: the clock restarts.
        switch.note_backlog(AFTER + 500, CAP / 4, CAP);
        assert!(!switch.trip(2 * AFTER, PAUSE, AFTER));
        assert!(switch.trip(2 * AFTER + 500, PAUSE, AFTER));
    }

    #[test]
    fn write_back_switch_keeps_the_clock_while_over_half() {
        let switch = switch();
        // A backlog over half does not move the clock.
        switch.note_backlog(AFTER / 2, CAP / 2 + 1, CAP);
        assert!(switch.trip(AFTER, PAUSE, AFTER));
    }
}
