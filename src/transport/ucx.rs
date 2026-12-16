//! The `ucx` fabric provider: one UCP worker on a dedicated thread, for InfiniBand and RoCE.
//!
//! It serves the same engine contract as the libfabric services: the server is the RMA initiator,
//! `BLOB.RDMA_SET` pulls with `ucp_get_nbx` and `BLOB.RDMA_GET` pushes with `ucp_put_nbx` followed
//! by an endpoint flush. Two things differ from libfabric and shape the client protocol:
//!
//! - A UCX remote key is an opaque packed buffer, not a `u64`. The client sends it once with
//!   `BLOB.RDMA_REGISTER` and gets back an integer id, which it then uses as the `rkey` of the
//!   `(rkey, addr, len)` triples.
//! - The `addr` of a triple is the client's virtual address.
//!
//! Every UCP call happens on the service thread, so the worker runs single-threaded.

#[cfg(not(feature = "ucx"))]
pub use disabled::Service;
#[cfg(feature = "ucx")]
pub use enabled::Service;

/// Largest worker address or packed rkey a client may send.
pub const MAX_BLOB_LEN: usize = 4096;
/// Most remote keys one client may hold.
pub const MAX_RKEYS_PER_CLIENT: usize = 256;

/// Smallest packed UCP worker address worth handing to UCX: header, worker uuid, one device.
const MIN_WORKER_ADDRESS_LEN: usize = 16;

/// Whether `address` could be a packed UCP worker address: long enough, and its header's low
/// nibble names address format v1 (0) or v2 (1), the only ones UCX unpacks without asserting.
pub fn plausible_worker_address(address: &[u8]) -> bool {
    MIN_WORKER_ADDRESS_LEN <= address.len() && address[0] & 0x0f <= 1
}

#[cfg(not(feature = "ucx"))]
mod disabled {
    use std::future::Future;

    use dma_libfabric::{Outcome, TransferRequest};
    use dma_libfabric_protocol::DmaError;

    use crate::transport::operand::PoolOperand;

    /// Placeholder when the module is built without the `ucx` feature; it can't be constructed.
    pub struct Service(std::convert::Infallible);

    impl Service {
        pub fn start() -> Result<Self, String> {
            Err("this build has no UCX support (build with --features ucx)".to_string())
        }
        pub fn local_address(&self) -> &[u8] {
            match self.0 {}
        }
        pub fn add_peer(&self, _client_id: u64, _address: &[u8]) -> Result<(), String> {
            match self.0 {}
        }
        pub fn remove_peer(&self, _client_id: u64) {
            match self.0 {}
        }
        pub fn register_rkey(&self, _client_id: u64, _packed: &[u8]) -> Result<u64, String> {
            match self.0 {}
        }
        pub fn unregister_rkey(&self, _client_id: u64, _id: u64) -> bool {
            match self.0 {}
        }
        pub fn register_segment(&self, _segment: &'static [u8]) -> Result<(), String> {
            match self.0 {}
        }
        pub fn release_segment(&self, _base: usize) {
            match self.0 {}
        }
        pub fn is_registered(&self, _base: usize) -> bool {
            match self.0 {}
        }
        #[allow(clippy::type_complexity)]
        pub fn transfer(
            &self,
            _request: TransferRequest<PoolOperand>,
        ) -> Result<std::pin::Pin<Box<dyn Future<Output = (Outcome, PoolOperand)> + Send>>, DmaError>
        {
            match self.0 {}
        }
    }
}

#[cfg(feature = "ucx")]
mod enabled {
    use std::cell::RefCell;
    use std::collections::{HashMap, HashSet};
    use std::ffi::{c_int, c_uint, c_void, CStr};
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::Mutex;
    use std::thread::JoinHandle;
    use std::time::Duration;

    use crossbeam_channel::{bounded, unbounded, Receiver, RecvTimeoutError, Sender};
    use dma_libfabric::{Direction, Operands, Outcome, TransferDone, TransferRequest};
    use dma_libfabric_protocol::DmaError;
    use tokio::sync::oneshot;

    use super::{MAX_BLOB_LEN, MAX_RKEYS_PER_CLIENT};
    use crate::transport::operand::PoolOperand;

    #[repr(C)]
    struct RawUcx {
        _private: [u8; 0],
    }
    type DoneCb = extern "C" fn(ctx: *mut c_void, status: c_int);

    extern "C" {
        fn vlo_ucx_strerror(status: c_int) -> *const std::ffi::c_char;
        fn vlo_ucx_start(out: *mut *mut RawUcx) -> c_int;
        fn vlo_ucx_stop(ucx: *mut RawUcx);
        fn vlo_ucx_address(ucx: *mut RawUcx, len: *mut usize) -> *const u8;
        fn vlo_ucx_progress(ucx: *mut RawUcx) -> c_uint;
        fn vlo_ucx_ep_create(ucx: *mut RawUcx, address: *const u8, ep: *mut *mut c_void) -> c_int;
        fn vlo_ucx_ep_close(ep: *mut c_void);
        fn vlo_ucx_rkey_unpack(ep: *mut c_void, packed: *const u8, rkey: *mut *mut c_void)
            -> c_int;
        fn vlo_ucx_rkey_destroy(rkey: *mut c_void);
        fn vlo_ucx_mem_map(
            ucx: *mut RawUcx,
            address: *mut c_void,
            length: usize,
            memh: *mut *mut c_void,
        ) -> c_int;
        fn vlo_ucx_mem_unmap(ucx: *mut RawUcx, memh: *mut c_void);
        fn vlo_ucx_get(
            ep: *mut c_void,
            rkey: *mut c_void,
            local: *mut c_void,
            length: usize,
            remote_address: u64,
            memh: *mut c_void,
            cb: DoneCb,
            ctx: *mut c_void,
        ) -> c_int;
        fn vlo_ucx_put(
            ep: *mut c_void,
            rkey: *mut c_void,
            local: *const c_void,
            length: usize,
            remote_address: u64,
            memh: *mut c_void,
            cb: DoneCb,
            ctx: *mut c_void,
        ) -> c_int;
    }

    fn status_text(status: c_int) -> String {
        // SAFETY: ucs_status_string returns a static NUL-terminated string for any status.
        unsafe { CStr::from_ptr(vlo_ucx_strerror(status)) }
            .to_string_lossy()
            .into_owned()
    }

    type Finished = (Result<usize, String>, PoolOperand);

    enum Command {
        AddPeer {
            client_id: u64,
            address: Vec<u8>,
            reply: Sender<Result<(), String>>,
        },
        RemovePeer {
            client_id: u64,
        },
        RegisterRkey {
            client_id: u64,
            packed: Vec<u8>,
            reply: Sender<Result<u64, String>>,
        },
        UnregisterRkey {
            client_id: u64,
            id: u64,
            reply: Sender<bool>,
        },
        RegisterSegment {
            base: usize,
            length: usize,
            reply: Sender<Result<(), String>>,
        },
        ReleaseSegment {
            base: usize,
            reply: Sender<()>,
        },
        Transfer {
            request: TransferRequest<PoolOperand>,
            done: oneshot::Sender<Finished>,
        },
        Shutdown,
    }
    // SAFETY: the raw pointers inside (`PoolOperand`) are only dereferenced by UCX on the service
    // thread, under the buffer-lifetime contract documented on `PoolOperand`.
    unsafe impl Send for Command {}

    pub struct Service {
        commands: Sender<Command>,
        address: Vec<u8>,
        /// Segment bases registered with UCX, mirrored here so `is_registered` needs no round trip.
        registered: Mutex<HashSet<usize>>,
        thread: Mutex<Option<JoinHandle<()>>>,
    }

    impl Service {
        /// Start the worker thread and wait for its UCP worker address.
        pub fn start() -> Result<Self, String> {
            let (commands, inbox) = unbounded();
            let (ready, started) = bounded(1);
            let thread = std::thread::Builder::new()
                .name("largeobj-ucx".into())
                .spawn(move || run(inbox, ready))
                .map_err(|error| format!("ucx thread: {error}"))?;
            let address = started
                .recv()
                .map_err(|_| "ucx thread exited during start".to_string())??;
            Ok(Self {
                commands,
                address,
                registered: Mutex::new(HashSet::new()),
                thread: Mutex::new(Some(thread)),
            })
        }

        pub fn local_address(&self) -> &[u8] {
            &self.address
        }

        fn call<T>(&self, build: impl FnOnce(Sender<T>) -> Command) -> Result<T, String> {
            let (reply, answer) = bounded(1);
            self.commands
                .send(build(reply))
                .map_err(|_| "ucx worker is gone".to_string())?;
            answer.recv().map_err(|_| "ucx worker is gone".to_string())
        }

        /// Create the endpoint to the client from its UCP worker address.
        pub fn add_peer(&self, client_id: u64, address: &[u8]) -> Result<(), String> {
            self.call(|reply| Command::AddPeer {
                client_id,
                address: address.to_vec(),
                reply,
            })?
        }

        /// Close the client's endpoint and drop its remote keys once its transfers drain.
        pub fn remove_peer(&self, client_id: u64) {
            let _ = self.commands.send(Command::RemovePeer { client_id });
        }

        /// Unpack a client's packed remote key; the returned id names it in later commands.
        pub fn register_rkey(&self, client_id: u64, packed: &[u8]) -> Result<u64, String> {
            self.call(|reply| Command::RegisterRkey {
                client_id,
                packed: packed.to_vec(),
                reply,
            })?
        }

        pub fn unregister_rkey(&self, client_id: u64, id: u64) -> bool {
            self.call(|reply| Command::UnregisterRkey {
                client_id,
                id,
                reply,
            })
            .unwrap_or(false)
        }

        /// Pin and register one pool segment so transfers into it skip per-transfer registration.
        pub fn register_segment(&self, segment: &'static [u8]) -> Result<(), String> {
            let base = segment.as_ptr() as usize;
            self.call(|reply| Command::RegisterSegment {
                base,
                length: segment.len(),
                reply,
            })??;
            self.registered
                .lock()
                .expect("ucx registered lock unavailable")
                .insert(base);
            Ok(())
        }

        /// Deregister a segment. Returns once UCX has released it, before its memory is freed.
        pub fn release_segment(&self, base: usize) {
            let known = self
                .registered
                .lock()
                .expect("ucx registered lock unavailable")
                .remove(&base);
            if known {
                let _ = self.call(|reply| Command::ReleaseSegment { base, reply });
            }
        }

        pub fn is_registered(&self, base: usize) -> bool {
            self.registered
                .lock()
                .expect("ucx registered lock unavailable")
                .contains(&base)
        }

        /// Submit one RMA. The CRC of a pulled payload is taken on the awaiting task, off the
        /// UCX thread.
        #[allow(clippy::type_complexity)]
        pub fn transfer(
            &self,
            request: TransferRequest<PoolOperand>,
        ) -> Result<Pin<Box<dyn Future<Output = (Outcome, PoolOperand)> + Send>>, DmaError>
        {
            let want_checksum = request.want_checksum;
            let (done, finished) = oneshot::channel();
            self.commands
                .send(Command::Transfer { request, done })
                .map_err(|_| DmaError::Fabric("ucx worker is gone".into()))?;
            Ok(Box::pin(async move {
                // The worker always answers before it drops the sender, except at shutdown,
                // where the process is going away and no caller is left to resume.
                let Ok((result, operand)) = finished.await else {
                    return std::future::pending().await;
                };
                let outcome = result.map_err(DmaError::Transfer).map(|bytes| {
                    let checksum = want_checksum.then(|| {
                        let payload =
                            &operand.source().expect("pool operand has a source")[..bytes];
                        crc_fast::checksum(crc_fast::CrcAlgorithm::Crc32Iscsi, payload) as u32
                    });
                    TransferDone { bytes, checksum }
                });
                (outcome, operand)
            }))
        }
    }

    impl Drop for Service {
        fn drop(&mut self) {
            let _ = self.commands.send(Command::Shutdown);
            if let Some(thread) = self.thread.lock().expect("ucx thread lock").take() {
                let _ = thread.join();
            }
        }
    }

    // ─── Service thread ──────────────────────────────────────────────────────

    struct Peer {
        endpoint: *mut c_void,
        rkeys: HashMap<u64, *mut c_void>,
        next_rkey: u64,
        in_flight: usize,
        closing: bool,
    }

    impl Peer {
        fn close(self) {
            for rkey in self.rkeys.into_values() {
                // SAFETY: each rkey came from vlo_ucx_rkey_unpack and is destroyed once.
                unsafe { vlo_ucx_rkey_destroy(rkey) };
            }
            // SAFETY: the endpoint came from vlo_ucx_ep_create and is closed once.
            unsafe { vlo_ucx_ep_close(self.endpoint) };
        }
    }

    struct Segment {
        base: usize,
        length: usize,
        handle: *mut c_void,
    }

    /// One in-flight RMA; boxed and handed to UCX as the callback context.
    struct Pending {
        client_id: u64,
        bytes: usize,
        operand: PoolOperand,
        done: oneshot::Sender<Finished>,
    }

    thread_local! {
        /// Clients whose transfer just completed, drained after each progress call.
        static COMPLETED: RefCell<Vec<u64>> = const { RefCell::new(Vec::new()) };
    }

    extern "C" fn on_done(ctx: *mut c_void, status: c_int) {
        // SAFETY: `ctx` is the Box<Pending> leaked in `submit`, delivered exactly once.
        let pending = unsafe { Box::from_raw(ctx.cast::<Pending>()) };
        let result = if status == 0 {
            Ok(pending.bytes)
        } else {
            Err(status_text(status))
        };
        COMPLETED.with(|completed| completed.borrow_mut().push(pending.client_id));
        let _ = pending.done.send((result, pending.operand));
    }

    struct Worker {
        ucx: *mut RawUcx,
        peers: HashMap<u64, Peer>,
        segments: Vec<Segment>,
        in_flight: usize,
    }

    impl Worker {
        fn add_peer(&mut self, client_id: u64, address: &[u8]) -> Result<(), String> {
            if address.is_empty() || MAX_BLOB_LEN < address.len() {
                return Err("bad ucx worker address length".into());
            }
            if self.peers.contains_key(&client_id) {
                return Err("peer already exists".into());
            }
            let mut endpoint = std::ptr::null_mut();
            // SAFETY: `address` is a live buffer; UCX copies what it needs before returning.
            let status = unsafe { vlo_ucx_ep_create(self.ucx, address.as_ptr(), &mut endpoint) };
            if status != 0 {
                return Err(format!("ucp_ep_create: {}", status_text(status)));
            }
            self.peers.insert(
                client_id,
                Peer {
                    endpoint,
                    rkeys: HashMap::new(),
                    next_rkey: 1,
                    in_flight: 0,
                    closing: false,
                },
            );
            Ok(())
        }

        fn remove_peer(&mut self, client_id: u64) {
            let Some(peer) = self.peers.get_mut(&client_id) else {
                return;
            };
            if 0 < peer.in_flight {
                peer.closing = true;
                return;
            }
            if let Some(peer) = self.peers.remove(&client_id) {
                peer.close();
            }
        }

        fn register_rkey(&mut self, client_id: u64, packed: &[u8]) -> Result<u64, String> {
            if packed.is_empty() || MAX_BLOB_LEN < packed.len() {
                return Err("bad packed rkey length".into());
            }
            let peer = self
                .peers
                .get_mut(&client_id)
                .filter(|peer| !peer.closing)
                .ok_or("no such peer")?;
            if MAX_RKEYS_PER_CLIENT <= peer.rkeys.len() {
                return Err("too many rkeys".into());
            }
            let mut rkey = std::ptr::null_mut();
            // SAFETY: `packed` is a live buffer and the endpoint is open.
            let status = unsafe { vlo_ucx_rkey_unpack(peer.endpoint, packed.as_ptr(), &mut rkey) };
            if status != 0 {
                return Err(format!("ucp_ep_rkey_unpack: {}", status_text(status)));
            }
            let id = peer.next_rkey;
            peer.next_rkey += 1;
            peer.rkeys.insert(id, rkey);
            Ok(id)
        }

        fn unregister_rkey(&mut self, client_id: u64, id: u64) -> bool {
            let Some(peer) = self.peers.get_mut(&client_id) else {
                return false;
            };
            // An rkey must outlive the transfers posted with it.
            if 0 < peer.in_flight {
                return false;
            }
            match peer.rkeys.remove(&id) {
                Some(rkey) => {
                    // SAFETY: from vlo_ucx_rkey_unpack, destroyed once, nothing in flight uses it.
                    unsafe { vlo_ucx_rkey_destroy(rkey) };
                    true
                }
                None => false,
            }
        }

        fn register_segment(&mut self, base: usize, length: usize) -> Result<(), String> {
            let mut handle = std::ptr::null_mut();
            // SAFETY: the segment is pool memory that stays mapped until `release_segment`.
            let status =
                unsafe { vlo_ucx_mem_map(self.ucx, base as *mut c_void, length, &mut handle) };
            if status != 0 {
                return Err(format!("ucp_mem_map: {}", status_text(status)));
            }
            self.segments.push(Segment {
                base,
                length,
                handle,
            });
            Ok(())
        }

        fn release_segment(&mut self, base: usize) {
            if let Some(index) = self
                .segments
                .iter()
                .position(|segment| segment.base == base)
            {
                let segment = self.segments.swap_remove(index);
                // SAFETY: from vlo_ucx_mem_map, unmapped once.
                unsafe { vlo_ucx_mem_unmap(self.ucx, segment.handle) };
            }
        }

        fn memory_handle(&self, pointer: usize, length: usize) -> *mut c_void {
            self.segments
                .iter()
                .find(|segment| {
                    segment.base <= pointer && pointer + length <= segment.base + segment.length
                })
                .map_or(std::ptr::null_mut(), |segment| segment.handle)
        }

        fn submit(
            &mut self,
            request: TransferRequest<PoolOperand>,
            done: oneshot::Sender<Finished>,
        ) {
            let TransferRequest {
                client_id,
                remote_key,
                remote_address,
                direction,
                caller_context: mut operand,
                ..
            } = request;
            let target = self
                .peers
                .get(&client_id)
                .filter(|peer| !peer.closing)
                .and_then(|peer| Some((peer.endpoint, *peer.rkeys.get(&remote_key)?)));
            let Some((endpoint, rkey)) = target else {
                let _ = done.send((Err("unknown rkey id for this client".into()), operand));
                return;
            };
            let (pointer, bytes, is_put) = match direction {
                Direction::ToPeer => match operand.source() {
                    Some(source) => (source.as_ptr() as *mut u8, source.len(), true),
                    None => {
                        let _ = done.send((Err("operand has no source".into()), operand));
                        return;
                    }
                },
                Direction::FromPeer { length } => match operand.allocate(length) {
                    Some(destination) => (destination.as_mut_ptr(), length, false),
                    None => {
                        let _ = done.send((Err("operand too small".into()), operand));
                        return;
                    }
                },
            };
            let handle = self.memory_handle(pointer as usize, bytes);
            let context = Box::into_raw(Box::new(Pending {
                client_id,
                bytes,
                operand,
                done,
            }))
            .cast::<c_void>();
            // SAFETY: the operand's memory is held by the engine until the completion is
            // delivered; endpoint and rkey are live because the peer has no pending close.
            let status = unsafe {
                if is_put {
                    vlo_ucx_put(
                        endpoint,
                        rkey,
                        pointer.cast(),
                        bytes,
                        remote_address,
                        handle,
                        on_done,
                        context,
                    )
                } else {
                    vlo_ucx_get(
                        endpoint,
                        rkey,
                        pointer.cast(),
                        bytes,
                        remote_address,
                        handle,
                        on_done,
                        context,
                    )
                }
            };
            match status {
                0 => {
                    self.in_flight += 1;
                    if let Some(peer) = self.peers.get_mut(&client_id) {
                        peer.in_flight += 1;
                    }
                }
                // Completed inline or failed to post: the shim made no callback.
                _ => {
                    // SAFETY: the shim did not take `context`; reclaim the box leaked above.
                    let pending = unsafe { Box::from_raw(context.cast::<Pending>()) };
                    let result = if status == 1 {
                        Ok(pending.bytes)
                    } else {
                        Err(status_text(status))
                    };
                    let _ = pending.done.send((result, pending.operand));
                }
            }
        }

        fn reap(&mut self) {
            let finished = COMPLETED.with(|completed| std::mem::take(&mut *completed.borrow_mut()));
            for client_id in finished {
                self.in_flight -= 1;
                let Some(peer) = self.peers.get_mut(&client_id) else {
                    continue;
                };
                peer.in_flight -= 1;
                if peer.closing && peer.in_flight == 0 {
                    if let Some(peer) = self.peers.remove(&client_id) {
                        peer.close();
                    }
                }
            }
        }

        /// Returns false on shutdown.
        fn handle(&mut self, command: Command) -> bool {
            match command {
                Command::AddPeer {
                    client_id,
                    address,
                    reply,
                } => {
                    let _ = reply.send(self.add_peer(client_id, &address));
                }
                Command::RemovePeer { client_id } => self.remove_peer(client_id),
                Command::RegisterRkey {
                    client_id,
                    packed,
                    reply,
                } => {
                    let _ = reply.send(self.register_rkey(client_id, &packed));
                }
                Command::UnregisterRkey {
                    client_id,
                    id,
                    reply,
                } => {
                    let _ = reply.send(self.unregister_rkey(client_id, id));
                }
                Command::RegisterSegment {
                    base,
                    length,
                    reply,
                } => {
                    let _ = reply.send(self.register_segment(base, length));
                }
                Command::ReleaseSegment { base, reply } => {
                    self.release_segment(base);
                    let _ = reply.send(());
                }
                Command::Transfer { request, done } => self.submit(request, done),
                Command::Shutdown => return false,
            }
            true
        }
    }

    /// How long an idle worker sleeps between progress calls. Commands wake it at once; this only
    /// bounds how late it notices unsolicited fabric events such as connection establishment.
    const IDLE_WAIT: Duration = Duration::from_millis(1);

    fn run(inbox: Receiver<Command>, ready: Sender<Result<Vec<u8>, String>>) {
        let mut ucx = std::ptr::null_mut();
        // SAFETY: plain FFI start; `ucx` is only used when the status is zero.
        let status = unsafe { vlo_ucx_start(&mut ucx) };
        if status != 0 {
            let _ = ready.send(Err(format!("ucx start: {}", status_text(status))));
            return;
        }
        let mut length = 0usize;
        // SAFETY: the address belongs to the worker and outlives this copy.
        let address =
            unsafe { std::slice::from_raw_parts(vlo_ucx_address(ucx, &mut length), length) }
                .to_vec();
        let _ = ready.send(Ok(address));

        let mut worker = Worker {
            ucx,
            peers: HashMap::new(),
            segments: Vec::new(),
            in_flight: 0,
        };
        'serve: loop {
            while let Ok(command) = inbox.try_recv() {
                if !worker.handle(command) {
                    break 'serve;
                }
            }
            // SAFETY: the worker is live until vlo_ucx_stop below.
            let events = unsafe { vlo_ucx_progress(worker.ucx) };
            worker.reap();
            if events == 0 && worker.in_flight == 0 {
                match inbox.recv_timeout(IDLE_WAIT) {
                    Ok(command) => {
                        if !worker.handle(command) {
                            break 'serve;
                        }
                    }
                    Err(RecvTimeoutError::Timeout) => {}
                    Err(RecvTimeoutError::Disconnected) => break 'serve,
                }
            } else if events == 0 {
                std::hint::spin_loop();
            }
        }
        for (_, peer) in worker.peers.drain() {
            peer.close();
        }
        for segment in worker.segments.drain(..) {
            // SAFETY: from vlo_ucx_mem_map, unmapped once.
            unsafe { vlo_ucx_mem_unmap(worker.ucx, segment.handle) };
        }
        // SAFETY: nothing else references the worker after this point.
        unsafe { vlo_ucx_stop(worker.ucx) };
    }
}

#[cfg(test)]
mod tests {
    use super::plausible_worker_address;

    #[test]
    fn worker_address_sanity_check() {
        assert!(!plausible_worker_address(&[]));
        assert!(!plausible_worker_address(&[0x00; 15]));
        assert!(plausible_worker_address(&[0x00; 16]));
        assert!(plausible_worker_address(&[0x21; 64]));
        // Format version 14 in the low nibble: UCX would assert on this.
        assert!(!plausible_worker_address(&[0x0e; 64]));
    }
}
