//! The fabric services: one `asynchronous::FabricService` per libfabric domain, started at module
//! load and dropped at shutdown. Pool segments are registered on them at load.
//! `BLOB.RDMA_HELLO` inserts the client's address on all of them. On disconnect the client's entry on
//! each is released.

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, RwLock};
use std::task::{Context, Poll};

use dma_libfabric::asynchronous::FabricService;
use dma_libfabric::{
    discover_domains, Configuration, MemoryRegion, Outcome, Pool, TransferRequest,
};
use dma_libfabric_protocol::DmaError;
use rand::RngExt;

use crate::transport::config::FabricProvider;
use crate::transport::operand::PoolOperand;
use crate::transport::ucx;

/// A submitted transfer on either backend. Resolves to the outcome and the operand submitted.
pub enum Transfer {
    Libfabric(dma_libfabric::asynchronous::Transfer<PoolOperand>),
    Ucx(Pin<Box<dyn Future<Output = (Outcome, PoolOperand)> + Send>>),
}

impl Future for Transfer {
    type Output = (Outcome, PoolOperand);

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        // Both variants are `Unpin`, so the enum is too.
        match self.get_mut() {
            Transfer::Libfabric(transfer) => Pin::new(transfer).poll(context),
            Transfer::Ucx(transfer) => transfer.as_mut().poll(context),
        }
    }
}

pub struct Fabric {
    /// The UCX service when `fabric-provider` is `ucx`; `services` is then empty.
    ucx: Option<ucx::Service>,
    services: Vec<FabricService<PoolOperand>>,
    /// EFA registrations keyed by segment base (one `MemoryRegion` per service), retained for the
    /// segment's lifetime. `release_segment` drops them before the memory is freed. `Mutex` because
    /// segments are added/removed at runtime through the shared `Arc<Fabric>`.
    regions: Mutex<std::collections::HashMap<usize, Vec<MemoryRegion<&'static [u8]>>>>,
    /// Runs checksummed completions off the fabric workers. Held so it outlives every service.
    _pool: Arc<Pool>,
}

impl std::fmt::Debug for Fabric {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Fabric")
            .field("services", &self.service_count())
            .finish()
    }
}

impl Fabric {
    /// Open one service per domain: the configured allowlist, or every domain the provider
    /// exposes. Blocks until each endpoint is up, and one failing fails the lot.
    /// Open the fabric for the configured `fabric-provider`.
    pub fn open() -> Result<Self, String> {
        if crate::fabric_provider() == FabricProvider::Ucx {
            return Self::start_ucx();
        }
        Self::start(&crate::transport::config::configuration())
    }

    fn start_ucx() -> Result<Self, String> {
        let pool = Arc::new(Pool::new(1).map_err(|error| format!("crc pool: {error}"))?);
        Ok(Self {
            ucx: Some(ucx::Service::start()?),
            services: Vec::new(),
            regions: Mutex::new(std::collections::HashMap::new()),
            _pool: pool,
        })
    }

    pub fn start(configuration: &Configuration) -> Result<Self, String> {
        let domains = if configuration.interfaces.is_empty() {
            discover_domains(configuration).map_err(|error| error.to_string())?
        } else {
            configuration.interfaces.clone()
        };
        if domains.is_empty() {
            return Err("no fabric domains found".to_string());
        }
        let threads = configuration.crc_pool_threads.unwrap_or(1);
        let pool = Arc::new(Pool::new(threads).map_err(|error| format!("crc pool: {error}"))?);
        let mut services = Vec::with_capacity(domains.len());
        for domain in domains {
            let pinned = Configuration {
                interfaces: vec![domain.clone()],
                ..configuration.clone()
            };
            let service = FabricService::start(&pinned, Arc::clone(&pool))
                .map_err(|error| format!("domain {domain}: {error}"))?;
            services.push(service);
        }
        Ok(Self {
            ucx: None,
            services,
            regions: Mutex::new(std::collections::HashMap::new()),
            _pool: pool,
        })
    }

    pub fn service_count(&self) -> usize {
        self.services.len() + usize::from(self.ucx.is_some())
    }

    /// The UCX service, when that is the provider.
    pub fn ucx(&self) -> Option<&ucx::Service> {
        self.ucx.as_ref()
    }

    /// Submit on the best of two services picked at random, by transfers outstanding.
    pub fn transfer(&self, request: TransferRequest<PoolOperand>) -> Result<Transfer, DmaError> {
        if let Some(ucx) = &self.ucx {
            return ucx.transfer(request).map(Transfer::Ucx);
        }
        let mut rng = rand::rng();
        let first = &self.services[rng.random_range(0..self.services.len())];
        let second = &self.services[rng.random_range(0..self.services.len())];
        let service = if second.outstanding() < first.outstanding() {
            second
        } else {
            first
        };
        service
            .transfer(request)
            .map(Transfer::Libfabric)
            .map_err(|_request| DmaError::Fabric("fabric worker is gone".into()))
    }

    /// Register ONE segment on every service so any device can carry a transfer to it. Pins it
    /// once per device against `RLIMIT_MEMLOCK`. `&self` — works at startup and at runtime (pool
    /// expansion) through the shared `Arc<Fabric>`. Handles are retained in `self.regions` keyed
    /// by base for `release_segment`. On mid-loop failure the regions taken in THIS call drop and
    /// the error propagates, so a segment is never left registered on only some services.
    pub fn register_segment(&self, segment: &'static [u8]) -> Result<(), String> {
        if let Some(ucx) = &self.ucx {
            return ucx.register_segment(segment);
        }
        let base = segment.as_ptr() as usize;
        let mut new_regions = Vec::with_capacity(self.services.len());
        for (service_index, service) in self.services.iter().enumerate() {
            let region = service
                .register(segment)
                .map_err(|error| format!("segment on service {service_index}: {error}"))?;
            new_regions.push(region);
        }
        // All services registered — retain the handles keyed by base.
        self.regions
            .lock()
            .expect("Fabric.regions lock unavailable")
            .insert(base, new_regions);
        Ok(())
    }

    /// Drop a segment's EFA registration by base. MUST run before the segment memory is freed:
    /// dropping the `MemoryRegion` handles tears the registration down in the DMA library's order
    /// (invalidate the cache entry, then `fi_close`), so no registration outlives its pages. No-op
    /// if the base was never registered (fabric down at expand, or already released).
    pub fn release_segment(&self, base: usize) {
        if let Some(ucx) = &self.ucx {
            return ucx.release_segment(base);
        }
        let regions = self
            .regions
            .lock()
            .expect("Fabric.regions lock unavailable")
            .remove(&base);
        // Drop outside the lock: MemoryRegion::drop calls region_cache::invalidate → fi_close,
        // and deregistration must not run while the regions map lock is held.
        drop(regions);
    }

    /// Whether the segment at `base` is currently EFA-registered.
    pub fn is_registered(&self, base: usize) -> bool {
        if let Some(ucx) = &self.ucx {
            return ucx.is_registered(base);
        }
        self.regions
            .lock()
            .expect("Fabric.regions lock unavailable")
            .contains_key(&base)
    }

    /// Insert the client's address into every service's address vector at BLOB.RDMA_HELLO, so its
    /// transfers post against a known peer and an unusable address fails the hello instead.
    pub fn add_peer(&self, client_id: u64, address: &[u8]) -> Result<(), String> {
        if let Some(ucx) = &self.ucx {
            return ucx.add_peer(client_id, address);
        }
        for (index, service) in self.services.iter().enumerate() {
            service
                .add_peer(client_id, address)
                .map_err(|error| format!("service {index}: {error}"))?;
        }
        Ok(())
    }

    /// One fabric address per service, in service order; what `BLOB.RDMA_HELLO` returns.
    pub fn local_addresses(&self) -> impl Iterator<Item = &[u8]> {
        self.ucx
            .iter()
            .map(ucx::Service::local_address)
            .chain(self.services.iter().map(FabricService::local_address))
    }

    /// Release the client's address-vector entry on every service once its transfers drain.
    pub fn remove_peer(&self, client_id: u64) {
        if let Some(ucx) = &self.ucx {
            return ucx.remove_peer(client_id);
        }
        for service in &self.services {
            service.remove_peer(client_id);
        }
    }
}

// ─── Global Fabric ───────────────────────────────────────────────────────────

/// `None` before `commit` and after `shutdown`. `None` at commit means this instance has no
/// fabric: the module runs TCP-only and `BLOB.RDMA_HELLO` reports RDMA unavailable.
/// RwLock: every EFA transfer reads it from tokio workers; only commit and shutdown write.
static FABRIC: RwLock<Option<Arc<Fabric>>> = RwLock::new(None);

/// Store the fabric from `initialize`, once it has been set up.
pub fn commit(fabric: Option<Fabric>) {
    let mut slot = FABRIC.write().expect("FABRIC lock unavailable");
    assert!(slot.is_none(), "fabric already committed");
    *slot = fabric.map(Arc::new);
}

/// The running fabric, or `None` when this instance has none.
pub fn fabric() -> Option<Arc<Fabric>> {
    FABRIC.read().expect("FABRIC lock unavailable").clone()
}

/// Drop the services. Each closes its channel, drains its in-flight transfers, and joins its
/// worker.
pub fn shutdown() {
    let fabric = FABRIC.write().expect("FABRIC lock unavailable").take();
    drop(fabric);
}
