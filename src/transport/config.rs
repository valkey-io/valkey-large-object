//! Module args → `dma_libfabric::Configuration`. The `fabric-*` args are registered with Valkey in
//! `lib.rs` next to every other config; this owns the enum that registration needs and the mapping
//! onto the crate's own configuration.

use dma_libfabric::{Configuration, Provider};
use valkey_module::enum_configuration;

enum_configuration! {
    /// `fabric-provider`: which libfabric provider carries transfers. Immutable after load.
    #[derive(Debug, PartialEq, Eq, Copy)]
    pub enum FabricProvider {
        /// Use TCP to exercise logical DMA, without actually using dedicated hardware.
        /// This does not change commands' dma vs. inline tcp semantics, it only refers
        /// to libfabric's DMA implementation.
        Emulated = 0,
        /// Use EFA hardware, the libfabric efa provider via efa-direct path.
        EfaDirect = 1,
        /// Use InfiniBand or RoCE through UCX. Needs a build with the `ucx` feature.
        Ucx = 2,
    }
}

impl From<FabricProvider> for Provider {
    fn from(provider: FabricProvider) -> Self {
        match provider {
            FabricProvider::Emulated => Provider::Tcp,
            FabricProvider::EfaDirect => Provider::EfaDirect,
            FabricProvider::Ucx => unreachable!("the ucx provider does not use libfabric"),
        }
    }
}

/// The configuration every server starts from. `interfaces` is the allowlist of domains to serve
/// on (empty: every domain discovered); `Fabric::start` pins each server to one of them.
pub fn configuration() -> Configuration {
    Configuration {
        providers: vec![crate::fabric_provider().into()],
        interfaces: crate::fabric_interfaces(),
        bind: None,
        max_in_flight: nonzero(crate::fabric_max_in_flight()),
        crc_pool_threads: Some(crate::fabric_crc_pool_threads()),
        // deadline for a connection to return something other than EAGAIN. Without this, the
        // libfabric thread can't tell the difference between an establishing or overloaded
        // connection and one that is dead. This keeps rpcs from trying to post forever and
        // spinning the efa service thread.
        progress_deadline: std::time::Duration::from_secs(1),
        // No sentinel read-back after GET writes: the crate's default.
        quiesce_writes: false,
    }
}

/// 0 in a module arg means "the crate's default".
fn nonzero(value: usize) -> Option<usize> {
    (0 < value).then_some(value)
}
