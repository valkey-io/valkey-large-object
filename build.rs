//! Builds the UCX shim when the `ucx` feature is on. Without it this is a no-op, so the default
//! build has no UCX dependency.

fn main() {
    println!("cargo:rerun-if-changed=src/transport/ucx_shim.c");
    #[cfg(feature = "ucx")]
    {
        cc::Build::new()
            .file("src/transport/ucx_shim.c")
            .warnings(true)
            .compile("vlo_ucx_shim");
        println!("cargo:rustc-link-lib=ucp");
        println!("cargo:rustc-link-lib=ucs");
    }
}
