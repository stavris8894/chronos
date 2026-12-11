//! Compiles `proto/ecommerce/v1/ecommerce.proto` into `prost` messages and
//! `tonic` gRPC client/server traits at build time.

use std::io::Result;

fn main() -> Result<()> {
    println!("cargo:rerun-if-changed=proto/ecommerce/v1/ecommerce.proto");
    tonic_prost_build::configure()
        .compile_protos(&["proto/ecommerce/v1/ecommerce.proto"], &["proto"])?;
    Ok(())
}
