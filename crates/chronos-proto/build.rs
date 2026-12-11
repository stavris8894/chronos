//! Build script compiling Chronos `.proto` schemas with `prost-build`.

use std::io::Result;

fn main() -> Result<()> {
    println!("cargo:rerun-if-changed=proto/chronos/v1/envelope.proto");
    prost_build::compile_protos(&["proto/chronos/v1/envelope.proto"], &["proto"])?;
    Ok(())
}
