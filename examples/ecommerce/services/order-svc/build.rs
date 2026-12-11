//! Compiles `order-svc`'s private internal domain events, snapshots, and Saga context.

fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo:rerun-if-changed=proto/internal.proto");
    prost_build::compile_protos(&["proto/internal.proto"], &["proto"])?;
    Ok(())
}
