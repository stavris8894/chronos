//! Compiles `proto/bank.proto` into Rust types via `prost-build`.

fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo:rerun-if-changed=proto/bank.proto");
    prost_build::compile_protos(&["proto/bank.proto"], &["proto"])?;
    Ok(())
}
