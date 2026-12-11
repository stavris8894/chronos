//! Build script compiling Chronos & CNCF `CloudEvents` `.proto` schemas with `prost-build`.

use std::io::Result;

fn main() -> Result<()> {
    println!("cargo:rerun-if-changed=proto/io/cloudevents/v1/cloudevents.proto");
    println!("cargo:rerun-if-changed=proto/chronos/v1/envelope.proto");

    prost_build::compile_protos(
        &[
            "proto/io/cloudevents/v1/cloudevents.proto",
            "proto/chronos/v1/envelope.proto",
        ],
        &["proto"],
    )?;
    Ok(())
}
