//! Compiles public cross-service gRPC APIs and Kafka `CloudEvents` contracts.
//!
//! Private internal domain events and aggregate snapshots do NOT belong here —
//! each microservice owns its own private `proto/internal.proto`.

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let protos = [
        "proto/inventory/v1/inventory.proto",
        "proto/payment/v1/payment.proto",
        "proto/order/v1/order.proto",
        "proto/notification/v1/notification.proto",
        "proto/events/v1/order_events.proto",
    ];
    for proto in protos {
        println!("cargo:rerun-if-changed={proto}");
    }

    tonic_prost_build::configure()
        .build_server(true)
        .build_client(true)
        .compile_protos(&protos, &["proto"])?;

    Ok(())
}
