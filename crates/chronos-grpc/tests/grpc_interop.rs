//! Integration tests for `chronos-grpc` metadata propagation, interceptors,
//! task-local context scoping, and `ChronosError` -> `tonic::Status` mapping.

use chronos_core::error::ChronosError;
use chronos_core::event::Metadata;
use chronos_grpc::prelude::*;
use chronos_proto::ProtoError;
use tonic::service::Interceptor;
use tonic::{Code, Request};

#[test]
fn metadata_inject_and_extract_roundtrip() {
    let original = Metadata::with_correlation_id("corr-grpc-1")
        .causation_id("cmd-42")
        .traceparent("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
        .header("tenant_id", "acme")
        .header("actor", "svc-gateway");

    let req = Request::new(())
        .with_chronos_metadata(&original)
        .expect("inject metadata");

    let extracted = req.chronos_metadata();
    assert_eq!(extracted.correlation_id, "corr-grpc-1");
    assert_eq!(extracted.causation_id, "cmd-42");
    assert_eq!(
        extracted.traceparent,
        "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
    );
    assert_eq!(
        extracted.headers.get("tenant_id").map(String::as_str),
        Some("acme")
    );
    assert_eq!(
        extracted.headers.get("actor").map(String::as_str),
        Some("svc-gateway")
    );
}

#[test]
fn server_interceptor_mints_correlation_id_when_missing_and_attaches_extension() {
    let mut server_interceptor = ServerMetadataInterceptor::new();

    // Case 1: No correlation ID -> interceptor mints UUIDv7 automatically.
    let req = server_interceptor
        .call(Request::new(()))
        .expect("server interceptor succeeds");
    let minted = req.chronos_metadata();
    assert!(
        !minted.correlation_id.is_empty(),
        "correlation_id should be auto-minted"
    );

    // Case 2: Caller supplies correlation ID -> preserved verbatim.
    let incoming = Request::new(())
        .with_chronos_metadata(&Metadata::with_correlation_id("caller-corr-99"))
        .expect("inject");
    let intercepted = server_interceptor
        .call(incoming)
        .expect("server interceptor preserves caller id");
    assert_eq!(
        intercepted.chronos_metadata().correlation_id,
        "caller-corr-99"
    );
}

#[tokio::test]
async fn client_interceptor_propagates_task_local_and_static_metadata() {
    let scoped_meta = Metadata::with_correlation_id("corr-task-local")
        .causation_id("saga-step-1")
        .traceparent("00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-bbbbbbbbbbbbbbbb-01");

    // Outside scope, task-local metadata is None.
    assert!(current_metadata().is_none());

    with_metadata_scope(scoped_meta, async {
        let mut client_interceptor = ClientMetadataInterceptor::from_task_local();
        let outgoing = client_interceptor
            .call(Request::new(()))
            .expect("client interceptor injects task-local metadata");

        let meta = extract_metadata(outgoing.metadata());
        assert_eq!(meta.correlation_id, "corr-task-local");
        assert_eq!(meta.causation_id, "saga-step-1");
        assert_eq!(
            meta.traceparent,
            "00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-bbbbbbbbbbbbbbbb-01"
        );
    })
    .await;

    // Static client interceptor injects explicit metadata even outside a scope.
    let mut static_interceptor =
        ClientMetadataInterceptor::with_static(Metadata::with_correlation_id("corr-static"));
    let outgoing = static_interceptor
        .call(Request::new(()))
        .expect("static client interceptor");
    assert_eq!(
        extract_metadata(outgoing.metadata()).correlation_id,
        "corr-static"
    );
}

#[test]
fn chronos_errors_map_to_idiomatic_grpc_status_codes() {
    assert_eq!(
        ChronosError::NotFound {
            aggregate_type: "order".into(),
            aggregate_id: "ord-1".into(),
        }
        .into_status()
        .code(),
        Code::NotFound
    );

    assert_eq!(
        ChronosError::ConcurrencyConflict {
            aggregate_type: "order".into(),
            aggregate_id: "ord-1".into(),
            expected: 1,
            actual: 2,
        }
        .into_status()
        .code(),
        Code::Aborted
    );

    assert_eq!(
        ChronosError::Domain("cannot cancel shipped order".into())
            .into_status()
            .code(),
        Code::FailedPrecondition
    );

    assert_eq!(
        ChronosError::CompactionBlocked {
            aggregate_id: "ord-1".into(),
            stream_max_sequence: 10,
            min_projection_checkpoint: 5,
        }
        .into_status()
        .code(),
        Code::FailedPrecondition
    );

    assert_eq!(
        ChronosError::Proto(ProtoError::InvalidCloudEventData {
            event_id: "e1".into(),
            expected_type: "MyEvent",
        })
        .into_status()
        .code(),
        Code::InvalidArgument
    );

    assert_eq!(
        ChronosError::Store("connection pool timeout".into())
            .into_status()
            .code(),
        Code::Unavailable
    );

    assert_eq!(
        ChronosError::Broker("kafka broker unreachable".into())
            .into_status()
            .code(),
        Code::Unavailable
    );

    // ResultGrpcExt ergonomic `?` helper.
    let res: Result<(), ChronosError> = Err(ChronosError::Domain("bad state".into()));
    assert_eq!(
        res.map_grpc_err().expect_err("err").code(),
        Code::FailedPrecondition
    );
}
