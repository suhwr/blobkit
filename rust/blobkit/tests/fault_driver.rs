//! Tests for `FaultDriver` deterministic failure, latency, truncation, bit-flip, and drop injection.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::time::{Duration, Instant};

use blobkit::provider::memory::{Config, MemoryDriver};
use blobkit::testutil::{FaultConfig, FaultDriver};
use blobkit::{Driver, Error, GetOptions, Kind, Object, PutOptions, body};

#[tokio::test]
async fn fault_driver_injects_errors_latency_and_stream_corruptions() {
    let mem = MemoryDriver::new(Config::default());
    let fd = FaultDriver::new(mem, FaultConfig::default());

    let payload = b"0123456789abcdef";
    fd.put(
        &Object::at("a.bin"),
        body(payload.to_vec()),
        &PutOptions::sized(payload.len()),
    )
    .await
    .unwrap();
    assert_eq!(fd.total_calls(), 1);
    assert_eq!(fd.faults_injected(), 0);

    // Inject transient Put error
    fd.set_config(FaultConfig {
        put_err: Some(Error::from(Kind::ProviderUnavailable)),
        ..FaultConfig::default()
    });
    let err = fd
        .put(&Object::at("b.bin"), body("x"), &PutOptions::sized(1))
        .await
        .unwrap_err();
    assert_eq!(err.kind, Kind::ProviderUnavailable);
    assert_eq!(fd.faults_injected(), 1);

    // Inject partial read
    fd.set_config(FaultConfig {
        partial_read_bytes: Some(5),
        ..FaultConfig::default()
    });
    let truncated = fd
        .get("a.bin", &GetOptions::default())
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(truncated, b"01234");

    // Inject bit flip at offset 3
    fd.set_config(FaultConfig {
        corrupt_bytes_at: Some(3),
        ..FaultConfig::default()
    });
    let corrupted = fd
        .get("a.bin", &GetOptions::default())
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_ne!(corrupted, payload);
    assert_eq!(corrupted[3], payload[3] ^ 0xFF);
    assert_eq!(corrupted[0], payload[0]);

    // Inject connection drop mid-stream
    fd.set_config(FaultConfig {
        drop_connection: true,
        ..FaultConfig::default()
    });
    let mut reader = fd.get("a.bin", &GetOptions::default()).await.unwrap();
    let mut buf = [0u8; 4];
    use tokio::io::AsyncReadExt;
    let first = reader.body.read(&mut buf).await.unwrap();
    assert!(first > 0);
    let second = reader.body.read(&mut buf).await;
    assert!(second.is_err());

    // Inject latency & fail_after_calls
    fd.set_config(FaultConfig {
        latency: Some(Duration::from_millis(15)),
        fail_after_calls: fd.total_calls() + 2,
        ..FaultConfig::default()
    });
    let t0 = Instant::now();
    fd.head("a.bin").await.unwrap();
    assert!(t0.elapsed() >= Duration::from_millis(10));
    let fail = fd.head("a.bin").await.unwrap_err();
    assert_eq!(fail.kind, Kind::ProviderUnavailable);
}
