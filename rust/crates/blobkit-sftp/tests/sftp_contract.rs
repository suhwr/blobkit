use std::sync::Arc;

use blobkit_core::driver::Driver;
use blobkit_core::error::Kind;
use blobkit_core::secret::SecretString;
use blobkit_sftp::{Config, LocalFsSftpTransport, SftpDriver};
use blobkit_testutil::contract::{ContractOptions, run_driver_contract};

fn test_config() -> Config {
    Config {
        name: "sftp-test".into(),
        host: "sftp.example.internal".into(),
        port: 2222,
        user: "blobkit".into(),
        password: Some(SecretString::new("super-secret-sftp-pass")),
        host_key: Some("ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAITestHostKey".into()),
        base_dir: "/srv/blobs".into(),
        enable_sidecar_meta: true,
        ..Config::default()
    }
}

#[tokio::test]
async fn sftp_driver_passes_full_contract() {
    let dir = tempfile::tempdir().unwrap();
    let seq = std::sync::atomic::AtomicUsize::new(0);
    let root_base = dir.path().to_path_buf();

    run_driver_contract(
        || {
            let n = seq.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let sub = root_base.join(format!("run-{n}"));
            let transport = Arc::new(LocalFsSftpTransport::new(sub).unwrap());
            SftpDriver::with_transport(test_config(), transport).unwrap()
        },
        ContractOptions {
            skip_presign: true,
            ..ContractOptions::default()
        },
    )
    .await;
}

#[tokio::test]
async fn sftp_config_enforces_host_key_and_redacts_secrets() {
    let dir = tempfile::tempdir().unwrap();
    let transport = Arc::new(LocalFsSftpTransport::new(dir.path()).unwrap());

    // Missing host_key without insecure_ignore_host_key MUST fail with SecurityViolation.
    let mut insecure_cfg = test_config();
    insecure_cfg.host_key = None;
    let err = SftpDriver::with_transport(insecure_cfg, Arc::clone(&transport) as _).unwrap_err();
    assert_eq!(err.kind, Kind::SecurityViolation);

    // Debug output must never leak password.
    let cfg = test_config();
    let dbg = format!("{cfg:?}");
    assert!(!dbg.contains("super-secret-sftp-pass"));
    assert!(dbg.contains("[REDACTED]"));

    // Path traversal rejected before touching transport.
    let driver = SftpDriver::with_transport(cfg, transport).unwrap();
    assert_eq!(
        driver.head("../etc/passwd").await.unwrap_err().kind,
        Kind::SecurityViolation
    );
}
