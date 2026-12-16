//! Reusable conformance suite for all [`MetadataStore`] implementations.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)]

use std::collections::BTreeMap;

use blobkit_core::error::Kind;
use blobkit_core::object::{CompletedPart, LifecycleState, Visibility};
use blobkit_core::registry::{Filter, MetadataStore, Record, SessionState, UploadSession};
use chrono::{Duration, Utc};

fn sample_record(id: &str, key: &str, provider: &str) -> Record {
    let now = Utc::now();
    let mut metadata = BTreeMap::new();
    metadata.insert("env".into(), "prod".into());
    Record {
        object_id: id.into(),
        namespace: "avatars/v1".into(),
        owner_id: "user-1".into(),
        key: key.into(),
        bucket: "media".into(),
        provider: provider.into(),
        mime_type: "image/webp".into(),
        size: 1024,
        checksum_sha256: "a".repeat(64),
        etag: "\"etag-1\"".into(),
        original_filename: "avatar.webp".into(),
        visibility: Visibility::Public,
        status: LifecycleState::Committed,
        metadata,
        created_at: now,
        updated_at: now,
        ..Record::default()
    }
}

/// Runs the complete `MetadataStore` behavioral contract against `store`.
pub async fn run_registry_contract<S: MetadataStore>(store: &S) {
    // 1. Save, GetByID, GetByKey, Upsert
    let r1 = sample_record("01900000-0000-7000-8000-000000000001", "avatars/v1/1.webp", "s3");
    let saved = store.save(&r1).await.expect("save r1");
    assert_eq!(saved.object_id, r1.object_id);

    let got_id = store.get_by_id(&r1.object_id).await.expect("get_by_id");
    assert_eq!(got_id.key, r1.key);
    assert_eq!(got_id.metadata.get("env").map(String::as_str), Some("prod"));

    let got_key = store.get_by_key(&r1.key).await.expect("get_by_key");
    assert_eq!(got_key.object_id, r1.object_id);

    // 2. UpdateMetadata & UpdateFilename
    let mut new_meta = BTreeMap::new();
    new_meta.insert("tag".into(), "v2".into());
    store
        .update_metadata(&r1.object_id, new_meta)
        .await
        .expect("update_metadata");
    store
        .update_filename(&r1.object_id, "renamed.webp")
        .await
        .expect("update_filename");
    let updated = store.get_by_id(&r1.object_id).await.expect("get updated");
    assert_eq!(updated.original_filename, "renamed.webp");
    assert_eq!(updated.metadata.get("tag").map(String::as_str), Some("v2"));

    // 3. Soft delete hides from GetByID & GetByKey, visible in GetByIDsIncludingDeleted
    store.delete(&r1.object_id).await.expect("soft delete");
    assert_eq!(
        store.get_by_id(&r1.object_id).await.unwrap_err().kind,
        Kind::ObjectNotFound
    );
    assert_eq!(
        store.get_by_key(&r1.key).await.unwrap_err().kind,
        Kind::ObjectNotFound
    );
    let incl = store
        .get_by_ids_including_deleted(std::slice::from_ref(&r1.object_id))
        .await
        .expect("get_by_ids_including_deleted");
    assert_eq!(incl.len(), 1);
    assert_eq!(incl[0].status, LifecycleState::Deleted);
    assert!(incl[0].deleted_at.is_some());

    // 4. Filters, namespace prefix matching, provider OR, ExcludeLocked, and metadata filtering
    let now = Utc::now();
    let mut r2 = sample_record("01900000-0000-7000-8000-000000000002", "avatars/v1/2.webp", "s3");
    r2.expires_at = Some(now - Duration::hours(1));
    let mut r3 = sample_record("01900000-0000-7000-8000-000000000003", "avatars/v1/3.webp", "gdrive");
    r3.expires_at = Some(now - Duration::hours(1));
    r3.legal_hold = true;
    let mut r4 = sample_record("01900000-0000-7000-8000-000000000004", "avatars/v1/4.webp", "gdrive");
    r4.expires_at = Some(now - Duration::hours(1));
    r4.retention_until = Some(now + Duration::hours(24));
    let mut r5 = sample_record("01900000-0000-7000-8000-000000000005", "avatars/v1/5.webp", "fs");
    r5.expires_at = Some(now - Duration::hours(1));

    for r in [&r2, &r3, &r4, &r5] {
        store.save(r).await.expect("save fixture");
    }

    // Namespace prefix match ("avatars" matches "avatars/v1")
    let ns_found = store
        .find(&Filter {
            namespace: "avatars".into(),
            status: Some(LifecycleState::Committed),
            exclude_locked: true,
            ..Filter::default()
        })
        .await
        .expect("find namespace unlocked");
    assert_eq!(ns_found.len(), 2); // r2 and r5 (r3 legal_hold, r4 retention)

    // Provider-scoped expired query
    let exp_s3 = store
        .find_expired_by_providers(now, &["s3".into()], 10)
        .await
        .expect("find_expired_by_providers");
    assert_eq!(exp_s3.len(), 1);
    assert_eq!(exp_s3[0].object_id, r2.object_id);

    // 5. Keyset pagination (`find_committed_after`) strictly ascending & stable across live repairs
    let page1 = store.find_committed_after("", 2).await.expect("keyset page 1");
    assert_eq!(page1.len(), 2);
    assert_eq!(page1[0].object_id, r2.object_id);
    assert_eq!(page1[1].object_id, r3.object_id);
    // Mutate r2 out of Committed mid-scan; keyset cursor must NOT skip r4!
    store
        .update_status(&r2.object_id, LifecycleState::Deleted)
        .await
        .expect("mutate mid-scan");
    let page2 = store
        .find_committed_after(&page1[1].object_id, 10)
        .await
        .expect("keyset page 2");
    assert_eq!(page2.len(), 2);
    assert_eq!(page2[0].object_id, r4.object_id);
    assert_eq!(page2[1].object_id, r5.object_id);

    // 6. GetByKeys ignores deleted records
    let by_keys = store
        .get_by_keys(&[r1.key.clone(), r2.key.clone(), r5.key.clone()])
        .await
        .expect("get_by_keys");
    assert_eq!(by_keys.len(), 1);
    assert_eq!(by_keys[0].object_id, r5.object_id);

    // 7. HardDeleteBatchConditionally:
    // - r1 (deleted, unlocked) in only_not_committed -> DELETED
    // - r5 (committed, unlocked) in only_not_committed -> PROTECTED (concurrent restore guard!)
    // - r3 (legal_hold) and r4 (active retention) in committed -> PROTECTED!
    // - r2 (deleted, unlocked) in committed -> DELETED
    let purged = store
        .hard_delete_batch_conditionally(
            &[r1.object_id.clone(), r5.object_id.clone()],
            &[r2.object_id.clone(), r3.object_id.clone(), r4.object_id.clone()],
        )
        .await
        .expect("hard_delete_batch_conditionally");
    assert_eq!(purged, 2);
    assert!(store.get_by_id(&r5.object_id).await.is_ok());
    assert!(store.get_by_id(&r3.object_id).await.is_ok());
    assert!(store.get_by_id(&r4.object_id).await.is_ok());
    assert!(
        store
            .get_by_ids_including_deleted(&[r1.object_id.clone(), r2.object_id.clone()])
            .await
            .expect("check purged")
            .is_empty()
    );

    // 8. UploadSession CRUD & FindStaleSessions
    let sess_stale = UploadSession {
        id: "sess-1".into(),
        object_id: "obj-s1".into(),
        key: "uploads/s1.bin".into(),
        bucket: "media".into(),
        provider: "s3".into(),
        upload_id: "u1".into(),
        part_size: 5 * 1024 * 1024,
        total_size: 10 * 1024 * 1024,
        parts: vec![CompletedPart {
            part_number: 1,
            etag: "\"p1\"".into(),
            size: 5 * 1024 * 1024,
        }],
        expires_at: now - Duration::minutes(5),
        created_at: now - Duration::hours(1),
        status: SessionState::Active,
    };
    let mut sess_aborted = sess_stale.clone();
    sess_aborted.id = "sess-2".into();
    sess_aborted.status = SessionState::Aborted;

    store.save_session(&sess_stale).await.expect("save stale session");
    store.save_session(&sess_aborted).await.expect("save aborted session");

    let got_sess = store.get_session("sess-1").await.expect("get active session");
    assert_eq!(got_sess.parts.len(), 1);
    assert_eq!(
        store.get_session("sess-2").await.unwrap_err().kind,
        Kind::SessionNotFound
    );

    let stale = store.find_stale_sessions(now, 10).await.expect("find_stale_sessions");
    assert_eq!(stale.len(), 1);
    assert_eq!(stale[0].id, "sess-1");
    let scoped = store
        .find_stale_sessions_for_providers(now, &["s3".into()], false, 10)
        .await
        .expect("find_stale_sessions_for_providers");
    assert_eq!(scoped.len(), 1);
    assert_eq!(scoped[0].id, "sess-1");
    let other_provider = store
        .find_stale_sessions_for_providers(now, &["other".into()], false, 10)
        .await
        .expect("provider-scoped stale sessions");
    assert!(other_provider.is_empty());
    let terminal = store
        .find_stale_terminal_sessions(now, 10)
        .await
        .expect("find_stale_terminal_sessions");
    assert_eq!(terminal.len(), 1);
    assert_eq!(terminal[0].id, "sess-2");
    store.delete_session("sess-1").await.expect("delete_session");
    assert_eq!(
        store.get_session("sess-1").await.unwrap_err().kind,
        Kind::SessionNotFound
    );
}
