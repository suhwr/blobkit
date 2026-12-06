//! Driver conformance suite (`testutil/contract.go`, `RunDriverContractTests`): the same 13
//! contracts, same keys and payloads. Every driver must pass it. Assertions panic, so call it
//! from a `#[tokio::test]`.
//!
//! `ContextCancellation` is the Rust form of Go's cancelled-context check: a `put` whose future
//! is dropped mid-stream (timeout) must leave no object behind.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]

use std::collections::BTreeMap;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use sha2::{Digest, Sha256};
use tokio::io::{AsyncRead, ReadBuf};

use blobkit_core::driver::Driver;
use blobkit_core::error::Kind;
use blobkit_core::object::{
    Capability, GetOptions, ListOptions, Object, PresignOptions, PutOptions, body,
};

/// Go `DriverContractOptions`.
#[derive(Debug, Clone, Copy, Default)]
pub struct ContractOptions {
    pub skip_multipart: bool,
    pub skip_presign: bool,
    pub skip_copy: bool,
    pub skip_batch: bool,
    pub skip_range: bool,
    pub skip_conditional: bool,
}

/// Which contracts ran and which were skipped.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct ContractReport {
    pub ran: Vec<&'static str>,
    pub skipped: Vec<&'static str>,
}

fn unique() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0)
}

fn expect_kind<T: std::fmt::Debug>(r: blobkit_core::Result<T>, kinds: &[Kind], what: &str) {
    match r {
        Ok(v) => panic!("{what}: expected {kinds:?}, got Ok({v:?})"),
        Err(e) => assert!(
            kinds.contains(&e.kind),
            "{what}: expected {kinds:?}, got {:?}: {e}",
            e.kind
        ),
    }
}

/// A body that yields some bytes and then never finishes.
struct Stalled(bool);

impl AsyncRead for Stalled {
    fn poll_read(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        if self.0 {
            Poll::Pending
        } else {
            self.0 = true;
            buf.put_slice(b"data");
            Poll::Ready(Ok(()))
        }
    }
}

/// `RunDriverContractTests`. `factory` makes a fresh, empty driver for each contract.
pub async fn run_driver_contract<F, D>(factory: F, opt: ContractOptions) -> ContractReport
where
    F: Fn() -> D,
    D: Driver,
{
    let mut rep = ContractReport::default();
    let ran = |name: &'static str, run: bool, rep: &mut ContractReport| {
        if run {
            rep.ran.push(name)
        } else {
            rep.skipped.push(name)
        }
        run
    };

    // Contract_Put_Get_Head_Delete
    {
        let d = factory();
        ran("Put_Get_Head_Delete", true, &mut rep);
        let key = "contract-tests/crud_object.txt";
        let payload = format!("conformance test payload: {}", unique()).into_bytes();
        let meta: BTreeMap<String, String> = [("environment", "test"), ("suite", "contract")]
            .into_iter()
            .map(|(a, b)| (a.into(), b.into()))
            .collect();
        let input = Object {
            key: key.into(),
            content_type: "text/plain; charset=utf-8".into(),
            metadata: meta.clone(),
            ..Object::default()
        };
        let opts = PutOptions {
            content_type: "text/plain; charset=utf-8".into(),
            metadata: meta,
            ..PutOptions::sized(payload.len())
        };
        let put = d
            .put(&input, body(payload.clone()), &opts)
            .await
            .expect("Put");
        assert_eq!(put.key, key);
        assert_eq!(put.size, payload.len() as i64);
        let head = d.head(key).await.expect("Head");
        assert_eq!(head.key, key);
        assert_eq!(head.size, payload.len() as i64);
        let oracle = hex::encode(Sha256::digest(&payload));
        assert!(
            put.checksum_sha256.is_empty() || put.checksum_sha256 == oracle,
            "sha256 oracle mismatch"
        );
        assert!(!head.etag.is_empty(), "Head returned empty ETag");
        assert!(
            head.content_type.is_empty() || head.content_type.contains("text/plain"),
            "content type {}",
            head.content_type
        );
        if !head.metadata.is_empty() {
            assert_eq!(
                head.metadata.get("environment").map(String::as_str),
                Some("test")
            );
        }
        let got = d
            .get(key, &GetOptions::default())
            .await
            .expect("Get")
            .bytes()
            .await
            .expect("read");
        assert_eq!(got, payload);
        d.delete(key).await.expect("Delete");
        expect_kind(
            d.head(key).await,
            &[Kind::ObjectNotFound],
            "Head after Delete",
        );
        expect_kind(
            d.get(key, &GetOptions::default()).await.map(|r| r.object),
            &[Kind::ObjectNotFound],
            "Get after Delete",
        );
    }

    // Contract_ByteRangeGet
    {
        let d = factory();
        if ran(
            "ByteRangeGet",
            !opt.skip_range && d.capabilities().has(Capability::BYTE_RANGE_GET),
            &mut rep,
        ) {
            let key = "contract-tests/range_sample.bin";
            let payload = b"abcdefghijklmnopqrstuvwxyz0123456789";
            d.put(
                &Object::at(key),
                body(payload.to_vec()),
                &PutOptions::sized(payload.len()),
            )
            .await
            .expect("Put");
            let r = d
                .get(
                    key,
                    &GetOptions {
                        range: "bytes=5-9".into(),
                        ..GetOptions::default()
                    },
                )
                .await
                .expect("Get range");
            assert_eq!(r.bytes().await.unwrap(), b"fghij");
        }
    }

    // Contract_Copy
    {
        let d = factory();
        if ran(
            "Copy",
            !opt.skip_copy && d.capabilities().has(Capability::COPY),
            &mut rep,
        ) {
            let (src, dst) = ("contract-tests/copy_src.txt", "contract-tests/copy_dst.txt");
            let content = b"copy contract test data";
            d.put(
                &Object::at(src),
                body(content.to_vec()),
                &PutOptions::sized(content.len()),
            )
            .await
            .expect("Put");
            d.copy(src, dst).await.expect("Copy");
            assert_eq!(
                d.get(dst, &GetOptions::default())
                    .await
                    .expect("Get dst")
                    .bytes()
                    .await
                    .unwrap(),
                content
            );
            d.head(src).await.expect("source kept after copy");
            d.copy(src, src).await.expect("copy to self");
            d.head(src).await.expect("source kept after copy to self");
            expect_kind(
                d.copy(
                    "contract-tests/non_existent.txt",
                    "contract-tests/dest_non.txt",
                )
                .await,
                &[Kind::ObjectNotFound],
                "copy missing",
            );
        }
    }

    // Contract_BatchDelete
    {
        let d = factory();
        if ran(
            "BatchDelete",
            !opt.skip_batch && d.capabilities().has(Capability::BATCH_DELETE),
            &mut rep,
        ) {
            let keys: Vec<String> = (1..=3)
                .map(|i| format!("contract-tests/batch_{i}.txt"))
                .collect();
            for k in &keys {
                d.put(&Object::at(k), body("sample"), &PutOptions::default())
                    .await
                    .expect("Put");
            }
            let outcome = d.delete_batch(&keys).await;
            assert!(outcome.error.is_none(), "DeleteBatch: {:?}", outcome.error);
            assert!(!outcome.deleted.is_empty(), "deleted keys not reported");
            for k in &keys {
                expect_kind(
                    d.head(k).await,
                    &[Kind::ObjectNotFound],
                    "Head after batch delete",
                );
            }
            // Partial-failure contract (docs/driver_contract.md §3):
            // 1 valid key + 1 invalid key must return BOTH the valid deleted key AND an error.
            let valid_k = "contract-tests/batch_partial_ok.txt".to_owned();
            d.put(&Object::at(&valid_k), body("ok"), &PutOptions::default())
                .await
                .expect("Put partial");
            let partial = d
                .delete_batch(&[valid_k.clone(), "../escape.txt".to_owned()])
                .await;
            assert!(
                partial.deleted.contains(&valid_k),
                "partial delete_batch must report confirmed deleted keys alongside error: {partial:?}"
            );
            assert!(
                partial.error.is_some(),
                "partial delete_batch must report aggregated error for invalid key"
            );
        }
    }

    // Contract_List
    {
        let d = factory();
        ran("List", true, &mut rep);
        let prefix = format!("contract-list-{}/", unique());
        for k in ["item1.txt", "item2.txt", "nested/item3.txt"] {
            d.put(
                &Object::at(format!("{prefix}{k}")),
                body("list content"),
                &PutOptions::default(),
            )
            .await
            .expect("Put");
        }
        let res = d
            .list(&ListOptions {
                prefix: prefix.clone(),
                ..ListOptions::default()
            })
            .await
            .expect("List");
        assert!(
            res.objects.len() >= 3,
            "expected ≥ 3 objects under {prefix}, got {}",
            res.objects.len()
        );
    }

    // Contract_PathTraversalAndSecurity
    {
        let d = factory();
        ran("PathTraversalAndSecurity", true, &mut rep);
        let bad = [Kind::InvalidKey, Kind::SecurityViolation];
        for k in [
            "../secret.txt",
            "../../etc/passwd",
            "/root/file.txt",
            "contract/../../escape.txt",
        ] {
            expect_kind(
                d.put(&Object::at(k), body("payload"), &PutOptions::default())
                    .await,
                &bad,
                k,
            );
            expect_kind(d.head(k).await, &bad, k);
            expect_kind(
                d.get(k, &GetOptions::default()).await.map(|r| r.object),
                &bad,
                k,
            );
            expect_kind(d.delete(k).await, &bad, k);
        }
    }

    // Contract_ContextCancellation (Rust: dropped future)
    {
        let d = factory();
        ran("ContextCancellation", true, &mut rep);
        let key = "contract/cancel.txt";
        let (obj, opts) = (Object::at(key), PutOptions::default());
        let put = d.put(&obj, Box::pin(Stalled(false)), &opts);
        assert!(
            tokio::time::timeout(Duration::from_millis(50), put)
                .await
                .is_err(),
            "stalled put must not finish"
        );
        expect_kind(
            d.head(key).await,
            &[Kind::ObjectNotFound],
            "no partial object after a dropped put",
        );
    }

    // Contract_MultipartSession
    {
        let d = factory();
        if ran(
            "MultipartSession",
            !opt.skip_multipart && d.capabilities().has(Capability::MULTIPART_SESSION),
            &mut rep,
        ) {
            let key = "contract-tests/multipart_lifecycle.bin";
            let target = Object {
                key: key.into(),
                content_type: "application/octet-stream".into(),
                ..Object::default()
            };
            let id = d
                .create_multipart(
                    &target,
                    &PutOptions {
                        content_type: "application/octet-stream".into(),
                        ..PutOptions::default()
                    },
                )
                .await
                .expect("CreateMultipart");
            assert!(!id.is_empty());
            let (p1, p2) = (
                b"part-one-payload---".to_vec(),
                b"part-two-payload".to_vec(),
            );
            assert!(
                !d.upload_part(key, &id, 1, body(p1.clone()), p1.len() as i64)
                    .await
                    .expect("part 1")
                    .is_empty()
            );
            assert!(
                !d.upload_part(key, &id, 2, body(p2.clone()), p2.len() as i64)
                    .await
                    .expect("part 2")
                    .is_empty()
            );
            let parts = d.list_parts(key, &id).await.expect("ListParts");
            assert_eq!(parts.len(), 2);
            let done = d
                .complete_multipart(&target, &id, &parts)
                .await
                .expect("CompleteMultipart");
            assert_eq!(done.size, (p1.len() + p2.len()) as i64);
            let all = d
                .get(key, &GetOptions::default())
                .await
                .expect("Get")
                .bytes()
                .await
                .unwrap();
            assert_eq!(all, [p1, p2].concat());
            let abort_key = "contract-tests/to_abort.bin";
            let aid = d
                .create_multipart(&Object::at(abort_key), &PutOptions::default())
                .await
                .expect("CreateMultipart 2");
            d.abort_multipart(abort_key, &aid)
                .await
                .expect("AbortMultipart");
            // docs/driver_contract.md §5: aborting an unknown or already-aborted upload MUST fail.
            expect_kind(
                d.abort_multipart(abort_key, &aid).await,
                &[Kind::SessionNotFound, Kind::MultipartInvalidState],
                "double AbortMultipart",
            );
            expect_kind(
                d.abort_multipart(abort_key, "nonexistent-upload-session").await,
                &[Kind::SessionNotFound, Kind::MultipartInvalidState],
                "unknown AbortMultipart",
            );
        }
    }

    // Contract_Presign (docs/governance.md §1.2 Behavioral Capability Rule)
    {
        let d = factory();
        let has_get = d.capabilities().has(Capability::PRESIGN_GET);
        let has_put = d.capabilities().has(Capability::PRESIGN_PUT);
        if ran("Presign", !opt.skip_presign && (has_get || has_put), &mut rep) {
            let key = "contract-tests/presign_target.txt";
            let now = chrono::Utc::now();
            let po = PresignOptions {
                expiry: Some(Duration::from_secs(300)),
                content_type: "text/plain".into(),
                ..PresignOptions::default()
            };
            if has_get {
                let u = d.presign_get(key, &po).await.expect("PresignGet");
                assert!(
                    u.url.starts_with("http://") || u.url.starts_with("https://"),
                    "invalid presign_get URL: {}",
                    u.url
                );
                assert_eq!(u.method, "GET");
                assert!(u.expires_at > now);
                assert!(u.url.contains("presign_target.txt"));
            }
            if has_put {
                let u = d.presign_put(key, &po).await.expect("PresignPut");
                assert!(
                    u.url.starts_with("http://") || u.url.starts_with("https://"),
                    "invalid presign_put URL: {}",
                    u.url
                );
                assert_eq!(u.method, "PUT");
                assert!(u.expires_at > now);
                assert!(u.url.contains("presign_target.txt"));
            }
        }
    }

    // Contract_EmptyObject
    {
        let d = factory();
        ran("EmptyObject", true, &mut rep);
        let key = "contract-tests/empty_object.txt";
        assert_eq!(
            d.put(&Object::at(key), body(""), &PutOptions::sized(0))
                .await
                .expect("Put empty")
                .size,
            0
        );
        assert_eq!(d.head(key).await.expect("Head").size, 0);
        assert!(
            d.get(key, &GetOptions::default())
                .await
                .expect("Get")
                .bytes()
                .await
                .unwrap()
                .is_empty()
        );
        d.delete(key).await.expect("Delete");
    }

    // Contract_SizeMismatch
    {
        let d = factory();
        ran("SizeMismatch", true, &mut rep);
        let o = |n: i64| PutOptions {
            size: n,
            explicit_size: true,
            ..PutOptions::default()
        };
        expect_kind(
            d.put(
                &Object::at("contract-tests/mismatch_shorter.txt"),
                body("12345"),
                &o(10),
            )
            .await,
            &[Kind::SizeMismatch],
            "shorter",
        );
        expect_kind(
            d.put(
                &Object::at("contract-tests/mismatch_longer.txt"),
                body("0123456789"),
                &o(5),
            )
            .await,
            &[Kind::SizeMismatch],
            "longer",
        );
    }

    // Contract_DeleteIdempotent
    {
        let d = factory();
        ran("DeleteIdempotent", true, &mut rep);
        d.delete("contract-tests/non_existent_idempotent_delete.txt")
            .await
            .expect("delete missing");
        let k = "contract-tests/idempotent_double_delete.txt";
        d.put(&Object::at(k), body("temp"), &PutOptions::default())
            .await
            .expect("Put");
        d.delete(k).await.expect("first delete");
        d.delete(k).await.expect("second delete");
    }

    // Contract_ConditionalRequests
    {
        let d = factory();
        if ran("ConditionalRequests", !opt.skip_conditional, &mut rep) {
            let key = "contract-tests/conditional_object.txt";
            let payload = b"conditional payload test";
            let put = d
                .put(
                    &Object::at(key),
                    body(payload.to_vec()),
                    &PutOptions::sized(payload.len()),
                )
                .await
                .expect("Put");
            let head = d.head(key).await.expect("Head");
            let etag = if head.etag.is_empty() {
                put.etag
            } else {
                head.etag.clone()
            };
            let g = GetOptions::default;
            let pf = [Kind::PreconditionFailed];
            if !etag.is_empty() {
                d.get(
                    key,
                    &GetOptions {
                        if_match: etag.clone(),
                        ..g()
                    },
                )
                .await
                .expect("If-Match same");
                expect_kind(
                    d.get(
                        key,
                        &GetOptions {
                            if_match: "\"non-matching-etag\"".into(),
                            ..g()
                        },
                    )
                    .await
                    .map(|r| r.object),
                    &pf,
                    "If-Match other",
                );
                expect_kind(
                    d.get(
                        key,
                        &GetOptions {
                            if_none_match: etag.clone(),
                            ..g()
                        },
                    )
                    .await
                    .map(|r| r.object),
                    &pf,
                    "If-None-Match same",
                );
                d.get(
                    key,
                    &GetOptions {
                        if_none_match: "\"different-etag\"".into(),
                        ..g()
                    },
                )
                .await
                .expect("If-None-Match other");
            }
            if let Some(updated) = head.updated_at {
                let future = updated + chrono::Duration::hours(1);
                expect_kind(
                    d.get(
                        key,
                        &GetOptions {
                            if_modified_since: Some(future),
                            ..g()
                        },
                    )
                    .await
                    .map(|r| r.object),
                    &pf,
                    "If-Modified-Since future",
                );
                let past = updated - chrono::Duration::hours(1);
                expect_kind(
                    d.get(
                        key,
                        &GetOptions {
                            if_unmodified_since: Some(past),
                            ..g()
                        },
                    )
                    .await
                    .map(|r| r.object),
                    &pf,
                    "If-Unmodified-Since past",
                );
            }
            let _ = d.delete(key).await;
        }
    }

    // Contract_ListDelimiter
    {
        let d = factory();
        ran("ListDelimiter", true, &mut rep);
        let prefix = format!("contract-delim-{}/", unique());
        let keys: Vec<String> = [
            "file1.txt",
            "file2.txt",
            "dirA/file3.txt",
            "dirA/file4.txt",
            "dirB/file5.txt",
        ]
        .iter()
        .map(|k| format!("{prefix}{k}"))
        .collect();
        for k in &keys {
            d.put(&Object::at(k), body("delim data"), &PutOptions::default())
                .await
                .expect("Put");
        }
        let res = d
            .list(&ListOptions {
                prefix: prefix.clone(),
                delimiter: "/".into(),
                ..ListOptions::default()
            })
            .await
            .expect("List");
        assert_eq!(res.objects.len(), 2, "objects");
        let mut cps = res.common_prefixes.clone();
        cps.sort();
        assert_eq!(cps, [format!("{prefix}dirA/"), format!("{prefix}dirB/")]);
        for k in &keys {
            let _ = d.delete(k).await;
        }
    }

    rep
}
