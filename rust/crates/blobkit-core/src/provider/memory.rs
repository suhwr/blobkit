//! In-memory storage driver (`provider/memory/driver.go`).
//!
//! Upgraded for Rust safety:
//! - Enforces [`ValidatedKey`], [`PartNumber`], and [`ByteRange`] at every boundary.
//! - Uses [`SizeReader`] in `upload_part` so oversized streams abort immediately without
//!   unbounded buffering.
//! - Short critical sections with `parking_lot::RwLock` (never held across `.await`).
//! - Deterministic pagination: cursor at or past the last key returns an empty page.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};

use async_trait::async_trait;
use chrono::Utc;
use parking_lot::RwLock;
use sha2::{Digest, Sha256};
use tokio::io::AsyncReadExt;

use crate::driver::{BatchDeleteOutcome, Driver};
use crate::error::{Error, Kind, Result};
use crate::key::ValidatedKey;
use crate::object::{
    Body, Capability, CompletedPart, GetOptions, LifecycleState, ListOptions, ListResult, Object,
    ObjectReader, PresignOptions, PresignedUrl, PutOptions, body,
};
use crate::preconditions::check_preconditions;
use crate::size_reader::{SizeReader, read_payload};
use crate::types::{ByteRange, PartNumber};

/// Go `memory.Config`.
#[derive(Debug, Clone, Default)]
pub struct Config {
    pub name: String,
    pub bucket: String,
    pub public_base_url: String,
}

struct Item {
    obj: Object,
    data: Vec<u8>,
}

struct Session {
    key: ValidatedKey,
    obj: Object,
    parts: BTreeMap<PartNumber, Vec<u8>>,
}

#[derive(Default)]
struct State {
    items: HashMap<String, Item>,
    sessions: HashMap<String, Session>,
}

/// Thread-safe, zero-unsafe, panic-free in-memory [`Driver`].
pub struct MemoryDriver {
    name: String,
    bucket: String,
    public_base_url: String,
    state: RwLock<State>,
    seq: AtomicU64,
}

impl std::fmt::Debug for MemoryDriver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MemoryDriver")
            .field("name", &self.name)
            .field("bucket", &self.bucket)
            .finish_non_exhaustive()
    }
}

/// Part ETag: `"<hex(sha256[:16])>"`.
fn part_etag(data: &[u8]) -> String {
    let h = Sha256::digest(data);
    let prefix = h.get(..16).unwrap_or(h.as_ref());
    format!("\"{}\"", hex::encode(prefix))
}

/// Slices `data` according to an HTTP `Range` header (`bytes=a-b`, `bytes=a-`, `bytes=-n`).
pub fn parse_range(header: &str, data: &[u8]) -> Result<Vec<u8>> {
    let total = u64::try_from(data.len()).unwrap_or(u64::MAX);
    let Some(range) = ByteRange::parse(header, total)? else {
        return Ok(data.to_vec());
    };
    let start = usize::try_from(range.start)
        .map_err(|_| Error::from(Kind::PreconditionFailed))?;
    let end = usize::try_from(range.end)
        .map_err(|_| Error::from(Kind::PreconditionFailed))?;
    let slice = data
        .get(start..=end)
        .ok_or_else(|| Error::from(Kind::PreconditionFailed))?;
    Ok(slice.to_vec())
}

impl MemoryDriver {
    /// Defaults: name `memory`, bucket `test-bucket`.
    #[must_use]
    pub fn new(cfg: Config) -> Self {
        Self {
            name: if cfg.name.is_empty() {
                "memory".into()
            } else {
                cfg.name
            },
            bucket: if cfg.bucket.is_empty() {
                "test-bucket".into()
            } else {
                cfg.bucket
            },
            public_base_url: cfg.public_base_url.trim_end_matches('/').to_owned(),
            state: RwLock::new(State::default()),
            seq: AtomicU64::new(0),
        }
    }

    fn err(&self, op: &str, key: &str, e: impl Into<Error>) -> Error {
        Error::wrap(op, key, &self.name, e)
    }

    fn validate(&self, op: &str, key: &str) -> Result<ValidatedKey> {
        ValidatedKey::parse(key).map_err(|e| self.err(op, key, e))
    }
}

#[async_trait]
impl Driver for MemoryDriver {
    fn name(&self) -> &str {
        &self.name
    }

    fn capabilities(&self) -> Capability {
        Capability::DIRECT_PUT
            | Capability::BATCH_DELETE
            | Capability::BYTE_RANGE_GET
            | Capability::COPY
            | Capability::MULTIPART_SESSION
    }

    async fn put(&self, obj: &Object, b: Body, opts: &PutOptions) -> Result<Object> {
        let key = self.validate("put", &obj.key)?;
        let data = read_payload(b, opts)
            .await
            .map_err(|e| self.err("put", key.as_str(), e))?;
        let hash = hex::encode(Sha256::digest(&data));
        let now = Utc::now();
        let mut stored = obj.clone();
        stored.bucket.clone_from(&self.bucket);
        stored.size = i64::try_from(data.len()).unwrap_or(i64::MAX);
        let etag_prefix = hash.get(..32).unwrap_or(hash.as_str());
        stored.etag = format!("\"{etag_prefix}\"");
        stored.metadata = if opts.metadata.is_empty() {
            obj.metadata.clone()
        } else {
            opts.metadata.clone()
        };
        stored.checksum_sha256 = hash;
        stored.updated_at = Some(now);
        stored.created_at.get_or_insert(now);
        stored.status = LifecycleState::Committed;
        stored.provider.clone_from(&self.name);
        self.state.write().items.insert(
            key.into_inner(),
            Item {
                obj: stored.clone(),
                data,
            },
        );
        Ok(stored)
    }

    async fn get(&self, key: &str, opts: &GetOptions) -> Result<ObjectReader> {
        let vkey = self.validate("get", key)?;
        let st = self.state.read();
        let item = st
            .items
            .get(vkey.as_str())
            .ok_or_else(|| self.err("get", vkey.as_str(), Kind::ObjectNotFound))?;
        check_preconditions(&item.obj.etag, item.obj.updated_at, opts)
            .map_err(|k| self.err("get", vkey.as_str(), k))?;
        let mut obj = item.obj.clone();
        let data = if opts.range.is_empty() {
            item.data.clone()
        } else {
            let d = parse_range(&opts.range, &item.data)
                .map_err(|e| self.err("get_range", vkey.as_str(), e))?;
            obj.size = i64::try_from(d.len()).unwrap_or(i64::MAX);
            d
        };
        Ok(ObjectReader {
            object: obj,
            body: body(data),
        })
    }

    async fn head(&self, key: &str) -> Result<Object> {
        let vkey = self.validate("head", key)?;
        let st = self.state.read();
        st.items
            .get(vkey.as_str())
            .map(|i| i.obj.clone())
            .ok_or_else(|| self.err("head", vkey.as_str(), Kind::ObjectNotFound))
    }

    async fn delete(&self, key: &str) -> Result<()> {
        let vkey = self.validate("delete", key)?;
        self.state.write().items.remove(vkey.as_str());
        Ok(())
    }

    async fn delete_batch(&self, keys: &[String]) -> BatchDeleteOutcome {
        let mut deleted = Vec::with_capacity(keys.len());
        let mut errors = Vec::new();
        let mut first_kind: Option<Kind> = None;
        let mut st = self.state.write();
        for k in keys {
            match self.validate("delete_batch", k) {
                Ok(vk) => {
                    st.items.remove(vk.as_str());
                    deleted.push(vk.into_inner());
                }
                Err(e) => {
                    if first_kind.is_none() {
                        first_kind = Some(e.kind);
                    }
                    errors.push(format!("{k}: {e}"));
                }
            }
        }
        let error = if errors.is_empty() {
            None
        } else {
            Some(Error::new(
                first_kind.unwrap_or(Kind::InvalidKey),
                errors.join("; "),
            ))
        };
        BatchDeleteOutcome::partial(deleted, error)
    }

    async fn copy(&self, src: &str, dst: &str) -> Result<()> {
        let vsrc = self.validate("copy", src)?;
        let vdst = self.validate("copy", dst)?;
        if vsrc == vdst {
            return self.head(vsrc.as_str()).await.map(|_| ());
        }
        let mut st = self.state.write();
        let item = st
            .items
            .get(vsrc.as_str())
            .ok_or_else(|| self.err("copy", vsrc.as_str(), Kind::ObjectNotFound))?;
        let mut obj = item.obj.clone();
        obj.key = vdst.as_str().to_owned();
        obj.updated_at = Some(Utc::now());
        let data = item.data.clone();
        st.items.insert(vdst.into_inner(), Item { obj, data });
        Ok(())
    }

    async fn list(&self, opts: &ListOptions) -> Result<ListResult> {
        let st = self.state.read();
        let mut keys = Vec::new();
        let mut prefixes = BTreeSet::new();
        for k in st.items.keys() {
            let Some(sub) = k.strip_prefix(&opts.prefix) else {
                continue;
            };
            if !opts.delimiter.is_empty()
                && let Some(i) = sub.find(&opts.delimiter)
                && let Some(end) = i.checked_add(opts.delimiter.len())
                && let Some(prefix_part) = sub.get(..end)
            {
                prefixes.insert(format!("{}{prefix_part}", opts.prefix));
                continue;
            }
            keys.push(k.clone());
        }
        keys.sort();
        let start = if opts.cursor.is_empty() {
            0
        } else {
            keys.partition_point(|k| k.as_str() <= opts.cursor.as_str())
        };
        let limit = if opts.limit == 0 || opts.limit > 1000 {
            1000
        } else {
            opts.limit
        };
        let mut res = ListResult {
            common_prefixes: prefixes.into_iter().collect(),
            ..ListResult::default()
        };
        for k in keys.get(start..).unwrap_or(&[]) {
            if res.objects.len() >= limit {
                res.is_truncated = true;
                res.next_cursor = res
                    .objects
                    .last()
                    .map(|o| o.key.clone())
                    .unwrap_or_default();
                break;
            }
            if let Some(i) = st.items.get(k) {
                res.objects.push(i.obj.clone());
            }
        }
        Ok(res)
    }

    async fn presign_get(&self, _key: &str, _opts: &PresignOptions) -> Result<PresignedUrl> {
        Err(Kind::UnsupportedOperation.into())
    }

    async fn presign_put(&self, _key: &str, _opts: &PresignOptions) -> Result<PresignedUrl> {
        Err(Kind::UnsupportedOperation.into())
    }

    fn resolve_url(&self, key: &str) -> Result<String> {
        let vkey = self.validate("resolve_url", key)?;
        let k = vkey.escape_url_path();
        Ok(if self.public_base_url.is_empty() {
            format!("mem://{}/{k}", self.bucket)
        } else {
            format!("{}/{k}", self.public_base_url)
        })
    }

    async fn create_multipart(&self, obj: &Object, _opts: &PutOptions) -> Result<String> {
        let vkey = self.validate("create_multipart", &obj.key)?;
        let n = self.seq.fetch_add(1, Ordering::Relaxed);
        let id = format!(
            "mem-upload-{}-{n}",
            Utc::now().timestamp_nanos_opt().unwrap_or(0)
        );
        self.state.write().sessions.insert(
            id.clone(),
            Session {
                key: vkey,
                obj: obj.clone(),
                parts: BTreeMap::new(),
            },
        );
        Ok(id)
    }

    async fn upload_part(
        &self,
        key: &str,
        upload_id: &str,
        part_number: i32,
        b: Body,
        size: i64,
    ) -> Result<String> {
        let vkey = self.validate("upload_part", key)?;
        if upload_id.is_empty() {
            return Err(self.err("upload_part", vkey.as_str(), Kind::InvalidId));
        }
        let pnum = PartNumber::from_i32(part_number)
            .map_err(|_| self.err("upload_part", vkey.as_str(), Error::new(Kind::Other, "part number must be >= 1")))?;
        let exact = u64::try_from(size)
            .map_err(|_| self.err("upload_part", vkey.as_str(), Kind::SizeMismatch))?;
        let mut reader = SizeReader::new(b, Some(exact));
        let mut data = Vec::new();
        reader
            .read_to_end(&mut data)
            .await
            .map_err(|e| self.err("upload_part", vkey.as_str(), e))?;
        let etag = part_etag(&data);
        let mut st = self.state.write();
        match st.sessions.get_mut(upload_id) {
            Some(s) if s.key == vkey => {
                s.parts.insert(pnum, data);
                Ok(etag)
            }
            _ => Err(self.err("upload_part", vkey.as_str(), Kind::SessionNotFound)),
        }
    }

    async fn complete_multipart(
        &self,
        obj: &Object,
        upload_id: &str,
        parts: &[CompletedPart],
    ) -> Result<Object> {
        let op = "complete_multipart";
        let vkey = self.validate(op, &obj.key)?;
        if upload_id.is_empty() {
            return Err(self.err(op, vkey.as_str(), Kind::InvalidId));
        }
        if parts.is_empty() {
            return Err(self.err(op, vkey.as_str(), Kind::MultipartInvalidState));
        }
        let mut nums = Vec::with_capacity(parts.len());
        for p in parts {
            let pn = PartNumber::from_i32(p.part_number)
                .map_err(|_| self.err(op, vkey.as_str(), Kind::MultipartInvalidState))?;
            nums.push(pn);
        }
        nums.sort_unstable();
        if nums.windows(2).any(|w| w.first() == w.get(1)) {
            return Err(self.err(op, vkey.as_str(), Kind::MultipartInvalidState));
        }
        let mut st = self.state.write();
        let session = match st.sessions.get(upload_id) {
            Some(s) if s.key == vkey => s,
            _ => return Err(self.err(op, vkey.as_str(), Kind::SessionNotFound)),
        };
        let mut data = Vec::new();
        for n in &nums {
            let p = session.parts.get(n).ok_or_else(|| {
                self.err(
                    op,
                    vkey.as_str(),
                    Error::new(Kind::Other, format!("part {} missing", n.get())),
                )
            })?;
            data.extend_from_slice(p);
        }
        let hash = hex::encode(Sha256::digest(&data));
        let now = Utc::now();
        let mut stored = session.obj.clone();
        stored.bucket.clone_from(&self.bucket);
        stored.size = i64::try_from(data.len()).unwrap_or(i64::MAX);
        let etag_prefix = hash.get(..16).unwrap_or(hash.as_str());
        stored.etag = format!("\"{etag_prefix}-{}\"", nums.len());
        stored.checksum_sha256 = hash;
        stored.updated_at = Some(now);
        stored.created_at.get_or_insert(now);
        stored.status = LifecycleState::Committed;
        stored.provider.clone_from(&self.name);
        st.items.insert(
            vkey.into_inner(),
            Item {
                obj: stored.clone(),
                data,
            },
        );
        st.sessions.remove(upload_id);
        Ok(stored)
    }

    async fn abort_multipart(&self, key: &str, upload_id: &str) -> Result<()> {
        let vkey = self.validate("abort_multipart", key)?;
        if upload_id.is_empty() {
            return Err(self.err("abort_multipart", vkey.as_str(), Kind::SessionNotFound));
        }
        let mut st = self.state.write();
        if st.sessions.get(upload_id).is_some_and(|s| s.key == vkey) {
            st.sessions.remove(upload_id);
            Ok(())
        } else {
            Err(self.err("abort_multipart", vkey.as_str(), Kind::SessionNotFound))
        }
    }

    async fn list_parts(&self, key: &str, upload_id: &str) -> Result<Vec<CompletedPart>> {
        let vkey = self.validate("list_parts", key)?;
        if upload_id.is_empty() {
            return Err(self.err("list_parts", vkey.as_str(), Kind::InvalidId));
        }
        let st = self.state.read();
        match st.sessions.get(upload_id) {
            Some(s) if s.key == vkey => Ok(s
                .parts
                .iter()
                .map(|(n, d)| CompletedPart {
                    part_number: n.as_i32(),
                    etag: part_etag(d),
                    size: i64::try_from(d.len()).unwrap_or(i64::MAX),
                })
                .collect()),
            _ => Err(self.err("list_parts", vkey.as_str(), Kind::SessionNotFound)),
        }
    }

    async fn close(&self) -> Result<()> {
        *self.state.write() = State::default();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ranges_like_go() {
        let d = b"abcdefghij";
        assert_eq!(parse_range("bytes=2-4", d).unwrap(), b"cde");
        assert_eq!(parse_range("bytes=7-", d).unwrap(), b"hij");
        assert_eq!(parse_range("bytes=-3", d).unwrap(), b"hij");
        assert_eq!(parse_range("bytes=-30", d).unwrap(), d);
        assert_eq!(parse_range("bytes=8-100", d).unwrap(), b"ij");
        assert_eq!(parse_range("items=0-1", d).unwrap(), d);
        assert_eq!(
            parse_range("bytes=10-12", d).unwrap_err().kind,
            Kind::PreconditionFailed
        );
        assert_eq!(
            parse_range("bytes=5-2", d).unwrap_err().kind,
            Kind::PreconditionFailed
        );
        assert_eq!(parse_range("bytes=1-2-3", d).unwrap_err().kind, Kind::Other);
    }

    #[tokio::test]
    async fn cursor_past_end_is_empty_and_pages_resume() {
        let m = MemoryDriver::new(Config::default());
        for k in ["a", "b", "c"] {
            m.put(&Object::at(k), body(k), &PutOptions::sized(1))
                .await
                .unwrap();
        }
        let p = m
            .list(&ListOptions {
                cursor: "z".into(),
                limit: 10,
                ..ListOptions::default()
            })
            .await
            .unwrap();
        assert!(p.objects.is_empty());
        assert!(!p.is_truncated);
        let p2 = m
            .list(&ListOptions {
                cursor: "b".into(),
                limit: 10,
                ..ListOptions::default()
            })
            .await
            .unwrap();
        assert_eq!(
            p2.objects.iter().map(|o| o.key.as_str()).collect::<Vec<_>>(),
            ["c"]
        );

        let m = MemoryDriver::new(Config {
            public_base_url: "https://cdn.example.com/".into(),
            ..Config::default()
        });
        assert_eq!(
            m.resolve_url("a b/ü").unwrap(),
            "https://cdn.example.com/a%20b/%C3%BC"
        );
    }
}
