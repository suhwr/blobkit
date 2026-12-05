//! In-memory driver (`provider/memory/driver.go`). For tests and as the reference
//! implementation the other drivers are compared against.
//!
//! Difference from Go, on purpose: `list` with a cursor at or past the last key returns an empty
//! page. Go leaves `startIndex = 0` there and starts over from the first key.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};

use async_trait::async_trait;
use chrono::Utc;
use sha2::{Digest, Sha256};
use tokio::io::AsyncReadExt;
use tokio::sync::RwLock;

use crate::driver::Driver;
use crate::error::{Error, Kind, Result};
use crate::key::{escape_url_path, validate_key};
use crate::object::{
    Body, Capability, CompletedPart, GetOptions, LifecycleState, ListOptions, ListResult, Object,
    ObjectReader, PresignOptions, PresignedUrl, PutOptions, body,
};
use crate::preconditions::check_preconditions;
use crate::size_reader::read_payload;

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
    key: String,
    obj: Object,
    parts: BTreeMap<i32, Vec<u8>>,
}

#[derive(Default)]
struct State {
    items: HashMap<String, Item>,
    sessions: HashMap<String, Session>,
}

/// Go `memory.Driver`.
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
    format!("\"{}\"", hex::encode(&h[..16]))
}

/// Go `parseRange` for `bytes=a-b`, `bytes=a-`, `bytes=-n`; other units return everything.
pub fn parse_range(header: &str, data: &[u8]) -> Result<Vec<u8>> {
    let total = data.len() as i64;
    let Some(spec) = header.strip_prefix("bytes=") else {
        return Ok(data.to_vec());
    };
    let parts: Vec<&str> = spec.split('-').collect();
    let [a, b] = parts.as_slice() else {
        return Err(Error::new(
            Kind::Other,
            format!("invalid range header: {header}"),
        ));
    };
    let num = |s: &str| {
        s.parse::<i64>()
            .map_err(|e| Error::new(Kind::Other, format!("strconv.ParseInt: parsing {s:?}: {e}")))
    };
    let (start, mut end) = if a.is_empty() {
        let suffix = num(b)?;
        ((total - suffix).max(0), total - 1)
    } else {
        let start = num(a)?;
        let end = if b.is_empty() { total - 1 } else { num(b)? };
        (start, end)
    };
    if start < 0 || start > end || start >= total {
        return Err(Kind::PreconditionFailed.into());
    }
    if end >= total {
        end = total - 1;
    }
    let (s, e) = (
        usize::try_from(start).unwrap_or(0),
        usize::try_from(end).unwrap_or(0),
    );
    Ok(data[s..=e].to_vec())
}

impl MemoryDriver {
    /// Defaults: name `memory`, bucket `test-bucket`.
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

    fn check(&self, op: &str, key: &str) -> Result<()> {
        validate_key(key).map_err(|k| self.err(op, key, k))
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
        self.check("put", &obj.key)?;
        let data = read_payload(b, opts)
            .await
            .map_err(|e| self.err("put", &obj.key, e))?;
        let hash = hex::encode(Sha256::digest(&data));
        let now = Utc::now();
        let mut stored = obj.clone();
        stored.bucket.clone_from(&self.bucket);
        stored.size = data.len() as i64;
        stored.etag = format!("\"{}\"", &hash[..32]);
        // Go `resolveMetadata`: options win over the object's own metadata.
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
        self.state.write().await.items.insert(
            stored.key.clone(),
            Item {
                obj: stored.clone(),
                data,
            },
        );
        Ok(stored)
    }

    async fn get(&self, key: &str, opts: &GetOptions) -> Result<ObjectReader> {
        self.check("get", key)?;
        let st = self.state.read().await;
        let item = st
            .items
            .get(key)
            .ok_or_else(|| self.err("get", key, Kind::ObjectNotFound))?;
        check_preconditions(&item.obj.etag, item.obj.updated_at, opts)
            .map_err(|k| self.err("get", key, k))?;
        let mut obj = item.obj.clone();
        let data = if opts.range.is_empty() {
            item.data.clone()
        } else {
            let d =
                parse_range(&opts.range, &item.data).map_err(|e| self.err("get_range", key, e))?;
            obj.size = d.len() as i64;
            d
        };
        Ok(ObjectReader {
            object: obj,
            body: body(data),
        })
    }

    async fn head(&self, key: &str) -> Result<Object> {
        self.check("head", key)?;
        let st = self.state.read().await;
        st.items
            .get(key)
            .map(|i| i.obj.clone())
            .ok_or_else(|| self.err("head", key, Kind::ObjectNotFound))
    }

    async fn delete(&self, key: &str) -> Result<()> {
        self.check("delete", key)?;
        self.state.write().await.items.remove(key);
        Ok(())
    }

    async fn delete_batch(&self, keys: &[String]) -> Result<Vec<String>> {
        for k in keys {
            validate_key(k).map_err(Error::from)?;
        }
        let mut st = self.state.write().await;
        for k in keys {
            st.items.remove(k);
        }
        Ok(keys.to_vec())
    }

    async fn copy(&self, src: &str, dst: &str) -> Result<()> {
        self.check("copy", src)?;
        self.check("copy", dst)?;
        if src == dst {
            return self.head(src).await.map(|_| ());
        }
        let mut st = self.state.write().await;
        let item = st
            .items
            .get(src)
            .ok_or_else(|| self.err("copy", src, Kind::ObjectNotFound))?;
        let mut obj = item.obj.clone();
        obj.key = dst.to_owned();
        obj.updated_at = Some(Utc::now());
        let data = item.data.clone();
        st.items.insert(dst.to_owned(), Item { obj, data });
        Ok(())
    }

    async fn list(&self, opts: &ListOptions) -> Result<ListResult> {
        let st = self.state.read().await;
        let mut keys = Vec::new();
        let mut prefixes = BTreeSet::new();
        for k in st.items.keys() {
            let Some(sub) = k.strip_prefix(&opts.prefix) else {
                continue;
            };
            if !opts.delimiter.is_empty()
                && let Some(i) = sub.find(&opts.delimiter)
            {
                prefixes.insert(format!(
                    "{}{}",
                    opts.prefix,
                    &sub[..i + opts.delimiter.len()]
                ));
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
        for k in &keys[start..] {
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
        self.check("resolve_url", key)?;
        let k = escape_url_path(key);
        Ok(if self.public_base_url.is_empty() {
            format!("mem://{}/{k}", self.bucket)
        } else {
            format!("{}/{k}", self.public_base_url)
        })
    }

    async fn create_multipart(&self, obj: &Object, _opts: &PutOptions) -> Result<String> {
        self.check("create_multipart", &obj.key)?;
        let n = self.seq.fetch_add(1, Ordering::Relaxed);
        let id = format!(
            "mem-upload-{}-{n}",
            Utc::now().timestamp_nanos_opt().unwrap_or(0)
        );
        self.state.write().await.sessions.insert(
            id.clone(),
            Session {
                key: obj.key.clone(),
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
        mut b: Body,
        size: i64,
    ) -> Result<String> {
        self.check("upload_part", key)?;
        if upload_id.is_empty() {
            return Err(self.err("upload_part", key, Kind::InvalidId));
        }
        if part_number <= 0 {
            return Err(self.err(
                "upload_part",
                key,
                Error::new(Kind::Other, "part number must be >= 1"),
            ));
        }
        if size < 0 {
            return Err(self.err("upload_part", key, Kind::SizeMismatch));
        }
        let mut data = Vec::new();
        b.read_to_end(&mut data)
            .await
            .map_err(|e| self.err("upload_part", key, e))?;
        if data.len() as i64 != size {
            return Err(self.err("upload_part", key, Kind::SizeMismatch));
        }
        let etag = part_etag(&data);
        let mut st = self.state.write().await;
        match st.sessions.get_mut(upload_id) {
            Some(s) if s.key == key => {
                s.parts.insert(part_number, data);
                Ok(etag)
            }
            _ => Err(self.err("upload_part", key, Kind::SessionNotFound)),
        }
    }

    async fn complete_multipart(
        &self,
        obj: &Object,
        upload_id: &str,
        parts: &[CompletedPart],
    ) -> Result<Object> {
        let op = "complete_multipart";
        self.check(op, &obj.key)?;
        if upload_id.is_empty() {
            return Err(self.err(op, &obj.key, Kind::InvalidId));
        }
        let mut nums: Vec<i32> = parts.iter().map(|p| p.part_number).collect();
        nums.sort_unstable();
        if nums.is_empty() || nums[0] <= 0 || nums.windows(2).any(|w| w[0] == w[1]) {
            return Err(self.err(op, &obj.key, Kind::MultipartInvalidState));
        }
        let mut st = self.state.write().await;
        let session = match st.sessions.get(upload_id) {
            Some(s) if s.key == obj.key => s,
            _ => return Err(self.err(op, &obj.key, Kind::SessionNotFound)),
        };
        let mut data = Vec::new();
        for n in &nums {
            let p = session.parts.get(n).ok_or_else(|| {
                self.err(
                    op,
                    &obj.key,
                    Error::new(Kind::Other, format!("part {n} missing")),
                )
            })?;
            data.extend_from_slice(p);
        }
        let hash = hex::encode(Sha256::digest(&data));
        let now = Utc::now();
        let mut stored = session.obj.clone();
        stored.bucket.clone_from(&self.bucket);
        stored.size = data.len() as i64;
        stored.etag = format!("\"{}-{}\"", &hash[..16], nums.len());
        stored.checksum_sha256 = hash;
        stored.updated_at = Some(now);
        stored.created_at.get_or_insert(now);
        stored.provider.clone_from(&self.name);
        st.items.insert(
            stored.key.clone(),
            Item {
                obj: stored.clone(),
                data,
            },
        );
        st.sessions.remove(upload_id);
        Ok(stored)
    }

    async fn abort_multipart(&self, key: &str, upload_id: &str) -> Result<()> {
        self.check("abort_multipart", key)?;
        if upload_id.is_empty() {
            return Ok(());
        }
        let mut st = self.state.write().await;
        if st.sessions.get(upload_id).is_some_and(|s| s.key == key) {
            st.sessions.remove(upload_id);
        }
        Ok(())
    }

    async fn list_parts(&self, key: &str, upload_id: &str) -> Result<Vec<CompletedPart>> {
        self.check("list_parts", key)?;
        if upload_id.is_empty() {
            return Err(self.err("list_parts", key, Kind::InvalidId));
        }
        let st = self.state.read().await;
        match st.sessions.get(upload_id) {
            Some(s) if s.key == key => Ok(s
                .parts
                .iter()
                .map(|(n, d)| CompletedPart {
                    part_number: *n,
                    etag: part_etag(d),
                    size: d.len() as i64,
                })
                .collect()),
            _ => Err(self.err("list_parts", key, Kind::SessionNotFound)),
        }
    }

    async fn close(&self) -> Result<()> {
        *self.state.write().await = State::default();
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
            m.put(&Object::at(k), body("x"), &PutOptions::default())
                .await
                .unwrap();
        }
        let p1 = m
            .list(&ListOptions {
                limit: 2,
                ..ListOptions::default()
            })
            .await
            .unwrap();
        assert!(p1.is_truncated);
        assert_eq!(p1.next_cursor, "b");
        let p2 = m
            .list(&ListOptions {
                limit: 2,
                cursor: p1.next_cursor,
                ..ListOptions::default()
            })
            .await
            .unwrap();
        assert_eq!(
            p2.objects
                .iter()
                .map(|o| o.key.as_str())
                .collect::<Vec<_>>(),
            ["c"]
        );
        assert!(!p2.is_truncated);
        let p3 = m
            .list(&ListOptions {
                cursor: "c".into(),
                ..ListOptions::default()
            })
            .await
            .unwrap();
        assert!(p3.objects.is_empty(), "Go would restart from \"a\" here");
        assert_eq!(
            m.resolve_url("a b/ü").unwrap(),
            "mem://test-bucket/a%20b/%C3%BC"
        );
    }
}
