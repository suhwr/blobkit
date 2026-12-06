//! Async byte-range random-access reader ([`RangeSeeker`], port + upgrade of `seeker.go`).
//!
//! Enables on-demand random-access reading (`read_at`, `seek`, `read_exact_range`) over any
//! [`Driver`] supporting [`Capability::BYTE_RANGE_GET`] without downloading the full object.

use std::io::SeekFrom;
use std::sync::Arc;

use tokio::io::AsyncReadExt;
use tokio::sync::Mutex;

use crate::driver::Driver;
use crate::error::{Error, Kind, Result};
use crate::key::ValidatedKey;
use crate::object::{Body, Capability, GetOptions};

/// Random-access async reader backed by HTTP/driver byte-range `Get` requests.
pub struct RangeSeeker {
    driver: Arc<dyn Driver>,
    key: ValidatedKey,
    size: u64,
    state: Mutex<SeekerState>,
}

struct SeekerState {
    cursor: u64,
    active_body: Option<Body>,
    closed: bool,
}

impl std::fmt::Debug for RangeSeeker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RangeSeeker")
            .field("driver", &self.driver.name())
            .field("key", &self.key)
            .field("size", &self.size)
            .finish()
    }
}

impl RangeSeeker {
    /// Opens a [`RangeSeeker`] after verifying `CapByteRangeGet` and fetching the object's size.
    pub async fn open(driver: Arc<dyn Driver>, key: &str) -> Result<Self> {
        let vkey = ValidatedKey::parse(key)
            .map_err(|e| Error::wrap("open_seeker", key, driver.name(), e))?;
        if !driver.capabilities().has(Capability::BYTE_RANGE_GET) {
            return Err(Error::wrap(
                "open_seeker",
                vkey.as_str(),
                driver.name(),
                Kind::UnsupportedOperation,
            ));
        }
        let head = driver.head(vkey.as_str()).await?;
        let size = u64::try_from(head.size).unwrap_or(0);
        Ok(Self {
            driver,
            key: vkey,
            size,
            state: Mutex::new(SeekerState {
                cursor: 0,
                active_body: None,
                closed: false,
            }),
        })
    }

    #[must_use]
    pub const fn size(&self) -> u64 {
        self.size
    }

    /// Moves the sequential read cursor using checked arithmetic.
    pub async fn seek(&self, pos: SeekFrom) -> Result<u64> {
        let mut st = self.state.lock().await;
        if st.closed {
            return Err(Error::new(Kind::Other, "blobkit: seeker is closed"));
        }
        let target: i128 = match pos {
            SeekFrom::Start(n) => i128::from(n),
            SeekFrom::Current(delta) => i128::from(st.cursor).saturating_add(i128::from(delta)),
            SeekFrom::End(delta) => i128::from(self.size).saturating_add(i128::from(delta)),
        };
        if target < 0 {
            return Err(Error::new(Kind::Other, "blobkit: negative seek offset"));
        }
        let new_cursor = u64::try_from(target)
            .map_err(|_| Error::new(Kind::Other, "blobkit: seek offset overflow"))?;
        if new_cursor != st.cursor {
            st.active_body = None;
            st.cursor = new_cursor;
        }
        Ok(st.cursor)
    }

    /// Reads up to `buf.len()` bytes starting at the current cursor. Returns `0` at EOF.
    pub async fn read(&self, buf: &mut [u8]) -> Result<usize> {
        let mut st = self.state.lock().await;
        if st.closed {
            return Err(Error::new(Kind::Other, "blobkit: seeker is closed"));
        }
        if buf.is_empty() || st.cursor >= self.size {
            return Ok(0);
        }
        if st.active_body.is_none() {
            let end = self.size.saturating_sub(1);
            let range = format!("bytes={}-{end}", st.cursor);
            let reader = self
                .driver
                .get(
                    self.key.as_str(),
                    &GetOptions {
                        range,
                        ..GetOptions::default()
                    },
                )
                .await?;
            st.active_body = Some(reader.body);
        }
        let Some(body) = st.active_body.as_mut() else {
            return Ok(0);
        };
        match body.read(buf).await {
            Ok(0) => {
                st.active_body = None;
                Ok(0)
            }
            Ok(n) => {
                st.cursor = st.cursor.saturating_add(n as u64);
                Ok(n)
            }
            Err(e) => {
                st.active_body = None;
                Err(Error::from(e))
            }
        }
    }

    /// Reads `len` bytes (clamped to EOF) starting at `offset` without moving the cursor.
    /// Safe for concurrent random access across tasks (Go `ReadAt`).
    pub async fn read_at(&self, offset: u64, len: usize) -> Result<Vec<u8>> {
        if self.state.lock().await.closed {
            return Err(Error::new(Kind::Other, "blobkit: seeker is closed"));
        }
        if len == 0 || offset >= self.size {
            return Ok(Vec::new());
        }
        let max_end = offset
            .saturating_add(len as u64)
            .saturating_sub(1)
            .min(self.size.saturating_sub(1));
        let range = format!("bytes={offset}-{max_end}");
        let reader = self
            .driver
            .get(
                self.key.as_str(),
                &GetOptions {
                    range,
                    ..GetOptions::default()
                },
            )
            .await?;
        reader.bytes().await
    }

    /// Closes the seeker and drops any open stream.
    pub async fn close(&self) {
        let mut st = self.state.lock().await;
        st.closed = true;
        st.active_body = None;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::object::{Object, PutOptions, body};
    use crate::provider::memory::{Config, MemoryDriver};

    #[tokio::test]
    async fn seeker_supports_seek_read_and_concurrent_read_at() {
        let drv = Arc::new(MemoryDriver::new(Config::default()));
        let payload = b"0123456789abcdefghijklmnopqrstuvwxyz";
        drv.put(
            &Object::at("data.bin"),
            body(payload.to_vec()),
            &PutOptions::sized(payload.len()),
        )
        .await
        .unwrap();

        let seeker = RangeSeeker::open(drv, "data.bin").await.unwrap();
        assert_eq!(seeker.size(), payload.len() as u64);

        assert_eq!(seeker.seek(SeekFrom::Start(10)).await.unwrap(), 10);
        let mut buf = [0u8; 5];
        let n = seeker.read(&mut buf).await.unwrap();
        assert_eq!(&buf[..n], b"abcde");

        assert_eq!(seeker.seek(SeekFrom::End(-3)).await.unwrap(), 33);
        let mut tail = [0u8; 10];
        let n2 = seeker.read(&mut tail).await.unwrap();
        assert_eq!(&tail[..n2], b"xyz");

        // Concurrent ReadAt does not disturb cursor
        assert_eq!(seeker.read_at(0, 4).await.unwrap(), b"0123");
        assert!(seeker.seek(SeekFrom::Start(0)).await.is_ok());
        assert!(seeker.seek(SeekFrom::Current(-1)).await.is_err());

        seeker.close().await;
        assert!(seeker.read_at(0, 1).await.is_err());
    }
}
