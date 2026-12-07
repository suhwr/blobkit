//! Modular high-level [`Client`] orchestrator (re-architected from Go `blobkit.go`).
//!
//! Decomposed into focused submodules:
//! - [`put`]: 2-phase commit (`Pending` -> `InspectingBody` -> `driver.put` -> `Committed`) with rollback.
//! - [`get`]: epoch-fenced cache + cancellation-safe singleflight `head`, `get`, `list`, metadata updates.
//! - [`delete`]: governance-checked soft/hard/permanent delete, partial-failure batch delete, copy/move.
//! - [`multipart`]: resumable multipart upload sessions serialized via auto-evicting [`KeyedMutex`].
//! - [`reconcile`]: bounded-concurrency keyset reconciliation auditing ghosts, orphans, and size mismatches.

pub mod delete;
pub mod get;
pub mod multipart;
pub mod put;
pub mod reconcile;

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;
use std::time::Duration;

use parking_lot::RwLock;

use crate::cache::{Cache, EpochFencedCache};
use crate::driver::Driver;
use crate::error::{Error, Kind, Result};
use crate::keyed_mutex::KeyedMutex;
use crate::keygen::{KeyGenerator, UuidV7Generator};
use crate::object::{Object, Visibility};
use crate::observer::{NoopObserver, Observer};
use crate::policy::Policy;
use crate::registry::{MetadataStore, Record, UploadSession};
use crate::router::{FixedRouter, Router};
use crate::singleflight::Singleflight;
use crate::url::UrlResolver;

pub use delete::BatchDeleteOutcome;
pub use reconcile::ReconciliationReport;

/// Default positive metadata cache TTL (5 minutes).
pub const DEFAULT_CACHE_TTL: Duration = Duration::from_secs(300);
/// Default negative metadata cache TTL (30 seconds).
pub const DEFAULT_NEGATIVE_CACHE_TTL: Duration = Duration::from_secs(30);

#[derive(Debug, Clone)]
pub(crate) struct ResolvedTarget {
    pub object_id: String,
    pub key: String,
    pub provider: String,
    pub record: Option<Record>,
}

/// High-level BlobKit object storage orchestrator.
pub struct Client {
    pub(crate) router: Arc<dyn Router>,
    pub(crate) registry: Option<Arc<dyn MetadataStore>>,
    pub(crate) key_gen: Arc<dyn KeyGenerator>,
    pub(crate) url_resolver: Option<Arc<dyn UrlResolver>>,
    pub(crate) default_visibility: Visibility,
    pub(crate) policy: Option<Policy>,
    pub(crate) observer: Arc<dyn Observer>,
    pub(crate) cache: Option<Arc<EpochFencedCache>>,
    pub(crate) cache_ttl: Duration,
    pub(crate) negative_cache_ttl: Duration,
    pub(crate) head_sf: Arc<Singleflight<String, Object>>,
    pub(crate) resolve_sf: Arc<Singleflight<String, ResolvedTarget>>,
    pub(crate) sessions: RwLock<HashMap<String, UploadSession>>,
    pub(crate) session_locks: KeyedMutex<String>,
}

impl std::fmt::Debug for Client {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Client")
            .field("providers", &self.registered_providers())
            .field("has_registry", &self.registry.is_some())
            .field("has_cache", &self.cache.is_some())
            .finish()
    }
}

/// Fluent builder for constructing a validated [`Client`].
pub struct ClientBuilder {
    router: Option<Arc<dyn Router>>,
    registry: Option<Arc<dyn MetadataStore>>,
    key_gen: Option<Arc<dyn KeyGenerator>>,
    url_resolver: Option<Arc<dyn UrlResolver>>,
    default_visibility: Visibility,
    policy: Option<Policy>,
    observer: Option<Arc<dyn Observer>>,
    cache: Option<Arc<dyn Cache>>,
    cache_ttl: Duration,
    negative_cache_ttl: Duration,
}

impl Default for ClientBuilder {
    fn default() -> Self {
        Self {
            router: None,
            registry: None,
            key_gen: None,
            url_resolver: None,
            default_visibility: Visibility::Private,
            policy: None,
            observer: None,
            cache: None,
            cache_ttl: DEFAULT_CACHE_TTL,
            negative_cache_ttl: DEFAULT_NEGATIVE_CACHE_TTL,
        }
    }
}

impl ClientBuilder {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    #[must_use]
    pub fn driver(mut self, driver: Arc<dyn Driver>) -> Self {
        self.router = Some(Arc::new(FixedRouter::new(driver)));
        self
    }

    #[must_use]
    pub fn router(mut self, router: Arc<dyn Router>) -> Self {
        self.router = Some(router);
        self
    }

    #[must_use]
    pub fn registry(mut self, registry: Arc<dyn MetadataStore>) -> Self {
        self.registry = Some(registry);
        self
    }

    #[must_use]
    pub fn key_generator(mut self, key_gen: Arc<dyn KeyGenerator>) -> Self {
        self.key_gen = Some(key_gen);
        self
    }

    #[must_use]
    pub fn url_resolver(mut self, resolver: Arc<dyn UrlResolver>) -> Self {
        self.url_resolver = Some(resolver);
        self
    }

    #[must_use]
    pub fn default_visibility(mut self, vis: Visibility) -> Self {
        self.default_visibility = vis;
        self
    }

    #[must_use]
    pub fn policy(mut self, policy: Policy) -> Self {
        self.policy = Some(policy);
        self
    }

    #[must_use]
    pub fn observer(mut self, observer: Arc<dyn Observer>) -> Self {
        self.observer = Some(observer);
        self
    }

    #[must_use]
    pub fn cache(mut self, cache: Arc<dyn Cache>) -> Self {
        self.cache = Some(cache);
        self
    }

    #[must_use]
    pub fn cache_ttl(mut self, ttl: Duration) -> Self {
        self.cache_ttl = ttl;
        self
    }

    #[must_use]
    pub fn negative_cache_ttl(mut self, ttl: Duration) -> Self {
        self.negative_cache_ttl = ttl;
        self
    }

    pub fn build(self) -> Result<Client> {
        let router = self.router.ok_or_else(|| {
            Error::new(
                Kind::ProviderUnavailable,
                "blobkit: a driver or router is required to build Client",
            )
        })?;
        Ok(Client {
            router,
            registry: self.registry,
            key_gen: self
                .key_gen
                .unwrap_or_else(|| Arc::new(UuidV7Generator)),
            url_resolver: self.url_resolver,
            default_visibility: self.default_visibility,
            policy: self.policy,
            observer: self.observer.unwrap_or_else(|| Arc::new(NoopObserver)),
            cache: self.cache.map(|c| Arc::new(EpochFencedCache::new(c))),
            cache_ttl: self.cache_ttl,
            negative_cache_ttl: self.negative_cache_ttl,
            head_sf: Arc::new(Singleflight::new()),
            resolve_sf: Arc::new(Singleflight::new()),
            sessions: RwLock::new(HashMap::new()),
            session_locks: KeyedMutex::new(),
        })
    }
}

impl Client {
    #[must_use]
    pub fn builder() -> ClientBuilder {
        ClientBuilder::new()
    }

    #[must_use]
    pub fn router(&self) -> &Arc<dyn Router> {
        &self.router
    }

    #[must_use]
    pub fn registry(&self) -> Option<&Arc<dyn MetadataStore>> {
        self.registry.as_ref()
    }

    /// Returns distinct names of all drivers registered on this client's router.
    #[must_use]
    pub fn registered_providers(&self) -> Vec<String> {
        let mut set = BTreeSet::new();
        for d in self.router.all_drivers() {
            let name = d.name();
            if !name.is_empty() {
                set.insert(name.to_owned());
            }
        }
        set.into_iter().collect()
    }

    pub(crate) fn evict_cache(&self, keys: &[&str]) {
        if let Some(cache) = &self.cache {
            cache.evict(keys);
        }
    }

    /// Gracefully closes all underlying drivers and registry connections.
    pub async fn close(&self) -> Result<()> {
        let mut errs: Vec<String> = Vec::new();
        let mut first_kind: Option<Kind> = None;
        for d in self.router.all_drivers() {
            if let Err(e) = d.close().await {
                if first_kind.is_none() {
                    first_kind = Some(e.kind);
                }
                errs.push(e.to_string());
            }
        }
        if let Some(reg) = &self.registry
            && let Err(e) = reg.close().await
        {
            if first_kind.is_none() {
                first_kind = Some(e.kind);
            }
            errs.push(e.to_string());
        }
        if errs.is_empty() {
            Ok(())
        } else {
            Err(Error::new(
                first_kind.unwrap_or(Kind::Other),
                errs.join("; "),
            ))
        }
    }
}
