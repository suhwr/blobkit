//! `blobkit-core`: zero-network foundation for the BlobKit Rust rebuild.
//!
//! Provides strict type-safe primitives, automatically sanitized errors, secret wrappers,
//! single-pass streaming inspection pipelines, MIME sniffing, key generators, security policies,
//! epoch-fenced LRU caching, cancellation-safe generic singleflight, auto-evicting keyed locks,
//! observability, byte-range seeking, middleware, hardened XML parsing, the `Driver` contract,
//! and the reference in-memory driver.

pub mod bucket;
pub mod cache;
pub mod client;
pub mod driver;
pub mod error;
pub mod http_util;
pub mod key;
pub mod keyed_mutex;
pub mod keygen;
pub mod lifecycle;
pub mod middleware;
pub mod mime;
pub mod object;
pub mod observer;
pub mod pipeline;
pub mod policy;
pub mod preconditions;
pub mod provider;
pub mod registry;
pub mod router;
pub mod secret;
pub mod seeker;
pub mod singleflight;
pub mod size_reader;
pub mod types;
pub mod url;
pub mod xml;

pub use bucket::{Bucket, BucketWriter};
pub use cache::{Cache, EpochFencedCache, LruCache};
pub use client::{
    Client, ClientBuilder, DEFAULT_CACHE_TTL, DEFAULT_NEGATIVE_CACHE_TTL, ReconciliationReport,
};
pub use driver::{BatchDeleteOutcome, Driver, PermanentDeleter};
pub use error::{
    Error, Kind, Result, RetryClass, format_error, is_not_found, is_permanent,
    is_precondition_failed, is_provider_unavailable, is_quota_exceeded, is_security_violation,
    is_transient, sanitize_error_message,
};
pub use key::{MAX_KEY_LENGTH, ValidatedKey, escape_url_path, validate_key};
pub use keyed_mutex::{KeyedMutex, KeyedMutexGuard};
pub use keygen::{
    DatePrefixGenerator, FnGenerator, HashShardedGenerator, KeyGenerator, KeyInput,
    UuidV7Generator, new_object_id, normalize_extension, sanitize_key_path,
};
pub use lifecycle::{
    DistributedLocker, LeaseGuard, OnSweepCallback, SweepResult, Sweeper, SweeperConfig,
};
pub use middleware::{
    DelegateDriver, DriverMiddleware, LatencyReporter, latency_middleware, wrap_driver,
};
pub use mime::{SNIFF_SIZE, detect_mime, sniff_body};
pub use object::{
    Body, Capability, CompletedPart, GetOptions, LifecycleState, ListOptions, ListResult, Object,
    ObjectReader, PresignOptions, PresignedUrl, PutOptions, Visibility, body,
};
pub use observer::{
    MetricsCollector, MetricsSnapshot, NoopObserver, Observer, Operation, TracingObserver,
};
pub use pipeline::{InspectOptions, InspectingBody, InspectionHandle, InspectionSummary};
pub use policy::{
    DEFAULT_MAX_FILENAME_LENGTH, Policy, ValidationInput, sanitize_filename, sanitize_header,
};
pub use registry::{
    Filter, MemoryRegistry, MetadataStore, Record, SessionState, UploadSession,
};
pub use router::{
    CapabilityRouter, CircuitBreakerConfig, CircuitBreakerRouter, CircuitState, Clock,
    FailoverConfig, FailoverRouter, FixedRouter, FleetCircuitSpec, FleetConfig, FleetFailoverSpec,
    FleetProviderSpec, FleetRoutingConfig, ManualClock, NamespaceRouter, RouteContext, Router,
    RoutingStrategy, SystemClock, Tier, TierTarget, TieredRouter, WeightedRouter, WeightedTarget,
    build_fleet_router,
};
pub use secret::SecretString;
pub use seeker::RangeSeeker;
pub use singleflight::Singleflight;
pub use tokio_util::sync::CancellationToken;
pub use types::{ByteRange, ExpectedSize, PartNumber};
pub use url::{
    CdnResolver, CustomUrlResolver, DEFAULT_PRESIGN_EXPIRY, S3PathResolver, UrlResolver,
};
