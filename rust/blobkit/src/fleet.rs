//! Declarative multi-provider [`Fleet`] auto-factory (`router/fleet/fleet.go`, `factory.go`).
//!
//! Instantiates heterogeneous storage providers (`memory`, `fs`, `s3`, `gdrive`, `gcs`, `azure`,
//! `sftp`, `webdav`) directly from [`FleetConfig`] / JSON / file while keeping all secrets inside
//! [`SecretString`], rolling back initialized drivers on partial failure, and closing drivers in
//! reverse instantiation order.

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;

use blobkit_core::client::ClientBuilder;
use blobkit_core::driver::Driver;
use blobkit_core::error::{Error, Kind, Result};
use blobkit_core::provider::memory::{Config as MemoryConfig, MemoryDriver};
use blobkit_core::router::{FleetConfig, FleetProviderSpec, Router, build_fleet_router};

/// Orchestrated multi-provider fleet instantiated from declarative configuration.
pub struct Fleet {
    drivers: HashMap<String, Arc<dyn Driver>>,
    order: Vec<String>,
    router: Arc<dyn Router>,
    cfg: FleetConfig,
}

impl std::fmt::Debug for Fleet {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Fleet")
            .field("providers", &self.order)
            .field("strategy", &self.cfg.routing.strategy)
            .finish()
    }
}

impl Fleet {
    /// Validates `cfg`, instantiates all configured providers, and wires the routing topology.
    ///
    /// On partial failure, every previously created driver is gracefully closed before returning.
    pub async fn load(cfg: FleetConfig) -> Result<Self> {
        cfg.validate()?;

        let mut drivers: HashMap<String, Arc<dyn Driver>> =
            HashMap::with_capacity(cfg.providers.len());
        let mut order: Vec<String> = Vec::with_capacity(cfg.providers.len());

        for spec in &cfg.providers {
            match build_provider(spec) {
                Ok(drv) => {
                    order.push(spec.name.clone());
                    drivers.insert(spec.name.clone(), drv);
                }
                Err(e) => {
                    for prev_name in order.iter().rev() {
                        if let Some(d) = drivers.get(prev_name) {
                            let _ = d.close().await;
                        }
                    }
                    return Err(Error::wrap("fleet_load", "", &spec.name, e));
                }
            }
        }

        let router = match build_fleet_router(&cfg.routing, &drivers) {
            Ok(r) => r,
            Err(e) => {
                for prev_name in order.iter().rev() {
                    if let Some(d) = drivers.get(prev_name) {
                        let _ = d.close().await;
                    }
                }
                return Err(e);
            }
        };

        Ok(Self {
            drivers,
            order,
            router,
            cfg,
        })
    }

    /// Parses JSON bytes into a [`FleetConfig`] and loads the [`Fleet`].
    pub async fn load_from_json(json: &[u8]) -> Result<Self> {
        let cfg: FleetConfig = serde_json::from_slice(json).map_err(|e| {
            Error::new(
                Kind::Other,
                format!("fleet: invalid json configuration: {e}"),
            )
        })?;
        Self::load(cfg).await
    }

    /// Reads a JSON configuration file from disk and loads the [`Fleet`].
    pub async fn load_from_file(path: impl AsRef<Path>) -> Result<Self> {
        let bytes = std::fs::read(path.as_ref()).map_err(|e| {
            Error::new(
                Kind::Other,
                format!("fleet: failed to read configuration file: {e}"),
            )
        })?;
        Self::load_from_json(&bytes).await
    }

    /// Returns a cloned handle to a named driver if present.
    #[must_use]
    pub fn driver(&self, name: &str) -> Option<Arc<dyn Driver>> {
        self.drivers.get(name).cloned()
    }

    /// Returns a map of all active drivers keyed by configured provider name.
    #[must_use]
    pub fn drivers(&self) -> HashMap<String, Arc<dyn Driver>> {
        self.drivers.clone()
    }

    /// Returns the wired fleet [`Router`].
    #[must_use]
    pub fn router(&self) -> Arc<dyn Router> {
        Arc::clone(&self.router)
    }

    /// Returns a [`ClientBuilder`] pre-wired with this fleet's router.
    #[must_use]
    pub fn client_builder(&self) -> ClientBuilder {
        ClientBuilder::new().router(Arc::clone(&self.router))
    }

    /// Closes all drivers in reverse instantiation order, collecting any cleanup errors.
    pub async fn close(&self) -> Result<()> {
        let mut errs = Vec::new();
        for name in self.order.iter().rev() {
            if let Some(drv) = self.drivers.get(name)
                && let Err(e) = drv.close().await
            {
                errs.push(format!("{name}: {e}"));
            }
        }
        if errs.is_empty() {
            Ok(())
        } else {
            Err(Error::new(
                Kind::Other,
                format!("fleet cleanup errors: {}", errs.join("; ")),
            ))
        }
    }
}

fn opt_str<'a>(spec: &'a FleetProviderSpec, key: &str) -> &'a str {
    spec.options.get(key).map(String::as_str).unwrap_or("")
}

#[cfg(any(
    feature = "fs",
    feature = "s3",
    feature = "gcs",
    feature = "azure",
    feature = "sftp"
))]
fn opt_bool(spec: &FleetProviderSpec, key: &str) -> bool {
    matches!(
        opt_str(spec, key).to_ascii_lowercase().as_str(),
        "true" | "1" | "yes"
    )
}

fn build_provider(spec: &FleetProviderSpec) -> Result<Arc<dyn Driver>> {
    match spec.kind.trim().to_ascii_lowercase().as_str() {
        "memory" => Ok(Arc::new(MemoryDriver::new(MemoryConfig {
            name: spec.name.clone(),
            bucket: if spec.bucket.is_empty() {
                "memory".into()
            } else {
                spec.bucket.clone()
            },
            public_base_url: opt_str(spec, "public_base_url").to_owned(),
        }))),
        #[cfg(feature = "fs")]
        "fs" => {
            let root = if !spec.root_dir.is_empty() {
                spec.root_dir.clone()
            } else {
                opt_str(spec, "root_dir").to_owned()
            };
            let drv = blobkit_fs::FsDriver::new(blobkit_fs::Config {
                name: spec.name.clone(),
                root_dir: root.into(),
                public_base_url: opt_str(spec, "public_base_url").to_owned(),
                enable_sidecar_meta: opt_bool(spec, "enable_sidecar_meta"),
                ..blobkit_fs::Config::default()
            })?;
            Ok(Arc::new(drv))
        }
        #[cfg(feature = "s3")]
        "s3" | "r2" | "minio" => {
            let drv = blobkit_s3::S3Driver::new(blobkit_s3::Config {
                name: spec.name.clone(),
                endpoint: spec.endpoint.clone(),
                region: spec.region.clone(),
                bucket: spec.bucket.clone(),
                access_key_id: spec.access_key.clone().unwrap_or_default(),
                secret_access_key: spec.secret_key.clone().unwrap_or_default(),
                use_path_style: opt_bool(spec, "use_path_style"),
                public_base_url: opt_str(spec, "public_base_url").to_owned(),
                ..blobkit_s3::Config::default()
            })?;
            Ok(Arc::new(drv))
        }
        #[cfg(feature = "gdrive")]
        "gdrive" => {
            let folder_id = if !spec.bucket.is_empty() {
                spec.bucket.clone()
            } else {
                opt_str(spec, "folder_id").to_owned()
            };
            let drv = blobkit_gdrive::GDriveDriver::new(blobkit_gdrive::Config {
                name: spec.name.clone(),
                folder_id,
                bearer_token: spec.bearer_token.clone(),
                service_account_json: spec.secret_key.clone(),
                public_base_url: opt_str(spec, "public_base_url").to_owned(),
                ..blobkit_gdrive::Config::default()
            })?;
            Ok(Arc::new(drv))
        }
        #[cfg(feature = "gcs")]
        "gcs" => {
            let mut gcs_cfg = blobkit_gcs::Config {
                name: spec.name.clone(),
                bucket: spec.bucket.clone(),
                bearer_token: spec.bearer_token.clone(),
                service_account_json: spec.secret_key.clone(),
                use_gce_metadata: opt_bool(spec, "use_gce_metadata"),
                public_base_url: opt_str(spec, "public_base_url").to_owned(),
                ..blobkit_gcs::Config::default()
            };
            let md = opt_str(spec, "metadata_base_url");
            if !md.is_empty() {
                gcs_cfg.metadata_base_url = md.to_owned();
            }
            let drv = blobkit_gcs::GcsDriver::new(gcs_cfg)?;
            Ok(Arc::new(drv))
        }
        #[cfg(feature = "azure")]
        "azure" => {
            let mut az_cfg = blobkit_azure::Config {
                name: spec.name.clone(),
                account_name: spec.access_key.clone().unwrap_or_default(),
                account_key: spec.secret_key.clone(),
                bearer_token: spec.bearer_token.clone(),
                use_managed_identity: opt_bool(spec, "use_managed_identity"),
                managed_identity_client_id: opt_str(spec, "managed_identity_client_id").to_owned(),
                container: spec.bucket.clone(),
                custom_endpoint: spec.endpoint.clone(),
                public_base_url: opt_str(spec, "public_base_url").to_owned(),
                ..blobkit_azure::Config::default()
            };
            let imds = opt_str(spec, "imds_base_url");
            if !imds.is_empty() {
                az_cfg.imds_base_url = imds.to_owned();
            }
            let drv = blobkit_azure::AzureDriver::new(az_cfg)?;
            Ok(Arc::new(drv))
        }
        #[cfg(feature = "webdav")]
        "webdav" => {
            let drv = blobkit_webdav::WebDavDriver::new(blobkit_webdav::Config {
                name: spec.name.clone(),
                endpoint: spec.endpoint.clone(),
                username: spec.access_key.clone().unwrap_or_default(),
                password: spec.secret_key.clone(),
                bearer_token: spec.bearer_token.clone(),
                public_base_url: opt_str(spec, "public_base_url").to_owned(),
                ..blobkit_webdav::Config::default()
            })?;
            Ok(Arc::new(drv))
        }
        #[cfg(feature = "sftp")]
        "sftp" => {
            let root_dir = if !spec.root_dir.is_empty() {
                spec.root_dir.clone()
            } else {
                opt_str(spec, "base_dir").to_owned()
            };
            let local_root = opt_str(spec, "local_root");
            let cfg = blobkit_sftp::Config {
                name: spec.name.clone(),
                host: spec.endpoint.clone(),
                user: spec.access_key.clone().unwrap_or_default(),
                password: spec.secret_key.clone(),
                host_key: spec.options.get("host_key").cloned(),
                insecure_ignore_host_key: opt_bool(spec, "insecure_ignore_host_key"),
                base_dir: root_dir,
                public_base_url: opt_str(spec, "public_base_url").to_owned(),
                ..blobkit_sftp::Config::default()
            };
            let transport: Arc<dyn blobkit_sftp::SftpTransport> = if !local_root.is_empty() {
                Arc::new(blobkit_sftp::LocalFsSftpTransport::new(local_root)?)
            } else {
                let id_file = opt_str(spec, "identity_file");
                if id_file.is_empty() {
                    return Err(Error::new(
                        Kind::InvalidCredentials,
                        "fleet/sftp: options.identity_file (or options.local_root) is required",
                    ));
                }
                let known_hosts = spec.options.get("known_hosts_file").map(Into::into);
                Arc::new(blobkit_sftp::OpenSshTransport::new(
                    &cfg,
                    id_file.into(),
                    known_hosts,
                ))
            };
            let drv = blobkit_sftp::SftpDriver::with_transport(cfg, transport)?;
            Ok(Arc::new(drv))
        }
        other => Err(Error::new(
            Kind::UnsupportedOperation,
            format!("fleet: unsupported or disabled provider kind {other:?}"),
        )),
    }
}
