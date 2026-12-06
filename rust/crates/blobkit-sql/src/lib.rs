//! Go-compatible SQLite and PostgreSQL [`blobkit_core::MetadataStore`] implementations.

pub mod common;
pub mod schema;
pub mod time_compat;

pub use sqlx;

#[cfg(feature = "sqlite")]
pub mod sqlite;

#[cfg(feature = "postgres")]
pub mod postgres;

#[cfg(feature = "postgres")]
pub use postgres::PostgresRegistry;
#[cfg(feature = "postgres")]
pub use schema::auto_migrate_postgres;
#[cfg(feature = "sqlite")]
pub use schema::auto_migrate_sqlite;
#[cfg(feature = "sqlite")]
pub use sqlite::SqliteRegistry;
