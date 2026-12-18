//! A size-bounded, least-recently-used cache over an iroh-blobs store.
//!
//! [`BlobCache`] works over any [`Store`]. The caller creates the store and
//! turns its garbage collection on. The cache keeps its entries with tags
//! under its prefix, `cache/` by default, and evicts the least recently used.
//! It counts and evicts only what it can free: content that another named tag
//! or a temp tag also keeps is never counted or evicted. The README describes
//! the design.
//!
//! [`Store`]: iroh_blobs::api::Store
//!
//! # Examples
//!
//! ```
//! # #[tokio::main]
//! # async fn main() -> n0_error::Result<()> {
//! use iroh_blobs::{Hash, HashAndFormat, store::mem::MemStore};
//! use iroh_blobs_cache::{BlobCache, CacheConfig};
//!
//! let store = MemStore::new();
//! let cache = BlobCache::new(store.clone(), CacheConfig::new(512 * 1024 * 1024)).await?;
//! let data = b"some content";
//! let hash = Hash::new(data);
//! // Keeps the blob from garbage collection and eviction while it is used.
//! let temp_tag = store.add_slice(data).temp_tag().await?;
//! // Records the use: the blob is cached from now on.
//! cache.touch(hash, Some("example.org")).await?;
//! drop(temp_tag);
//! // Never evicted, and not counted against the limit.
//! store.tags().set("my-site", HashAndFormat::raw(hash)).await?;
//! cache.shutdown().await?;
//! # Ok(())
//! # }

#![deny(clippy::all)]
#![warn(clippy::pedantic)]

mod cache;
mod config;
mod disk;
mod error;
mod state;
mod usage;

/// The iroh-blobs crate, whose types appear in this crate's API.
pub use iroh_blobs;

pub use crate::{
    cache::BlobCache,
    config::CacheConfig,
    error::CacheError,
    usage::{GroupUsage, Stats, Usage},
};
