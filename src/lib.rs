//! A size-bounded, least-recently-used cache over an iroh-blobs store.
//!
//! [`BlobCache`] works over any iroh-blobs store. It keeps each cached blob
//! with a tag under its prefix, `cache/` by default. Above its limit, it
//! removes the tags of the least recently used blobs, and the store's garbage
//! collection then deletes those blobs. Content another named tag or a temp
//! tag keeps never counts against the limit, and is never evicted. The README
//! describes the design.
//!
//! # Examples
//!
//! This example sets up a cache over a file store, and passes a single blob
//! through it as a reader does.
//!
//! ```
//! # #[tokio::main]
//! # async fn main() -> n0_error::Result<()> {
//! # let temp_dir = tempfile::tempdir()?;
//! # let dir = temp_dir.path();
//! use std::time::Duration;
//!
//! use iroh_blobs::{
//!     HashAndFormat,
//!     store::{
//!         GcConfig,
//!         fs::{FsStore, options::Options},
//!     },
//! };
//! use iroh_blobs_cache::{BlobCache, CacheConfig};
//!
//! // Eviction only removes the cache's tag of a blob. Garbage collection then
//! // deletes the blob, so turn it on.
//! let mut options = Options::new(dir);
//! options.gc = Some(GcConfig {
//!     interval: Duration::from_secs(30),
//!     add_protected: None,
//! });
//! let store = FsStore::load_with_opts(dir.join("blobs.db"), options).await?;
//!
//! // The cache keeps at most 512 MiB of content. With the store's directory,
//! // it keeps 1 GiB of the disk free, and reports the size of the store's
//! // database as overhead. With a state directory, the order of use survives
//! // a restart.
//! let config = CacheConfig::new(512 * 1024 * 1024)
//!     .with_store_dir(dir)
//!     .with_state_dir(dir);
//! let cache = BlobCache::new(store.clone(), config).await?;
//!
//! // A reader holds a temp tag of a blob while it fetches and serves the blob.
//! // The temp tag keeps the blob from garbage collection and from eviction.
//! // Here the example adds the data itself. A real reader takes the temp tag
//! // with `store.tags().temp_tag(..)` first, then fetches the blob with
//! // `store.remote().fetch(..)`.
//! let data = b"the content of a web page";
//! let temp_tag = store.add_slice(data).temp_tag().await?;
//! let hash = temp_tag.hash();
//!
//! // `admits` is false for a blob above an eighth of the limit, and while the
//! // disk is almost full. The reader still serves such a blob, but does not
//! // touch it, so the blob goes with the next garbage collection.
//! if cache.admits(data.len() as u64) {
//!     // Records a use of the blob in a group, such as the site the blob
//!     // belongs to. From now on, the cache's tag keeps the blob, until
//!     // eviction removes the tag.
//!     cache.touch(hash, Some("example.org")).await?;
//! }
//! drop(temp_tag);
//!
//! // A tag of your own keeps the blob until you delete the tag. The cache
//! // never evicts the blob, and the blob does not count against the limit.
//! store.tags().set("pinned/example.org", HashAndFormat::raw(hash)).await?;
//!
//! // Eviction passes run in the background, every 10 seconds by default.
//! // `evict` runs a single pass at once, and returns the usage after it. The
//! // pinned blob counts as tagged content, and not as cached content.
//! let usage = cache.evict().await?;
//! assert_eq!(usage.cached, 0);
//! assert!(usage.tagged > 0);
//!
//! // Removes the tags of the group, and the entries in no other group.
//! cache.forget("example.org").await?;
//!
//! // Stops the eviction task and saves the order of use. The store belongs to
//! // the caller, so the caller shuts it down after the cache.
//! cache.shutdown().await?;
//! store.shutdown().await?;
//! # Ok(())
//! # }
//! ```

#![deny(clippy::all)]
#![warn(clippy::pedantic)]

mod cache;
mod config;
mod disk;
mod error;
mod state;
mod usage;

/// The iroh-blobs crate, for the types in this crate's API.
pub use iroh_blobs;

pub use crate::{
    cache::BlobCache,
    config::CacheConfig,
    error::CacheError,
    usage::{GroupUsage, Stats, Usage},
};
