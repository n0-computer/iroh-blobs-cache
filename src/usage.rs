//! What a cache holds and has done: its usage, counters, and groups.

use std::time::SystemTime;

#[cfg(doc)]
use crate::BlobCache;

/// The state of a cache after its last eviction pass.
///
/// Removals through [`BlobCache::forget`] and [`BlobCache::clear`] show at
/// once. Other changes show after the next pass.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Usage {
    /// Bytes of cached content, which count against the limit: what evicting every entry frees.
    ///
    /// Entries of blobs that another named tag or a temp tag keeps do not count.
    pub cached: u64,
    /// Bytes of content that named tags other than the cache's own keep.
    ///
    /// The tags of other caches over the same store count here too.
    pub tagged: u64,
    /// Bytes that no entry or named tag keeps any more, and garbage collection has not deleted yet.
    pub reclaiming: u64,
    /// Bytes of the store's database and the state file, if their directories are set.
    pub overhead: u64,
    /// The limit for cached content in effect, less than the maximum when the disk is full.
    pub limit: u64,
    /// Number of entries, counted or not.
    pub entries: usize,
}

/// Counters of a cache since it was created.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Stats {
    /// Ranges read that had all their bytes in the store, see [`BlobCache::record_hit`].
    pub hits: u64,
    /// Bytes of the ranges in [`Self::hits`].
    pub hit_bytes: u64,
    /// Ranges read that needed a fetch first, see [`BlobCache::record_miss`].
    pub misses: u64,
    /// Bytes of the ranges in [`Self::misses`].
    pub miss_bytes: u64,
    /// Entries that eviction removed, not counting [`BlobCache::forget`] and [`BlobCache::clear`].
    pub evicted: u64,
    /// Bytes that the entries in [`Self::evicted`] counted.
    pub evicted_bytes: u64,
    /// Eviction passes that evicted because the cached content passed the maximum's high water mark.
    pub limit_passes: u64,
    /// Eviction passes that evicted because low free disk space lowered the limit.
    pub disk_passes: u64,
    /// Uses of one of the last 4096 evicted blobs: many mean the limit is too small.
    pub refetched: u64,
}

/// A group, as [`BlobCache::groups`] and [`BlobCache::group`] return it.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct GroupUsage {
    /// The name of the group.
    pub name: String,
    /// Number of entries in the group.
    pub entries: usize,
    /// Bytes of the entries, as the last eviction pass measured them.
    ///
    /// A blob in several groups counts in each. Entries of blobs that
    /// something else keeps count too.
    pub bytes: u64,
    /// The last use of an entry in the group.
    pub last_used: SystemTime,
}
