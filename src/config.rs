//! The limits and timing of a cache.

use std::{path::PathBuf, time::Duration};

use n0_error::e;

#[cfg(doc)]
use crate::BlobCache;
use crate::{error::CacheError, state::Prefix};

/// The tag prefix of [`CacheConfig::new`].
pub(crate) const DEFAULT_TAG_PREFIX: &str = "cache/";

/// Limits and timing of a [`BlobCache`].
///
/// Start from [`CacheConfig::new`] and change the fields you need.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct CacheConfig {
    /// Upper bound for cached content. Tagged content and overhead do not count.
    pub max_bytes: u64,
    /// Bytes each entry counts at least, for its records in the store's database.
    ///
    /// Small blobs take more of the disk than their size: the store keeps
    /// them in its database, with their tags, and the database never shrinks.
    pub min_entry_bytes: u64,
    /// Largest share of the limit that one blob may take, see [`BlobCache::admits`].
    pub max_entry_share: f64,
    /// Disk space to leave free, if [`Self::store_dir`] is set.
    ///
    /// The cache evicts to keep it free, down to nothing if other files take
    /// the space.
    pub min_free_bytes: u64,
    /// Share of the limit above which eviction starts.
    pub high_water: f64,
    /// Share of the limit that eviction brings the cached content down to.
    pub low_water: f64,
    /// Share of the limit that entries used once may take before they go first.
    ///
    /// Zero makes them always go first. One makes eviction least recently
    /// used first, without regard to the number of uses.
    pub probation_share: f64,
    /// Shortest time since the last use for a use to count as another one.
    ///
    /// A video read in many range requests then counts as one use, and stays
    /// on probation.
    pub use_gap: Duration,
    /// Interval of eviction passes, longer if passes take more than a tenth of the time.
    pub eviction_interval: Duration,
    /// How often the order of use is saved, if [`Self::state_dir`] is set.
    pub save_interval: Duration,
    /// Directory of the file store, to count its database and the free disk space.
    pub store_dir: Option<PathBuf>,
    /// Directory for the order of use, saved in the file `<name>-state` for the prefix `<name>/`.
    pub state_dir: Option<PathBuf>,
    /// Prefix of the cache's membership tags: a name and a `/`, such as `cache/`.
    ///
    /// The cache owns every tag under it, and caches that share a store need
    /// different prefixes. The name is ASCII letters, digits, `-`, `_` and
    /// `.`, so that no prefix is the start of another.
    pub tag_prefix: String,
}

impl CacheConfig {
    /// Returns a configuration with a limit of `max_bytes`.
    ///
    /// The other fields have defaults: 4 KiB at least and an eighth of the
    /// limit at most per entry, 1 GiB kept free, eviction from 95% down to
    /// 85%, 10% of the limit for entries used once, a minute between uses
    /// that count, an eviction pass every 10 seconds, a save every 5 minutes,
    /// no directories, and the tag prefix `cache/`.
    #[must_use]
    pub fn new(max_bytes: u64) -> Self {
        Self {
            max_bytes,
            min_entry_bytes: 4 * 1024,
            // As Chromium's HTTP cache.
            max_entry_share: 0.125,
            min_free_bytes: 1024 * 1024 * 1024,
            // Bytes that wait for garbage collection do not count as cached,
            // so the gap needs no room for them.
            high_water: 0.95,
            low_water: 0.85,
            probation_share: 0.1,
            use_gap: Duration::from_secs(60),
            eviction_interval: Duration::from_secs(10),
            save_interval: Duration::from_secs(300),
            store_dir: None,
            state_dir: None,
            tag_prefix: DEFAULT_TAG_PREFIX.to_owned(),
        }
    }

    /// Sets the disk space to leave free.
    #[must_use]
    pub fn with_min_free_bytes(mut self, min_free_bytes: u64) -> Self {
        self.min_free_bytes = min_free_bytes;
        self
    }

    /// Sets the directory of the file store.
    #[must_use]
    pub fn with_store_dir(mut self, store_dir: impl Into<PathBuf>) -> Self {
        self.store_dir = Some(store_dir.into());
        self
    }

    /// Sets the directory for the order of use.
    #[must_use]
    pub fn with_state_dir(mut self, state_dir: impl Into<PathBuf>) -> Self {
        self.state_dir = Some(state_dir.into());
        self
    }

    /// Sets the prefix of the membership tags.
    #[must_use]
    pub fn with_tag_prefix(mut self, tag_prefix: impl Into<String>) -> Self {
        self.tag_prefix = tag_prefix.into();
        self
    }

    /// Returns the tag prefix, or an error if the configuration cannot work.
    pub(crate) fn validate(&self) -> Result<Prefix, CacheError> {
        // Written so that NaN fails too.
        let has_valid_watermarks =
            self.low_water > 0.0 && self.low_water <= self.high_water && self.high_water <= 1.0;
        let reason = if !has_valid_watermarks {
            "watermarks must satisfy 0 < low_water <= high_water <= 1"
        } else if !(0.0..=1.0).contains(&self.probation_share) {
            "probation_share must be between 0 and 1"
        } else if !(0.0..=1.0).contains(&self.max_entry_share) {
            "max_entry_share must be between 0 and 1"
        } else if self.eviction_interval.is_zero() || self.save_interval.is_zero() {
            "intervals must not be zero"
        } else if let Some(prefix) = Prefix::new(&self.tag_prefix) {
            return Ok(prefix);
        } else {
            "tag_prefix must be a name of ASCII letters, digits, `-`, `_` or `.`, and a `/`"
        };
        Err(e!(CacheError::Config { reason }))
    }
}
