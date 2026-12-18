//! The cache and its eviction task.

use std::{
    collections::{HashMap, HashSet},
    fmt,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use iroh_blobs::{
    BlobFormat, Hash, HashAndFormat,
    api::{Store, Tag, proto::BlobStatus, tags::ListOptions},
    hashseq::HashSeq,
};
use n0_error::{AnyError, e};
use n0_future::{StreamExt, task::AbortOnDropHandle};
use tokio::sync::Notify;
use tracing::{debug, info, warn};

use crate::{
    config::CacheConfig,
    disk::{self, Disk, Snapshot},
    error::CacheError,
    state::{self, ForeignTag, Observed, Prefix, Reclaim, State, TagOp, Tagged, TaggedBlob},
    usage::{GroupUsage, Stats, Usage},
};

/// Shortest pause between two eviction passes.
const MIN_PASS_GAP: Duration = Duration::from_secs(1);
/// Passes take at most one part in this many of the time.
const PASS_SHARE: u32 = 10;
/// How often a pass compares the entries with the membership tags.
const RECONCILE_INTERVAL: Duration = Duration::from_secs(300);
/// How long an evicted blob may stay in the store before a warning.
const RECLAIM_STALL: Duration = Duration::from_secs(600);

/// A size-bounded cache over an iroh-blobs [`Store`].
///
/// Clones share the cache. The eviction task runs until the last clone is
/// dropped or [`Self::shutdown`] is called. Dropping the last clone without a
/// shutdown loses the uses since the last save.
#[derive(Clone)]
pub struct BlobCache {
    inner: Arc<Inner>,
    task: Arc<AbortOnDropHandle<()>>,
}

// Not derived: the state lists every cached blob.
impl fmt::Debug for BlobCache {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BlobCache")
            .field("max_bytes", &self.max_bytes())
            .field("usage", &self.usage())
            .finish_non_exhaustive()
    }
}

struct Inner {
    store: Store,
    config: CacheConfig,
    prefix: Prefix,
    /// [`CacheConfig::max_bytes`], changeable at runtime.
    max_bytes: AtomicU64,
    state: Arc<Mutex<State>>,
    snapshot: Option<Arc<Snapshot>>,
    /// Wakes the eviction task early, for a new entry or limit.
    wake: Notify,
    /// Lets one eviction pass run at a time, so that two do not release the same excess.
    passes: tokio::sync::Mutex<()>,
    /// Lets one task change the membership tags at a time.
    ///
    /// New memberships are added to the state only while it is held, so that
    /// a tag and its membership change together.
    tag_writes: tokio::sync::Mutex<()>,
    /// When the entries were last compared with the membership tags.
    reconciled: Mutex<Instant>,
    /// How long the last pass took, in milliseconds.
    pass_ms: AtomicU64,
    /// Whether the last pass could not read the free disk space.
    free_unknown: AtomicBool,
    /// Whether the last pass found less than half of the minimum free on disk.
    disk_low: AtomicBool,
    /// Whether a pass evicted for free disk space since the limit was last at the maximum.
    did_evict_for_disk: AtomicBool,
    /// Whether the last pass found blobs the store cannot report.
    did_measure_fail: AtomicBool,
    /// Whether evicted blobs stayed in the store for long at the last pass.
    reclaim_stalled: AtomicBool,
    shut_down: AtomicBool,
}

impl BlobCache {
    /// Creates a cache over `store`, and starts its eviction task.
    ///
    /// Turn the store's garbage collection on, or evicted blobs stay. Call it
    /// within a Tokio runtime.
    ///
    /// # Errors
    ///
    /// Returns [`CacheError::Config`] if `config` cannot work, and
    /// [`CacheError::Store`] if the store's tags cannot be read or changed.
    #[allow(
        clippy::missing_panics_doc,
        reason = "the locks it takes are new, so they cannot be poisoned"
    )]
    pub async fn new(store: impl Into<Store>, config: CacheConfig) -> Result<Self, CacheError> {
        let prefix = config.validate()?;
        let snapshot = config
            .state_dir
            .clone()
            .map(|dir| Arc::new(Snapshot::new(dir, &prefix)));
        let state = State::new(prefix.clone(), config.use_gap);
        let inner = Arc::new(Inner {
            store: store.into(),
            max_bytes: AtomicU64::new(config.max_bytes),
            config,
            state: Arc::new(Mutex::new(state)),
            prefix,
            snapshot,
            wake: Notify::new(),
            passes: tokio::sync::Mutex::new(()),
            tag_writes: tokio::sync::Mutex::new(()),
            reconciled: Mutex::new(Instant::now()),
            pass_ms: AtomicU64::new(0),
            free_unknown: AtomicBool::new(false),
            disk_low: AtomicBool::new(false),
            did_evict_for_disk: AtomicBool::new(false),
            did_measure_fail: AtomicBool::new(false),
            reclaim_stalled: AtomicBool::new(false),
            shut_down: AtomicBool::new(false),
        });
        let (entries, _) = inner.reconcile().await?;
        let (uses, saved_at) = match inner.snapshot.clone() {
            Some(snapshot) => tokio::task::spawn_blocking(move || snapshot.load())
                .await
                .unwrap_or_default(),
            None => Default::default(),
        };
        // An entry without a saved use was most likely added after the last
        // save, so it is new rather than old.
        let unknown_ms = saved_at.map_or_else(state::now_ms, state::time_ms);
        inner.lock().seed_uses(&uses, unknown_ms);
        info!(entries, saved = uses.len(), "blob cache started");
        let task = n0_future::task::spawn(run(inner.clone()));
        let task = Arc::new(AbortOnDropHandle::new(task));
        Ok(Self { inner, task })
    }

    /// Returns the store.
    #[must_use]
    pub fn store(&self) -> &Store {
        &self.inner.store
    }

    /// Records a use of `hash` in `group`, and adds an entry if it has none.
    ///
    /// Call it when a blob was stored or read, while a temp tag keeps it from
    /// garbage collection. A use without a group adds no group to an entry
    /// that has one. Once this returns, the entry's tag is in the store.
    ///
    /// # Errors
    ///
    /// Returns [`CacheError::Store`] if a new tag cannot be set. The use
    /// is recorded, and the next pass sets the tag.
    pub async fn touch(&self, hash: Hash, group: Option<&str>) -> Result<(), CacheError> {
        if self.inner.lock().touch_existing(hash, group) {
            return Ok(());
        }
        let _writes = self.inner.tag_writes.lock().await;
        let is_new = {
            let mut state = self.inner.lock();
            let is_new = !state.entries.contains_key(&hash);
            state.touch(hash, group);
            is_new
        };
        // Only a new entry can change the size of the cache.
        if is_new {
            self.inner.wake.notify_one();
        }
        while self.inner.lock().is_pending(hash, group) && self.inner.apply_next().await? {}
        Ok(())
    }

    /// Returns every group that has entries, most recently used first.
    #[must_use]
    pub fn groups(&self) -> Vec<GroupUsage> {
        self.inner.lock().group_usages()
    }

    /// Returns group `name`, or `None` if it has no entries.
    #[must_use]
    pub fn group(&self, name: &str) -> Option<GroupUsage> {
        self.inner.lock().group_usage(name)
    }

    /// Removes `group`: its tags, and the entries in no other group.
    ///
    /// Returns the bytes the removed entries counted as cached. The tags are
    /// gone from the store, and the saved order no longer lists the removed
    /// entries, before this returns.
    ///
    /// # Errors
    ///
    /// Returns [`CacheError::Store`] if the tags cannot be removed, and
    /// [`CacheError::State`] if the order cannot be saved. The removal is in
    /// effect in memory then, and done with the next pass or save.
    pub async fn forget(&self, group: &str) -> Result<u64, CacheError> {
        let bytes = {
            let _writes = self.inner.tag_writes.lock().await;
            let bytes = self.inner.lock().forget(group);
            info!(group, bytes, "forgot a group of the blob cache");
            self.inner.flush_locked().await?;
            bytes
        };
        self.inner.save().await?;
        Ok(bytes)
    }

    /// Removes every entry and group, with their tags.
    ///
    /// The tags are gone from the store, and the saved order is empty, before
    /// this returns.
    ///
    /// # Errors
    ///
    /// As for [`Self::forget`].
    pub async fn clear(&self) -> Result<(), CacheError> {
        {
            let _writes = self.inner.tag_writes.lock().await;
            info!("clearing the blob cache");
            self.inner.lock().clear();
            self.inner.flush_locked().await?;
        }
        self.inner.save().await
    }

    /// Returns whether to cache a blob of `size` bytes that is about to be read.
    ///
    /// Returns `false` for a blob larger than [`CacheConfig::max_entry_share`]
    /// of the limit, which would push out too much else, and while the last
    /// pass found less than half of [`CacheConfig::min_free_bytes`] free on
    /// disk. The cache does not enforce it: a reader that gets `false` keeps
    /// the blob with a temp tag only, without [`Self::touch`], so that it goes
    /// with the next garbage collection.
    #[must_use]
    pub fn admits(&self, size: u64) -> bool {
        size <= share(self.max_bytes(), self.inner.config.max_entry_share)
            && !self.inner.disk_low.load(Ordering::Relaxed)
    }

    /// Returns the upper bound for cached content.
    #[must_use]
    pub fn max_bytes(&self) -> u64 {
        self.inner.max_bytes.load(Ordering::Relaxed)
    }

    /// Changes the upper bound for cached content, and starts an eviction pass.
    pub fn set_max_bytes(&self, max_bytes: u64) {
        info!(max_bytes, "blob cache limit changed");
        self.inner.max_bytes.store(max_bytes, Ordering::Relaxed);
        self.inner.wake.notify_one();
    }

    /// Returns the state after the last eviction pass.
    #[must_use]
    pub fn usage(&self) -> Usage {
        self.inner.lock().usage
    }

    /// Returns the counters since the cache was created.
    #[must_use]
    pub fn stats(&self) -> Stats {
        self.inner.lock().stats
    }

    /// Counts a read of `bytes` bytes that found all of them in the store.
    ///
    /// The cache does not see reads, so readers report each range they read
    /// with this or [`Self::record_miss`]. Neither records a use.
    pub fn record_hit(&self, bytes: u64) {
        let stats = &mut self.inner.lock().stats;
        stats.hits += 1;
        stats.hit_bytes += bytes;
    }

    /// Counts a read of `bytes` bytes, the whole range, that had to fetch some of them.
    pub fn record_miss(&self, bytes: u64) {
        let stats = &mut self.inner.lock().stats;
        stats.misses += 1;
        stats.miss_bytes += bytes;
    }

    /// Runs an eviction pass now and returns the state after it.
    ///
    /// The pass evicts only above the high water mark. Dropping the future
    /// leaves the cache consistent.
    ///
    /// # Errors
    ///
    /// Returns [`CacheError::Store`] if the store cannot list its tags or
    /// apply a tag change. A blob the store cannot report keeps its last
    /// measure.
    pub async fn evict(&self) -> Result<Usage, CacheError> {
        self.inner.pass().await
    }

    /// Stops the eviction task, applies the queued tag changes, and saves the order.
    ///
    /// The store stays open: it belongs to the caller. Calls after the first
    /// do nothing. The other methods still work afterwards, but no passes or
    /// saves run in the background.
    ///
    /// # Errors
    ///
    /// Returns [`CacheError::Store`] if queued tag changes cannot be
    /// applied, and [`CacheError::State`] if the order cannot be saved.
    pub async fn shutdown(&self) -> Result<(), CacheError> {
        if self.inner.shut_down.swap(true, Ordering::AcqRel) {
            return Ok(());
        }
        info!("shutting down the blob cache");
        self.task.abort();
        let flushed = self.inner.flush().await;
        self.inner.save().await?;
        flushed
    }
}

impl Inner {
    /// Measures the cache and evicts entries if it is too large.
    ///
    /// Every change to the state happens in one step without an await, and
    /// tag changes are queued, so the pass can be dropped at any await.
    #[tracing::instrument(level = "debug", name = "eviction pass", skip_all)]
    async fn pass(&self) -> Result<Usage, CacheError> {
        let _pass = self.passes.lock().await;
        let started = Instant::now();
        self.flush().await?;
        if self.reconciled.lock().expect("poisoned").elapsed() >= RECONCILE_INTERVAL {
            let (added, removed) = self.reconcile().await?;
            if added + removed > 0 {
                info!(added, removed, "entries changed to match the cache tags");
            }
        }
        let temp_tagged = self.temp_tagged().await?;
        self.lock().temp_tagged = temp_tagged;
        let roots: HashSet<_> = self
            .other_tags()
            .await?
            .into_iter()
            .map(|(_, c)| c)
            .collect();
        // Incomplete tagged content grows as it is fetched, and may name
        // more blobs by then. Their entries must not be evicted as cache.
        let tags_due = {
            let tagged = &self.lock().tagged;
            !tagged.measured || !tagged.complete || tagged.roots != roots
        };
        let mut failed = if tags_due {
            self.measure_tags(roots).await
        } else {
            0
        };
        failed += self.measure_entries().await;
        failed += self.measure_reclaiming().await;
        if failed == 0 {
            self.did_measure_fail.store(false, Ordering::Relaxed);
        } else if !self.did_measure_fail.swap(true, Ordering::Relaxed) {
            warn!(
                blobs = failed,
                "the store cannot report some blobs, so passes keep their last measure"
            );
        }
        let state_file = self.snapshot.as_ref().map(|snapshot| snapshot.path());
        let disk = disk::measure(self.config.store_dir.clone(), state_file).await;
        let (usage, need) = self.account(&disk);
        let took = started.elapsed();
        let took_ms = u64::try_from(took.as_millis()).unwrap_or(u64::MAX);
        self.pass_ms.store(took_ms, Ordering::Relaxed);
        debug!(?usage, took_ms, "measured the cache");
        if need == 0 {
            return Ok(usage);
        }
        let usage = self.release(need, usage.limit);
        self.flush().await?;
        Ok(usage)
    }

    /// Applies the queued tag changes, and lets a touch in between two of them.
    async fn flush(&self) -> Result<(), CacheError> {
        loop {
            let _writes = self.tag_writes.lock().await;
            if !self.apply_next().await? {
                return Ok(());
            }
        }
    }

    /// Applies the queued tag changes. Hold `tag_writes` to call it.
    async fn flush_locked(&self) -> Result<(), CacheError> {
        while self.apply_next().await? {}
        Ok(())
    }

    /// Applies the oldest queued tag change, each one idempotent, and returns whether there was one.
    ///
    /// Hold `tag_writes` to call it. A change leaves the queue only once the
    /// store applied it.
    async fn apply_next(&self) -> Result<bool, CacheError> {
        let Some(op) = self.lock().next_op() else {
            return Ok(false);
        };
        let tags = self.store.tags();
        match op {
            TagOp::Set(name, hash) => tags.set(name, HashAndFormat::raw(hash)).await,
            TagOp::Delete(name) => tags.delete(name).await.map(drop),
            TagOp::DeletePrefix(prefix) => tags.delete_prefix(prefix).await.map(drop),
        }
        .map_err(store_failed)?;
        self.lock().op_done();
        Ok(true)
    }

    /// Makes the entries match the membership tags, and returns the entries added and removed.
    async fn reconcile(&self) -> Result<(usize, usize), CacheError> {
        // The listing runs without `tag_writes`, so that a touch does not
        // wait for it.
        let applied = self.lock().applied;
        let tags = self.store.tags();
        let prefix = self.prefix.as_str();
        let mut list = tags.list_prefix(prefix).await.map_err(store_failed)?;
        let mut observed = Observed::new();
        let mut foreign = Vec::new();
        while let Some(tag) = list.next().await {
            let tag = tag.map_err(store_failed)?;
            match self.prefix.group_of(&tag.name) {
                Ok(group) => observed.entry(tag.hash).or_default().push(group),
                Err(ForeignTag) => foreign.push(tag.name),
            }
        }
        // The prefix is the cache's, and nothing would ever remove these.
        for name in foreign {
            warn!(
                ?name,
                prefix, "deleting a tag under the cache's prefix that the cache did not set"
            );
            tags.delete(name).await.map_err(store_failed)?;
        }
        let _writes = self.tag_writes.lock().await;
        self.flush_locked().await?;
        // A change applied during the listing can be missing from it, so the
        // store decides each membership the two disagree on.
        let differences = {
            let state = self.lock();
            if state.applied == applied {
                Vec::new()
            } else {
                state.differences(&observed)
            }
        };
        for (hash, group) in differences {
            let name = self.prefix.tag_name(group.as_deref(), hash);
            let is_set = tags.get(name).await.map_err(store_failed)?.is_some();
            let groups = observed.entry(hash).or_default();
            groups.retain(|listed| *listed != group);
            if is_set {
                groups.push(group);
            }
        }
        observed.retain(|_, groups| !groups.is_empty());
        let counts = self.lock().reconcile(observed);
        *self.reconciled.lock().expect("poisoned") = Instant::now();
        Ok(counts)
    }

    /// Returns the store's named tags but the membership tags, with their content.
    ///
    /// The two ranges around the membership tags are listed, so that a pass
    /// does not stream every membership tag only to skip it.
    async fn other_tags(&self) -> Result<Vec<(Tag, HashAndFormat)>, CacheError> {
        let tags = self.store.tags();
        let mut list = Vec::new();
        for range in [
            ListOptions::range(..self.prefix.as_str()),
            ListOptions::range(self.prefix.end()..),
        ] {
            let mut range = tags.list_with_opts(range).await.map_err(store_failed)?;
            while let Some(tag) = range.next().await {
                let tag = tag.map_err(store_failed)?;
                list.push((tag.name.clone(), tag.hash_and_format()));
            }
        }
        Ok(list)
    }

    /// Returns the bytes `hash` takes in the store, and its size if complete.
    ///
    /// Returns `None` if the store does not have the blob.
    async fn measure(&self, hash: Hash) -> Result<Option<(u64, Option<u64>)>, CacheError> {
        let status = self
            .store
            .blobs()
            .status(hash)
            .await
            .map_err(store_failed)?;
        Ok(match status {
            BlobStatus::NotFound => None,
            BlobStatus::Complete { size } => Some((disk::blob_bytes(size, size), Some(size))),
            BlobStatus::Partial { .. } => {
                let bitfield = self.store.observe(hash).await.map_err(store_failed)?;
                let bytes = disk::blob_bytes(bitfield.total_bytes(), bitfield.size());
                Some((bytes, None))
            }
        })
    }

    /// Returns the blobs that `roots` keep: the roots, and the children of hash sequences.
    ///
    /// Also returns `false` if a hash sequence is not in the store yet, so
    /// that its children are not known.
    async fn reach(&self, roots: &HashSet<HashAndFormat>) -> (HashSet<Hash>, bool) {
        let mut blobs = HashSet::new();
        let mut complete = true;
        for root in roots {
            blobs.insert(root.hash);
            if root.format == BlobFormat::HashSeq {
                match self.store.get_bytes(root.hash).await {
                    Ok(bytes) => blobs.extend(HashSeq::new(bytes).into_iter().flatten()),
                    Err(_) => complete = false,
                }
            }
        }
        (blobs, complete)
    }

    /// Returns the blobs that the store's temp tags keep, of every scope.
    async fn temp_tagged(&self) -> Result<HashSet<Hash>, CacheError> {
        let tags = self.store.tags();
        let mut list = tags.list_temp_tags().await.map_err(store_failed)?;
        let mut roots = HashSet::new();
        while let Some(root) = list.next().await {
            roots.insert(root.map_err(store_failed)?);
        }
        Ok(self.reach(&roots).await.0)
    }

    /// Measures what the tags keep, and counts what they no longer keep as reclaiming.
    ///
    /// Blobs that were complete at the last measure are not asked for again.
    /// Returns the number of blobs the store could not report. They count as
    /// incomplete.
    async fn measure_tags(&self, roots: HashSet<HashAndFormat>) -> usize {
        let (blobs, mut complete) = self.reach(&roots).await;
        let known: HashMap<Hash, TaggedBlob> = self.lock().tagged.hashes.clone();
        let mut hashes = HashMap::with_capacity(blobs.len());
        let mut failed = 0;
        for hash in blobs {
            if let Some(&blob) = known.get(&hash).filter(|blob| blob.is_complete) {
                hashes.insert(hash, blob);
                continue;
            }
            let measured = self.measure(hash).await.unwrap_or_else(|error| {
                debug!(%hash, %error, "cannot measure a tagged blob");
                failed += 1;
                None
            });
            let is_complete = matches!(measured, Some((_, Some(_))));
            complete &= is_complete;
            let bytes = measured.map_or(0, |(bytes, _)| bytes);
            hashes.insert(hash, TaggedBlob { bytes, is_complete });
        }
        debug!(
            tags = roots.len(),
            blobs = hashes.len(),
            complete,
            "measured the tags"
        );
        let tagged = Tagged {
            roots,
            hashes,
            complete,
            measured: true,
        };
        let mut state = self.lock();
        let old = std::mem::replace(&mut state.tagged, tagged);
        for (hash, blob) in old.hashes {
            if !state.is_protected(&hash) && !state.entries.contains_key(&hash) {
                state.reclaiming.insert(hash, Reclaim::new(blob.bytes));
            }
        }
        failed
    }

    /// Measures the entries that are not known to be complete.
    ///
    /// A complete blob does not change, so it is measured once. An entry of
    /// a blob that two passes in a row find missing from the store, and that
    /// nothing else keeps, is removed. One pass is not enough: a reader
    /// touches a blob before its first fetch, and its temp tag can end
    /// between the listing and the measure. Returns the number of blobs the
    /// store could not report. Their entries keep their last measure.
    async fn measure_entries(&self) -> usize {
        let unknown: Vec<Hash> = self
            .lock()
            .entries
            .iter()
            .filter(|(_, entry)| entry.size.is_none())
            .map(|(hash, _)| *hash)
            .collect();
        let mut failed = 0;
        for hash in unknown {
            let measured = match self.measure(hash).await {
                Ok(measured) => measured,
                Err(error) => {
                    debug!(%hash, %error, "cannot measure a cached blob");
                    failed += 1;
                    continue;
                }
            };
            let mut state = self.lock();
            let protected = state.is_protected(&hash);
            let Some(entry) = state.entries.get_mut(&hash) else {
                continue;
            };
            match measured {
                Some((bytes, size)) => {
                    let bytes = bytes.max(self.config.min_entry_bytes);
                    (entry.bytes, entry.size, entry.missing) = (bytes, size, false);
                }
                None if protected => {}
                None if entry.missing => {
                    state.remove_missing(hash);
                    debug!(%hash, "dropped the entry of a blob not in the store");
                }
                None => entry.missing = true,
            }
        }
        failed
    }

    /// Stops counting blobs that garbage collection deleted.
    ///
    /// Warns once if evicted blobs stay in the store for long: the store's
    /// collection loop ends at its first error, and does not start again.
    /// Returns the number of blobs the store could not report. They stay
    /// reclaiming.
    async fn measure_reclaiming(&self) -> usize {
        let hashes: Vec<Hash> = self.lock().reclaiming.keys().copied().collect();
        let mut failed = 0;
        for hash in hashes {
            match self.store.blobs().status(hash).await {
                Ok(BlobStatus::NotFound) => {
                    self.lock().reclaiming.remove(&hash);
                }
                Ok(_) => {}
                Err(error) => {
                    debug!(%hash, %error, "cannot read the status of an evicted blob");
                    failed += 1;
                }
            }
        }
        let stalled = self
            .lock()
            .reclaiming
            .values()
            .any(|reclaim| reclaim.since.elapsed() >= RECLAIM_STALL);
        if self.reclaim_stalled.swap(stalled, Ordering::Relaxed) != stalled && stalled {
            warn!(
                after_s = RECLAIM_STALL.as_secs(),
                "evicted blobs are still in the store; is garbage collection on?"
            );
        }
        failed
    }

    /// Returns the usage, with the limit, and the bytes to release to get to the low water mark.
    fn account(&self, disk: &Disk) -> (Usage, u64) {
        let max_bytes = self.max_bytes.load(Ordering::Relaxed);
        let mut state = self.lock();
        let State {
            entries,
            temp_tagged,
            tagged,
            reclaiming,
            usage,
            ..
        } = &mut *state;
        let held = |hash: &Hash| tagged.hashes.contains_key(hash) || temp_tagged.contains(hash);
        let cached = entries
            .iter()
            .filter(|(hash, _)| !held(hash))
            .map(|(_, entry)| entry.bytes)
            .sum();
        let tagged_bytes = tagged.hashes.values().map(|blob| blob.bytes).sum();
        // Blobs held again are no longer reclaiming.
        reclaiming.retain(|hash, _| !entries.contains_key(hash) && !held(hash));
        let reclaiming_bytes = reclaiming.values().map(|reclaim| reclaim.bytes).sum();
        let limit = match &disk.free {
            Some(Ok(free)) => {
                self.free_unknown.store(false, Ordering::Relaxed);
                // A stop below the floor of the limit, as `bstop` below
                // `bcull` in cachefilesd: a fast download can fill the disk
                // before the next pass and garbage collection free it.
                let low = *free < self.config.min_free_bytes / 2;
                if self.disk_low.swap(low, Ordering::Relaxed) != low {
                    if low {
                        warn!(free, "little free disk space; admitting no new blobs");
                    } else {
                        info!(free, "enough free disk space again; admitting new blobs");
                    }
                }
                // The cache may use what is free above the minimum, what it
                // uses now, and what garbage collection is about to free.
                let room = free.saturating_sub(self.config.min_free_bytes);
                max_bytes.min(cached + reclaiming_bytes + room)
            }
            Some(Err(error)) => {
                self.disk_low.store(false, Ordering::Relaxed);
                if !self.free_unknown.swap(true, Ordering::Relaxed) {
                    warn!(%error, "cannot read the free disk space; only the maximum limits the cache");
                }
                max_bytes
            }
            None => max_bytes,
        };
        if limit >= max_bytes {
            self.did_evict_for_disk.store(false, Ordering::Relaxed);
        }
        let need = if cached > share(limit, self.config.high_water) {
            cached - share(limit, self.config.low_water)
        } else {
            0
        };
        *usage = Usage {
            cached,
            tagged: tagged_bytes,
            reclaiming: reclaiming_bytes,
            overhead: disk.overhead,
            limit,
            entries: entries.len(),
        };
        (*usage, need)
    }

    /// Evicts entries until `need` bytes are released, and queues the removal of their tags.
    fn release(&self, need: u64, limit: u64) -> Usage {
        let for_disk = limit < self.max_bytes.load(Ordering::Relaxed);
        let candidates = self.lock().candidates();
        // Sorted outside the lock, which every use takes: at 100k entries
        // the sort takes about 16 ms.
        let order = candidates.into_order(share(limit, self.config.probation_share));
        if for_disk && !self.did_evict_for_disk.swap(true, Ordering::Relaxed) {
            warn!(
                limit,
                "less than min_free_bytes is free on disk, so the cache evicts below its maximum"
            );
        }
        let mut state = self.lock();
        if for_disk {
            state.stats.disk_passes += 1;
        } else {
            state.stats.limit_passes += 1;
        }
        let mut released = 0;
        let mut count = 0usize;
        for candidate in order {
            if released >= need {
                break;
            }
            let hash = candidate.hash;
            // Used since the sort: keep it.
            let unchanged = state
                .entries
                .get(&hash)
                .is_some_and(|entry| entry.last_used_ms == candidate.last_used_ms);
            if !unchanged || state.is_protected(&hash) {
                continue;
            }
            if let Some(bytes) = state.evict(hash) {
                released += bytes;
                count += 1;
                debug!(%hash, bytes, "evicted");
            }
        }
        let usage = state.usage;
        info!(
            released,
            entries = count,
            cached = usage.cached,
            limit = usage.limit,
            for_disk,
            "evicted blobs"
        );
        usage
    }

    /// Saves the order of use, if there is a state directory, on a blocking thread.
    async fn save(&self) -> Result<(), CacheError> {
        let Some(snapshot) = self.snapshot.clone() else {
            return Ok(());
        };
        let state = self.state.clone();
        tokio::task::spawn_blocking(move || snapshot.save(&state))
            .await
            .map_err(state_failed)?
            .map_err(state_failed)
    }

    /// Returns the pause after a pass, so that passes take a tenth of the time.
    fn pause(&self) -> Duration {
        let took = Duration::from_millis(self.pass_ms.load(Ordering::Relaxed));
        MIN_PASS_GAP.max(took.saturating_mul(PASS_SHARE))
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().expect("poisoned")
    }
}

/// What woke the eviction task.
enum Event {
    Woken,
    Pass,
    Save,
}

/// The eviction task: passes, and saves of the order of use.
async fn run(inner: Arc<Inner>) {
    let mut next_pass = tokio::time::Instant::now();
    let first_save = tokio::time::Instant::now() + inner.config.save_interval;
    let mut saves = tokio::time::interval_at(first_save, inner.config.save_interval);
    saves.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut failing = false;
    loop {
        let event = tokio::select! {
            () = inner.wake.notified() => Event::Woken,
            () = tokio::time::sleep_until(next_pass) => Event::Pass,
            _ = saves.tick() => Event::Save,
        };
        match event {
            Event::Woken => {
                next_pass = next_pass.min(tokio::time::Instant::now() + inner.pause());
            }
            Event::Pass => {
                match inner.pass().await {
                    Ok(_) if failing => {
                        info!("eviction passes work again");
                        failing = false;
                    }
                    Ok(_) => {}
                    // Logged once per failure streak, since passes come often.
                    Err(error) if !failing => {
                        warn!(%error, "eviction pass failed");
                        failing = true;
                    }
                    Err(error) => debug!(%error, "eviction pass failed again"),
                }
                next_pass =
                    tokio::time::Instant::now() + inner.config.eviction_interval.max(inner.pause());
            }
            Event::Save => {
                if let Err(error) = inner.save().await {
                    warn!(%error, "cannot save the cache state");
                }
            }
        }
    }
}

#[allow(
    clippy::cast_precision_loss,
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    reason = "a share of a byte count needs no more precision than f64 has, and is positive"
)]
fn share(bytes: u64, share: f64) -> u64 {
    (bytes as f64 * share) as u64
}

#[track_caller]
fn store_failed(error: impl std::error::Error + Send + Sync + 'static) -> CacheError {
    e!(CacheError::Store, AnyError::from_std(error))
}

#[track_caller]
fn state_failed(error: impl std::error::Error + Send + Sync + 'static) -> CacheError {
    e!(CacheError::State, AnyError::from_std(error))
}

#[cfg(test)]
mod tests {
    use iroh_blobs::store::mem::MemStore;
    use n0_future::future::poll_once;

    use super::*;

    #[tokio::test]
    async fn only_a_new_entry_wakes_the_eviction_task() {
        let cache = BlobCache::new(MemStore::new(), CacheConfig::new(1 << 30))
            .await
            .unwrap();
        cache.task.abort();
        tokio::task::yield_now().await;
        let hash = Hash::new(b"blob");
        cache.touch(hash, None).await.unwrap();
        assert!(poll_once(cache.inner.wake.notified()).await.is_some());
        cache.touch(hash, None).await.unwrap();
        cache.touch(hash, Some("a")).await.unwrap();
        cache.touch(hash, Some("a")).await.unwrap();
        assert!(poll_once(cache.inner.wake.notified()).await.is_none());
    }

    #[tokio::test]
    async fn other_tags_are_every_tag_but_the_membership_tags() {
        let store = MemStore::new();
        let cache = BlobCache::new(store.clone(), CacheConfig::new(1 << 30))
            .await
            .unwrap();
        cache.task.abort();
        let hash = Hash::new(b"blob");
        cache.touch(hash, None).await.unwrap();
        cache.touch(hash, Some("a")).await.unwrap();
        // Names that sort right before, between, and after the `cache/` tags.
        let names = ["a", "cache", "cache.", "cache0", "cachez", "z"];
        let tags = store.tags();
        for name in names {
            tags.set(name, HashAndFormat::raw(hash)).await.unwrap();
        }
        let other_tags = cache.inner.other_tags().await.unwrap();
        let listed: Vec<Tag> = other_tags.into_iter().map(|(name, _)| name).collect();
        assert_eq!(listed, names.map(Tag::from));
    }

    #[tokio::test]
    async fn a_tag_set_during_a_reconcile_keeps_its_entry() {
        let store = MemStore::new();
        let cache = BlobCache::new(store.clone(), CacheConfig::new(1 << 30))
            .await
            .unwrap();
        cache.task.abort();
        let [gone, queued, added] = ["gone", "queued", "added"].map(Hash::new);
        cache.touch(gone, None).await.unwrap();
        let tags = store.tags();
        tags.delete(format!("cache/{gone}")).await.unwrap();
        let name = format!("cache/new/{added}");
        tags.set(name, HashAndFormat::raw(added)).await.unwrap();
        cache.inner.lock().touch(queued, None);
        assert_eq!(cache.inner.reconcile().await.unwrap(), (1, 1));
        let state = cache.inner.lock();
        assert!(state.entries.contains_key(&queued));
        assert!(state.entries.contains_key(&added));
        assert!(!state.entries.contains_key(&gone));
    }
}
