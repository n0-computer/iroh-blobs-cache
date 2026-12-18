//! The state of a cache in memory, and the membership tags it queues.

use std::{
    collections::{HashMap, HashSet, VecDeque, hash_map},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use iroh_blobs::{BlobFormat, Hash, HashAndFormat, api::Tag};

use crate::usage::{GroupUsage, Stats, Usage};

/// Number of evicted hashes kept to count refetches, 128 KiB.
const EVICTED_RING_LEN: usize = 4096;

/// A change to the membership tags.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum TagOp {
    /// Sets the tag to the raw blob.
    Set(Tag, Hash),
    Delete(Tag),
    /// Deletes every tag starting with these bytes.
    DeletePrefix(Vec<u8>),
}

impl TagOp {
    /// Returns whether applying it changes the tag `name`.
    fn affects(&self, name: &Tag) -> bool {
        match self {
            Self::Set(tag, _) | Self::Delete(tag) => tag == name,
            Self::DeletePrefix(prefix) => name.0.starts_with(prefix),
        }
    }
}

/// The start of every membership tag of a cache: a name and a `/`, such as `cache/`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Prefix(String);

impl Prefix {
    /// Returns the prefix, or `None` if it is not a name followed by `/`.
    ///
    /// A name is ASCII letters, digits, `-`, `_` and `.`.
    pub(crate) fn new(prefix: &str) -> Option<Self> {
        // A name has no `/`, so no prefix is the start of another.
        let name = prefix.strip_suffix('/')?;
        let is_name = !name.is_empty()
            && name
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"-_.".contains(&byte));
        is_name.then(|| Self(prefix.to_owned()))
    }

    pub(crate) fn as_str(&self) -> &str {
        &self.0
    }

    /// Returns the prefix without its `/`.
    pub(crate) fn name(&self) -> &str {
        self.0.strip_suffix('/').unwrap_or(&self.0)
    }

    /// Returns the first tag name after every name starting with the prefix.
    pub(crate) fn end(&self) -> String {
        // `0` follows `/` in ASCII.
        format!("{}0", self.name())
    }

    /// Returns the membership tag of `hash` in `group`, or without a group.
    pub(crate) fn tag_name(&self, group: Option<&str>, hash: Hash) -> Tag {
        match group {
            Some(group) => Tag::from(format!("{}{}/{hash}", self.0, escape(group))),
            None => Tag::from(format!("{}{hash}", self.0)),
        }
    }

    /// Returns the prefix of every membership tag of `group`.
    fn group_prefix(&self, group: &str) -> Vec<u8> {
        format!("{}{}/", self.0, escape(group)).into_bytes()
    }

    /// Returns the group of the membership tag `name` of `content`, or `None` for no group.
    ///
    /// # Errors
    ///
    /// Returns [`ForeignTag`] for a tag the cache did not set.
    pub(crate) fn group_of(
        &self,
        name: &Tag,
        content: HashAndFormat,
    ) -> Result<Option<String>, ForeignTag> {
        let rest = name.0.strip_prefix(self.0.as_bytes()).ok_or(ForeignTag)?;
        let rest = std::str::from_utf8(rest).map_err(|_| ForeignTag)?;
        let group = match rest.rsplit_once('/') {
            Some((group, _)) => Some(unescape(group).ok_or(ForeignTag)?),
            None => None,
        };
        // Eviction deletes the name the cache sets for the content, so a tag
        // under any other name would stay forever.
        let is_own = content.format == BlobFormat::Raw
            && self.tag_name(group.as_deref(), content.hash) == *name;
        is_own.then_some(group).ok_or(ForeignTag)
    }
}

impl Default for Prefix {
    fn default() -> Self {
        Self(crate::config::DEFAULT_TAG_PREFIX.to_owned())
    }
}

/// A tag under a cache's prefix that the cache did not set.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ForeignTag;

/// Escapes `%` and `/` in `group`, so a group never reads as a hash or as another group.
fn escape(group: &str) -> String {
    group.replace('%', "%25").replace('/', "%2F")
}

/// Returns the group that [`escape`] turned into `group`, or `None` if it did not.
fn unescape(group: &str) -> Option<String> {
    let mut parts = group.split('%');
    let mut out = String::with_capacity(group.len());
    out.push_str(parts.next()?);
    for part in parts {
        let (character, rest) = match (part.strip_prefix("25"), part.strip_prefix("2F")) {
            (Some(rest), _) => ('%', rest),
            (_, Some(rest)) => ('/', rest),
            (None, None) => return None,
        };
        out.push(character);
        out.push_str(rest);
    }
    Some(out)
}

/// A single group of an entry, with its own membership tag.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Membership {
    /// The group, or `None` for a use without a group.
    pub(crate) group: Option<String>,
    /// Last use in this group, in milliseconds since the Unix epoch.
    pub(crate) last_used_ms: u64,
    /// Whether the store has its tag, and no queued change affects the tag.
    pub(crate) has_tag: bool,
}

/// A blob in the cache.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Entry {
    /// Last use in any group, in milliseconds since the Unix epoch, or zero if unknown.
    pub(crate) last_used_ms: u64,
    /// Number of uses at least the use gap apart, up to 255.
    pub(crate) uses: u8,
    /// Bytes that evicting the entry frees, as the last pass measured them, at least the minimum.
    pub(crate) bytes: u64,
    /// Size of the blob once it is complete, after which it does not change.
    pub(crate) size: Option<u64>,
    /// The groups of the entry, one per membership tag. Never empty.
    pub(crate) groups: Vec<Membership>,
    /// Whether the last pass found the blob missing from the store.
    pub(crate) is_missing: bool,
}

impl Entry {
    fn new(
        last_used_ms: u64,
        groups: impl IntoIterator<Item = Option<String>>,
        has_tag: bool,
    ) -> Self {
        Self {
            last_used_ms,
            uses: 1,
            bytes: 0,
            size: None,
            groups: groups
                .into_iter()
                .map(|group| Membership {
                    group,
                    last_used_ms,
                    has_tag,
                })
                .collect(),
            is_missing: false,
        }
    }

    fn membership(&mut self, group: Option<&str>) -> Option<&mut Membership> {
        self.groups.iter_mut().find(|m| m.group.as_deref() == group)
    }

    fn has(&self, group: Option<&str>) -> bool {
        self.groups.iter().any(|m| m.group.as_deref() == group)
    }

    /// Returns whether a tag in the store keeps the entry for a use in `group`.
    fn is_tagged(&self, group: Option<&str>) -> bool {
        let mut tags = self.groups.iter().filter(|m| m.has_tag);
        match group {
            // A use without a group adds no membership, so any tag keeps it.
            None => tags.next().is_some(),
            Some(_) => tags.any(|m| m.group.as_deref() == group),
        }
    }
}

/// What the store's named tags keep, as a pass last measured it.
#[derive(Debug, Default)]
pub(crate) struct TaggedContent {
    /// The content the tags name.
    pub(crate) roots: HashSet<HashAndFormat>,
    /// Every tagged blob, roots and children.
    pub(crate) hashes: HashMap<Hash, TaggedBlob>,
    /// Whether every tagged blob was complete, so that the set cannot grow.
    pub(crate) is_complete: bool,
    /// Whether the tags were measured at all.
    pub(crate) is_measured: bool,
}

/// A blob a named tag keeps, as a pass last measured it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct TaggedBlob {
    pub(crate) bytes: u64,
    pub(crate) is_complete: bool,
}

/// A blob out of the cache, before garbage collection deletes it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Reclaim {
    pub(crate) bytes: u64,
    /// When it left the cache.
    pub(crate) since: Instant,
}

impl Reclaim {
    pub(crate) fn new(bytes: u64) -> Self {
        let since = Instant::now();
        Self { bytes, since }
    }
}

/// A ring of the last [`EVICTED_RING_LEN`] evicted hashes, as the ghost queue of S3-FIFO.
#[derive(Debug, Default)]
struct EvictedRing {
    /// Evictions in order, each with its sequence number.
    order: VecDeque<(u64, Hash)>,
    /// The sequence number of the last eviction of each hash not used since.
    last_seqs: HashMap<Hash, u64>,
    next_seq: u64,
}

impl EvictedRing {
    fn push(&mut self, hash: Hash) {
        if self.order.len() == EVICTED_RING_LEN
            && let Some((seq, old)) = self.order.pop_front()
            && self.last_seqs.get(&old) == Some(&seq)
        {
            self.last_seqs.remove(&old);
        }
        self.order.push_back((self.next_seq, hash));
        self.last_seqs.insert(hash, self.next_seq);
        self.next_seq += 1;
    }

    /// Removes `hash`, and returns whether it was there.
    fn take(&mut self, hash: &Hash) -> bool {
        self.last_seqs.remove(hash).is_some()
    }
}

/// An entry eviction may remove.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Candidate {
    pub(crate) last_used_ms: u64,
    pub(crate) hash: Hash,
    pub(crate) bytes: u64,
}

/// The entries eviction may remove: on probation (used once), and the rest.
#[derive(Debug, Default)]
pub(crate) struct Candidates {
    probation: Vec<Candidate>,
    main: Vec<Candidate>,
}

impl Candidates {
    /// Returns the candidates in the order eviction removes them.
    ///
    /// While the entries on probation take more than `allowance` bytes, the
    /// least recently used of them go first. The main segment follows, least
    /// recently used first, and then the rest of probation. This sorts, so
    /// call it without the state lock.
    pub(crate) fn into_order(self, allowance: u64) -> Vec<Candidate> {
        let Self {
            mut probation,
            mut main,
        } = self;
        probation.sort_unstable();
        main.sort_unstable();
        let mut probation_bytes: u64 = probation.iter().map(|c| c.bytes).sum();
        let mut first = 0;
        for candidate in &probation {
            if probation_bytes <= allowance {
                break;
            }
            probation_bytes -= candidate.bytes;
            first += 1;
        }
        let rest = probation.split_off(first);
        probation.extend(main);
        probation.extend(rest);
        probation
    }
}

/// The groups of the membership tags in the store, by blob.
pub(crate) type MembershipTags = HashMap<Hash, Vec<Option<String>>>;

/// The entries of a cache and their queued tag changes, behind a single lock.
#[derive(Debug, Default)]
pub(crate) struct State {
    pub(crate) prefix: Prefix,
    pub(crate) entries: HashMap<Hash, Entry>,
    /// Every blob the temp tags kept at the last pass, roots and children.
    pub(crate) temp_tagged: HashSet<Hash>,
    pub(crate) tagged: TaggedContent,
    pub(crate) reclaims: HashMap<Hash, Reclaim>,
    /// Membership tag changes not applied to the store yet, oldest first.
    ops: VecDeque<TagOp>,
    /// Number of tag changes the store applied.
    pub(crate) applied_ops: u64,
    /// The time of the last use. Every use moves it forward.
    clock_ms: u64,
    /// [`crate::CacheConfig::use_gap`] in milliseconds.
    use_gap_ms: u64,
    /// The state after the last pass, kept up to date by removals.
    pub(crate) usage: Usage,
    pub(crate) stats: Stats,
    evicted: EvictedRing,
}

impl State {
    pub(crate) fn new(prefix: Prefix, use_gap: Duration) -> Self {
        Self {
            prefix,
            use_gap_ms: u64::try_from(use_gap.as_millis()).unwrap_or(u64::MAX),
            ..Self::default()
        }
    }

    /// Records a use if a tag in the store keeps `hash` for `group`, and returns whether it did.
    pub(crate) fn try_touch(&mut self, hash: Hash, group: Option<&str>) -> bool {
        let is_tagged = self
            .entries
            .get(&hash)
            .is_some_and(|entry| entry.is_tagged(group));
        if is_tagged {
            self.touch(hash, group);
        }
        is_tagged
    }

    /// Returns whether the entry of `hash` waits for a queued tag to keep it for `group`.
    pub(crate) fn is_pending(&self, hash: Hash, group: Option<&str>) -> bool {
        self.entries
            .get(&hash)
            .is_some_and(|entry| !entry.is_tagged(group))
    }

    /// Records a use of `hash` in `group`, adding an entry or a membership.
    ///
    /// A new membership queues its tag. A use without a group leaves the
    /// groups of an existing entry alone.
    pub(crate) fn touch(&mut self, hash: Hash, group: Option<&str>) {
        // Uses keep their order within a millisecond and when the clock steps
        // back. Wall clock time lets the order survive a restart.
        let now = now_ms().max(self.clock_ms + 1);
        self.clock_ms = now;
        match self.entries.entry(hash) {
            hash_map::Entry::Occupied(mut occupied) => {
                let entry = occupied.get_mut();
                if now.saturating_sub(entry.last_used_ms) >= self.use_gap_ms {
                    entry.uses = entry.uses.saturating_add(1);
                }
                entry.last_used_ms = now;
                if group.is_none() {
                    return;
                }
                if let Some(membership) = entry.membership(group) {
                    membership.last_used_ms = now;
                    return;
                }
                let group = group.map(str::to_owned);
                let last_used_ms = now;
                entry.groups.push(Membership {
                    group,
                    last_used_ms,
                    has_tag: false,
                });
            }
            hash_map::Entry::Vacant(vacant) => {
                vacant.insert(Entry::new(now, [group.map(str::to_owned)], false));
                self.usage.entries += 1;
                if self.evicted.take(&hash) {
                    self.stats.refetched += 1;
                }
                self.cancel_reclaim(&hash);
            }
        }
        let name = self.prefix.tag_name(group, hash);
        // A touch applies the queue up to its tag, so a new tag goes first and
        // replaces the queued changes to it. A removal by prefix stays ahead.
        let has_queued_prefix_deletion = self
            .ops
            .iter()
            .any(|op| matches!(op, TagOp::DeletePrefix(_)) && op.affects(&name));
        if has_queued_prefix_deletion {
            self.ops.push_back(TagOp::Set(name, hash));
        } else {
            self.ops.retain(|op| !op.affects(&name));
            self.ops.push_front(TagOp::Set(name, hash));
        }
    }

    /// Returns whether something else keeps `hash`: another named tag or a temp tag.
    pub(crate) fn is_protected(&self, hash: &Hash) -> bool {
        self.tagged.hashes.contains_key(hash) || self.temp_tagged.contains(hash)
    }

    /// Removes the entry of `hash` without touching its tags.
    ///
    /// Unless something else keeps the blob, it counts as reclaiming.
    fn drop_entry(&mut self, hash: Hash) -> Option<Entry> {
        let entry = self.entries.remove(&hash)?;
        self.usage.entries = self.usage.entries.saturating_sub(1);
        if !self.is_protected(&hash) {
            self.usage.cached = self.usage.cached.saturating_sub(entry.bytes);
            self.usage.reclaiming += entry.bytes;
            self.reclaims.insert(hash, Reclaim::new(entry.bytes));
        }
        Some(entry)
    }

    /// Removes the entry of `hash`, and queues the removal of its tags.
    pub(crate) fn remove(&mut self, hash: Hash) -> Option<Entry> {
        let entry = self.drop_entry(hash)?;
        for membership in &entry.groups {
            let name = self.prefix.tag_name(membership.group.as_deref(), hash);
            self.ops.push_back(TagOp::Delete(name));
        }
        Some(entry)
    }

    /// Removes the entry of `hash` to free space, counts it, and returns its bytes.
    pub(crate) fn evict(&mut self, hash: Hash) -> Option<u64> {
        let entry = self.remove(hash)?;
        self.stats.evicted += 1;
        self.stats.evicted_bytes += entry.bytes;
        self.evicted.push(hash);
        Some(entry.bytes)
    }

    /// Stops counting `hash` as reclaiming.
    pub(crate) fn cancel_reclaim(&mut self, hash: &Hash) {
        if let Some(reclaim) = self.reclaims.remove(hash) {
            self.usage.reclaiming = self.usage.reclaiming.saturating_sub(reclaim.bytes);
        }
    }

    /// Returns the entries eviction may remove: those nothing else keeps.
    pub(crate) fn candidates(&self) -> Candidates {
        let mut candidates = Candidates::default();
        for (hash, entry) in &self.entries {
            if self.is_protected(hash) {
                continue;
            }
            let candidate = Candidate {
                last_used_ms: entry.last_used_ms,
                hash: *hash,
                bytes: entry.bytes,
            };
            if entry.uses > 1 {
                candidates.main.push(candidate);
            } else {
                candidates.probation.push(candidate);
            }
        }
        candidates
    }

    /// Returns every group with its entries, bytes, and last use, most recent first.
    pub(crate) fn group_usages(&self) -> Vec<GroupUsage> {
        let mut usages: Vec<GroupUsage> = self.collect_groups(|_| true).into_values().collect();
        usages.sort_unstable_by(|a, b| b.last_used.cmp(&a.last_used).then(a.name.cmp(&b.name)));
        usages
    }

    /// Returns group `name` with its entries, bytes, and last use, or `None` if it has none.
    pub(crate) fn group_usage(&self, name: &str) -> Option<GroupUsage> {
        self.collect_groups(|group| group == name).remove(name)
    }

    /// Returns every group that `is_wanted` accepts, with its entries, bytes, and last use.
    fn collect_groups(&self, is_wanted: impl Fn(&str) -> bool) -> HashMap<&str, GroupUsage> {
        let mut usages: HashMap<&str, GroupUsage> = HashMap::new();
        for entry in self.entries.values() {
            for membership in &entry.groups {
                let Some(name) = membership.group.as_deref().filter(|name| is_wanted(name)) else {
                    continue;
                };
                let last_used = UNIX_EPOCH + Duration::from_millis(membership.last_used_ms);
                let usage = usages.entry(name).or_insert_with(|| GroupUsage {
                    name: name.to_owned(),
                    entries: 0,
                    bytes: 0,
                    last_used,
                });
                usage.entries += 1;
                usage.bytes += entry.bytes;
                usage.last_used = usage.last_used.max(last_used);
            }
        }
        usages
    }

    /// Removes group `name` and the entries left without a group, and returns their cached bytes.
    pub(crate) fn forget(&mut self, name: &str) -> u64 {
        let mut did_find = false;
        let mut orphans = Vec::new();
        for (hash, entry) in &mut self.entries {
            let before = entry.groups.len();
            entry.groups.retain(|m| m.group.as_deref() != Some(name));
            did_find |= entry.groups.len() != before;
            if entry.groups.is_empty() {
                orphans.push(*hash);
            }
        }
        if !did_find {
            return 0;
        }
        self.ops
            .push_back(TagOp::DeletePrefix(self.prefix.group_prefix(name)));
        let mut bytes = 0;
        for hash in orphans {
            let is_protected = self.is_protected(&hash);
            if let Some(entry) = self.drop_entry(hash)
                && !is_protected
            {
                bytes += entry.bytes;
            }
        }
        bytes
    }

    /// Removes every entry and group, and queues the removal of every tag.
    pub(crate) fn clear(&mut self) {
        let prefix = self.prefix.as_str().as_bytes().to_vec();
        self.ops.push_back(TagOp::DeletePrefix(prefix));
        let hashes: Vec<Hash> = self.entries.keys().copied().collect();
        for hash in hashes {
            self.drop_entry(hash);
        }
        // Hashes of evicted content are a browsing history too.
        self.evicted = EvictedRing::default();
        self.usage.cached = 0;
    }

    /// Returns the memberships the entries or `tags` have, but not both.
    pub(crate) fn differences(&self, tags: &MembershipTags) -> Vec<(Hash, Option<String>)> {
        let mut differences = Vec::new();
        for (hash, entry) in &self.entries {
            let tag_groups = tags.get(hash);
            for membership in &entry.groups {
                if !tag_groups.is_some_and(|groups| groups.contains(&membership.group)) {
                    differences.push((*hash, membership.group.clone()));
                }
            }
        }
        for (hash, groups) in tags {
            let entry = self.entries.get(hash);
            for group in groups {
                if !entry.is_some_and(|entry| entry.has(group.as_deref())) {
                    differences.push((*hash, group.clone()));
                }
            }
        }
        differences
    }

    /// Makes the entries match `tags`, and returns the number of entries added and removed.
    ///
    /// Call it only while no tag change is queued or running. Tags without an
    /// entry become entries with no known use, so they go first.
    pub(crate) fn reconcile(&mut self, tags: MembershipTags) -> (usize, usize) {
        let mut tag_groups: HashMap<Hash, HashSet<Option<String>>> = HashMap::new();
        for (hash, groups) in tags {
            tag_groups.entry(hash).or_default().extend(groups);
        }
        let mut orphans = Vec::new();
        for (hash, entry) in &mut self.entries {
            let groups = tag_groups.remove(hash).unwrap_or_default();
            entry.groups.retain(|m| groups.contains(&m.group));
            for group in groups {
                if !entry.has(group.as_deref()) {
                    let last_used_ms = 0;
                    entry.groups.push(Membership {
                        group,
                        last_used_ms,
                        has_tag: true,
                    });
                }
            }
            if entry.groups.is_empty() {
                orphans.push(*hash);
            }
        }
        let removed = orphans.len();
        for hash in orphans {
            self.drop_entry(hash);
        }
        let added = tag_groups.len();
        for (hash, groups) in tag_groups {
            self.entries.insert(hash, Entry::new(0, groups, true));
            self.usage.entries += 1;
        }
        (added, removed)
    }

    /// Gives entries not used since the start their saved last use and use count.
    ///
    /// Entries without a saved use get `unknown_ms` as their last use, and
    /// stay on probation.
    pub(crate) fn seed_uses(&mut self, saved: &HashMap<Hash, (u64, u8)>, unknown_ms: u64) {
        let now = now_ms();
        for (hash, entry) in &mut self.entries {
            if entry.last_used_ms != 0 {
                continue;
            }
            let (last_used_ms, uses) = saved.get(hash).copied().unwrap_or((unknown_ms, 1));
            // A use saved before the clock stepped back counts as now, so that
            // later uses follow it.
            let last_used_ms = last_used_ms.min(now);
            entry.last_used_ms = last_used_ms;
            entry.uses = entry.uses.max(uses);
            // The use per group is not saved. The last use of all is the
            // closest guess.
            for membership in &mut entry.groups {
                membership.last_used_ms = membership.last_used_ms.max(last_used_ms);
            }
            self.clock_ms = self.clock_ms.max(last_used_ms);
        }
    }

    /// Returns the last use and the number of uses of every entry.
    pub(crate) fn uses(&self) -> Vec<(Hash, u64, u8)> {
        self.entries
            .iter()
            .map(|(hash, entry)| (*hash, entry.last_used_ms, entry.uses))
            .collect()
    }

    /// Returns the oldest queued tag change.
    pub(crate) fn next_op(&self) -> Option<TagOp> {
        self.ops.front().cloned()
    }

    /// Removes `op` from the front of the queue, after the store applied it.
    pub(crate) fn finish_op(&mut self, op: &TagOp) {
        self.applied_ops += 1;
        // A change queued in front of `op` while the store applied it must not
        // count as applied. Applying `op` again does no harm.
        if self.ops.front() != Some(op) {
            return;
        }
        let Some(TagOp::Set(name, hash)) = self.ops.pop_front() else {
            return;
        };
        // A later change to the tag, such as the removal of an evicted
        // entry, decides whether it stays.
        if self.ops.iter().any(|op| op.affects(&name)) {
            return;
        }
        let Some(entry) = self.entries.get_mut(&hash) else {
            return;
        };
        for membership in &mut entry.groups {
            if self.prefix.tag_name(membership.group.as_deref(), hash) == name {
                membership.has_tag = true;
            }
        }
    }
}

/// Returns the time in milliseconds since the Unix epoch.
pub(crate) fn now_ms() -> u64 {
    time_ms(SystemTime::now())
}

/// Returns `time` in milliseconds since the Unix epoch.
pub(crate) fn time_ms(time: SystemTime) -> u64 {
    time.duration_since(UNIX_EPOCH)
        .map(|duration| u64::try_from(duration.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hash(seed: u8) -> Hash {
        Hash::new([seed])
    }

    fn tag_name(group: Option<&str>, hash: Hash) -> Tag {
        Prefix::default().tag_name(group, hash)
    }

    /// Returns the oldest queued tag change, and applies it.
    fn apply_next(state: &mut State) -> Option<TagOp> {
        let op = state.next_op()?;
        state.finish_op(&op);
        Some(op)
    }

    /// Returns the queued tag changes, and applies them.
    fn drain_ops(state: &mut State) -> Vec<TagOp> {
        std::iter::from_fn(|| apply_next(state)).collect()
    }

    #[test]
    fn uses_keep_their_order_within_one_millisecond() {
        let mut state = State::default();
        for seed in 0..100 {
            state.touch(hash(seed), None);
        }
        let mut order: Vec<(u64, u8)> = (0..100)
            .map(|seed| (state.entries[&hash(seed)].last_used_ms, seed))
            .collect();
        order.sort_unstable();
        let seeds: Vec<u8> = order.into_iter().map(|(_, seed)| seed).collect();
        assert_eq!(seeds, (0..100).collect::<Vec<u8>>());
    }

    #[test]
    fn a_new_membership_queues_its_tag() {
        let mut state = State::default();
        state.touch(hash(1), None);
        assert_eq!(
            drain_ops(&mut state),
            vec![TagOp::Set(tag_name(None, hash(1)), hash(1))]
        );
        assert!(state.try_touch(hash(1), None));
        assert!(!state.try_touch(hash(1), Some("a")));
        state.touch(hash(1), Some("a"));
        assert!(!state.try_touch(hash(1), Some("a")));
        assert_eq!(
            drain_ops(&mut state),
            vec![TagOp::Set(tag_name(Some("a"), hash(1)), hash(1))]
        );
        assert!(state.try_touch(hash(1), Some("a")));
        assert!(!state.try_touch(hash(2), None));
        assert_eq!(state.entries[&hash(1)].uses, 4);
    }

    #[test]
    fn a_use_without_a_group_adds_no_membership() {
        let mut state = State::default();
        state.touch(hash(1), Some("a"));
        drain_ops(&mut state);
        state.touch(hash(1), None);
        assert_eq!(state.entries[&hash(1)].groups.len(), 1);
        assert_eq!(drain_ops(&mut state), []);
    }

    #[test]
    fn a_tagged_entry_is_used_while_other_tag_changes_wait() {
        let mut state = State::default();
        state.touch(hash(1), Some("a"));
        state.touch(hash(2), None);
        drain_ops(&mut state);
        state.remove(hash(2));
        state.touch(hash(3), None);
        assert!(state.try_touch(hash(1), Some("a")));
        assert!(state.try_touch(hash(1), None));
        assert!(!state.try_touch(hash(3), None));
        assert!(state.is_pending(hash(3), None));
    }

    #[test]
    fn a_new_tag_goes_before_changes_to_other_tags() {
        let mut state = State::default();
        state.touch(hash(1), None);
        drain_ops(&mut state);
        state.remove(hash(1));
        state.touch(hash(2), None);
        assert_eq!(
            drain_ops(&mut state),
            vec![
                TagOp::Set(tag_name(None, hash(2)), hash(2)),
                TagOp::Delete(tag_name(None, hash(1))),
            ]
        );
    }

    #[test]
    fn a_tag_set_again_replaces_its_queued_removal() {
        let mut state = State::default();
        state.touch(hash(1), Some("a"));
        state.touch(hash(2), Some("a"));
        drain_ops(&mut state);
        state.remove(hash(1));
        state.remove(hash(2));
        state.touch(hash(1), Some("a"));
        apply_next(&mut state);
        assert!(!state.is_pending(hash(1), Some("a")));
        assert_eq!(
            drain_ops(&mut state),
            vec![TagOp::Delete(tag_name(Some("a"), hash(2)))]
        );
    }

    #[test]
    fn a_tag_removed_and_set_again_waits_for_the_last_change() {
        let mut state = State::default();
        state.touch(hash(1), Some("a"));
        state.forget("a");
        state.touch(hash(1), Some("a"));
        apply_next(&mut state);
        assert!(state.is_pending(hash(1), Some("a")));
        assert_eq!(drain_ops(&mut state).len(), 2);
        assert!(!state.is_pending(hash(1), Some("a")));
    }

    #[test]
    fn a_tag_queued_in_front_of_a_running_change_stays_pending() {
        let mut state = State::default();
        state.touch(hash(1), None);
        drain_ops(&mut state);
        state.remove(hash(1));
        let running = state.next_op().unwrap();
        state.touch(hash(2), None);
        state.finish_op(&running);
        assert!(state.is_pending(hash(2), None));
        assert_eq!(
            drain_ops(&mut state),
            vec![TagOp::Set(tag_name(None, hash(2)), hash(2)), running]
        );
    }

    #[test]
    fn uses_within_the_gap_count_once() {
        let mut state = State::new(Prefix::default(), Duration::from_secs(60));
        for _ in 0..40 {
            state.touch(hash(1), None);
        }
        assert_eq!(state.entries[&hash(1)].uses, 1);
        state.entries.get_mut(&hash(1)).unwrap().last_used_ms -= 60_000;
        state.touch(hash(1), None);
        assert_eq!(state.entries[&hash(1)].uses, 2);
    }

    #[test]
    fn a_removed_entry_queues_the_removal_of_its_tags() {
        let mut state = State::default();
        state.touch(hash(1), Some("a"));
        state.touch(hash(1), Some("b"));
        drain_ops(&mut state);
        state.remove(hash(1));
        assert_eq!(
            drain_ops(&mut state),
            vec![
                TagOp::Delete(tag_name(Some("a"), hash(1))),
                TagOp::Delete(tag_name(Some("b"), hash(1))),
            ]
        );
    }

    #[test]
    fn a_removed_entry_is_reclaiming_until_used_again_unless_protected() {
        let mut state = State::default();
        state.touch(hash(1), None);
        state.entries.get_mut(&hash(1)).unwrap().bytes = 100;
        state.usage.cached = 100;
        state.remove(hash(1));
        assert_eq!((state.usage.reclaiming, state.usage.cached), (100, 0));
        state.touch(hash(1), None);
        assert_eq!(state.usage.reclaiming, 0);
        assert!(state.reclaims.is_empty());
        state.temp_tagged.insert(hash(1));
        state.remove(hash(1));
        assert!(state.reclaims.is_empty());
    }

    #[test]
    fn differences_are_the_memberships_on_one_side_only() {
        let mut state = State::default();
        state.touch(hash(1), Some("a"));
        state.touch(hash(1), Some("b"));
        state.touch(hash(2), None);
        let tags = MembershipTags::from([
            (hash(1), vec![Some("a".into()), Some("c".into())]),
            (hash(3), vec![None]),
        ]);
        let mut differences = state.differences(&tags);
        differences.sort();
        let mut expected = vec![
            (hash(1), Some("b".into())),
            (hash(1), Some("c".into())),
            (hash(2), None),
            (hash(3), None),
        ];
        expected.sort();
        assert_eq!(differences, expected);
    }

    #[test]
    fn saved_uses_apply_to_entries_not_used_since() {
        let mut state = State::default();
        let tags = MembershipTags::from([(hash(1), vec![Some("a".into())]), (hash(2), vec![None])]);
        state.reconcile(tags);
        state.touch(hash(2), None);
        state.seed_uses(&HashMap::from([(hash(1), (5, 3)), (hash(2), (7, 9))]), 1);
        let one = &state.entries[&hash(1)];
        assert_eq!(
            (one.last_used_ms, one.uses, one.groups[0].last_used_ms),
            (5, 3, 5)
        );
        assert_ne!(state.entries[&hash(2)].last_used_ms, 7);
    }

    #[test]
    fn entries_without_a_saved_use_get_the_time_of_the_save() {
        let mut state = State::default();
        state.reconcile(MembershipTags::from([(hash(1), vec![None])]));
        state.seed_uses(&HashMap::new(), 9);
        let entry = &state.entries[&hash(1)];
        assert_eq!((entry.last_used_ms, entry.uses), (9, 1));
    }

    #[test]
    fn a_saved_use_after_now_counts_as_now() {
        let mut state = State::default();
        state.reconcile(MembershipTags::from([
            (hash(1), vec![None]),
            (hash(2), vec![None]),
        ]));
        state.seed_uses(&HashMap::from([(hash(1), (u64::MAX, 2))]), u64::MAX);
        let now = now_ms();
        assert!(
            state
                .entries
                .values()
                .all(|entry| entry.last_used_ms <= now)
        );
        assert!(state.clock_ms <= now);
    }

    #[test]
    fn probation_goes_first_only_while_above_its_allowance() {
        let candidate = |last_used_ms: u64| Candidate {
            last_used_ms,
            hash: hash(u8::try_from(last_used_ms).unwrap()),
            bytes: 10,
        };
        let candidates = || Candidates {
            probation: vec![candidate(5), candidate(2), candidate(8)],
            main: vec![candidate(4), candidate(1)],
        };
        let times = |allowance| -> Vec<u64> {
            let order = candidates().into_order(allowance);
            order.iter().map(|c| c.last_used_ms).collect()
        };
        // 30 bytes on probation, 15 allowed: two go first.
        assert_eq!(times(15), vec![2, 5, 1, 4, 8]);
        assert_eq!(times(30), vec![1, 4, 2, 5, 8]);
    }

    #[test]
    fn the_evicted_ring_forgets_the_oldest() {
        let mut evicted = EvictedRing::default();
        let first = Hash::new(b"first");
        evicted.push(first);
        for index in 0..EVICTED_RING_LEN {
            evicted.push(Hash::new(index.to_le_bytes()));
        }
        assert!(!evicted.take(&first));
        assert!(evicted.take(&Hash::new(0usize.to_le_bytes())));
        assert_eq!(evicted.last_seqs.len(), EVICTED_RING_LEN - 1);
    }

    #[test]
    fn an_eviction_again_is_counted_again() {
        let mut evicted = EvictedRing::default();
        let again = Hash::new(b"again");
        evicted.push(again);
        assert!(evicted.take(&again));
        evicted.push(again);
        // The first push leaves the ring, and must not remove the second.
        for index in 0..EVICTED_RING_LEN - 1 {
            evicted.push(Hash::new(index.to_le_bytes()));
        }
        assert!(evicted.take(&again));
    }

    #[test]
    fn a_blob_in_two_groups_counts_in_each_with_its_own_last_use() {
        let mut state = State::default();
        state.touch(hash(1), Some("a"));
        state.touch(hash(2), Some("a"));
        state.touch(hash(3), Some("b"));
        state.touch(hash(2), Some("b"));
        for (seed, bytes) in [(1, 10), (2, 20), (3, 5)] {
            state.entries.get_mut(&hash(seed)).unwrap().bytes = bytes;
        }
        let usages = state.group_usages();
        let summary: Vec<_> = usages
            .iter()
            .map(|u| (u.name.as_str(), u.entries, u.bytes))
            .collect();
        assert_eq!(summary, vec![("b", 2, 25), ("a", 2, 30)]);
        assert_eq!(state.group_usage("a").as_ref(), usages.get(1));
        assert_eq!(state.group_usage("c"), None);
        let entry = state.entries.get_mut(&hash(2)).unwrap();
        let last = entry.membership(Some("a")).unwrap().last_used_ms;
        assert_eq!(
            usages[1].last_used,
            UNIX_EPOCH + Duration::from_millis(last)
        );
    }

    #[test]
    fn group_names_are_escaped_in_tags() {
        let prefix = Prefix::default();
        let content = HashAndFormat::raw(hash(1));
        for group in ["a/b", "100%", "%2F", "", "/"] {
            let tag = prefix.tag_name(Some(group), content.hash);
            let expected = Ok(Some(group.to_owned()));
            assert_eq!(prefix.group_of(&tag, content), expected, "{tag:?}");
            assert!(tag.0.starts_with(&prefix.group_prefix(group)));
        }
        let ungrouped = prefix.tag_name(None, content.hash);
        assert_eq!(prefix.group_of(&ungrouped, content), Ok(None));
    }

    #[test]
    fn a_tag_the_cache_would_not_set_is_foreign() {
        let prefix = Prefix::default();
        let content = HashAndFormat::raw(hash(1));
        for name in [
            "offline/x".to_owned(),
            "cache/foo".to_owned(),
            "cache/100%/x".to_owned(),
            format!("cache/a/b/{}", hash(1)),
            format!("cache/a/{}", hash(2)),
        ] {
            let tag = Tag::from(name);
            assert_eq!(prefix.group_of(&tag, content), Err(ForeignTag), "{tag:?}");
        }
        let hash_seq = HashAndFormat::hash_seq(hash(1));
        let tag = prefix.tag_name(None, hash(1));
        assert_eq!(prefix.group_of(&tag, hash_seq), Err(ForeignTag));
    }

    #[test]
    fn a_group_prefix_does_not_match_a_longer_group() {
        let prefix = Prefix::default();
        let a = prefix.group_prefix("a");
        assert!(!prefix.tag_name(Some("ab"), hash(1)).0.starts_with(&a));
        assert!(!prefix.tag_name(None, hash(1)).0.starts_with(&a));
    }

    #[test]
    fn a_prefix_is_one_segment_and_a_slash() {
        for valid in ["cache/", "c/", "media-cache/"] {
            let prefix = Prefix::new(valid).unwrap();
            let end = prefix.end();
            assert!(valid < end.as_str() && !end.starts_with(valid), "{end}");
        }
        for invalid in [
            "", "/", "cache", "a/cache/", "cache//", "/cache/", "a b/", "c:/",
        ] {
            assert_eq!(Prefix::new(invalid), None, "{invalid:?}");
        }
    }

    #[test]
    fn the_tags_of_another_cache_are_foreign() {
        let other = Prefix::new("cache2/").unwrap().tag_name(Some("a"), hash(1));
        let content = HashAndFormat::raw(hash(1));
        assert_eq!(Prefix::default().group_of(&other, content), Err(ForeignTag));
    }
}
