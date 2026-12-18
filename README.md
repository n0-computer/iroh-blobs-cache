# iroh-blobs-cache

[![Documentation](https://img.shields.io/badge/docs-latest-blue.svg?style=flat-square)](https://docs.rs/iroh-blobs-cache/)
[![Crates.io](https://img.shields.io/crates/v/iroh-blobs-cache.svg?style=flat-square)](https://crates.io/crates/iroh-blobs-cache)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg?style=flat-square)](LICENSE-MIT)
[![License: Apache 2.0](https://img.shields.io/badge/License-Apache%202.0-blue.svg?style=flat-square)](LICENSE-APACHE)


**🚨 Work in progress 🚨**

A size-bounded cache over an [iroh-blobs] store. It keeps the blobs you use
up to a byte limit and evicts the least recently used. The store's garbage
collection then deletes what the cache evicted.

## Example

The example opens a store with a cache, reads blobs of a site through the
cache, keeps another site for good, shows what the cache holds, and shuts
down.

```rust
use std::{path::Path, time::Duration};

use bytes::Bytes;
use iroh::endpoint::Connection;
use iroh_blobs::{
    Hash, HashAndFormat,
    store::{
        GcConfig,
        fs::{FsStore, options::Options},
    },
};
use iroh_blobs_cache::{BlobCache, CacheConfig};
use n0_error::Result;

/// Opens the blob store in `dir`, with a cache of at most 512 MiB over it.
async fn open(dir: &Path) -> Result<(FsStore, BlobCache)> {
    // The cache never deletes data itself. To evict a blob, it deletes the
    // blob's tag, and the store's garbage collection then deletes the blob.
    // Without garbage collection, evicted blobs stay on disk.
    let mut options = Options::new(dir);
    options.gc = Some(GcConfig {
        interval: Duration::from_secs(30),
        add_protected: None,
    });
    let store = FsStore::load_with_opts(dir.join("blobs.db"), options).await?;

    let config = CacheConfig::new(512 * 1024 * 1024)
        // Watch the free space on this disk. When less than 1 GiB is left,
        // the cache shrinks below 512 MiB.
        .with_store_dir(dir)
        // Save the order of use here, so that after a restart the cache
        // still knows which blobs were used last.
        .with_state_dir(dir);
    let cache = BlobCache::new(store.clone(), config).await?;
    Ok((store, cache))
}

/// Returns blob `hash` of `site`, and fetches what the store is missing.
async fn read(
    store: &FsStore,
    cache: &BlobCache,
    connection: Connection,
    site: &str,
    hash: Hash,
) -> Result<Bytes> {
    // Take a temp tag first. As long as it lives, garbage collection keeps
    // the blob, even half fetched, and the cache does not evict it.
    let temp_tag = store.tags().temp_tag(HashAndFormat::raw(hash)).await?;

    // Fetches only the missing parts: nothing if the blob is complete.
    store.remote().fetch(connection, hash).complete().await?;
    let data = store.get_bytes(hash).await?;

    // Keep the blob in the cache, unless it is over an eighth of the limit,
    // which would push out too much else, or the disk is almost full. The
    // cache tags the blob as `cache/<site>/<hash>` and marks it as just used.
    if cache.admits(data.len() as u64) {
        cache.touch(hash, Some(site)).await?;
    }

    // From here on, the cache entry keeps the blob, if it has one. Without
    // one, the next garbage collection deletes the blob.
    drop(temp_tag);
    Ok(data)
}

/// Keeps a site for good, outside the cache.
async fn save_offline(store: &FsStore, site: &str, root: Hash) -> Result<()> {
    // A tag of your own keeps blobs without a limit. The cache neither counts
    // nor evicts them, even when it has entries for them too. A hash sequence
    // tag keeps the sequence and every blob it lists.
    let name = format!("offline/{site}");
    store.tags().set(name, HashAndFormat::hash_seq(root)).await?;
    Ok(())
}

/// Lists the sites in the cache, and drops one of them.
async fn tidy(cache: &BlobCache) -> Result<()> {
    // Both show the state after the last eviction pass, which runs every
    // 10 seconds or so.
    let usage = cache.usage();
    println!("{} of {} bytes cached", usage.cached, usage.limit);
    for site in cache.groups() {
        println!("{}: {} bytes, used {:?}", site.name, site.bytes, site.last_used);
    }

    // Deletes the site's cache tags now. Garbage collection deletes the
    // blobs later. Blobs that another site also uses stay.
    let bytes = cache.forget("example.org").await?;
    println!("dropped {bytes} bytes");
    Ok(())
}

/// Stops the cache and the store before the program exits.
async fn close(store: FsStore, cache: BlobCache) -> Result<()> {
    // Saves the order of use to the state directory. The store belongs to
    // you, so shut it down after the cache.
    cache.shutdown().await?;
    store.shutdown().await?;
    Ok(())
}
```

## How it works

- **Entries are tags.** `touch` tags a blob as `cache/<group>/<hash>`, or
  `cache/<hash>` without a group. Evicting deletes the tag.
- **Only what it can free counts.** A blob that another tag also keeps,
  named or temp, is neither counted nor evicted.
- **Readers hold temp tags.** A blob under a temp tag cannot go while you
  fetch and read it.
- **Eviction.** Above 95% of the limit, entries go until 85% is left. Blobs
  used once go first, so one visit to a large site does not push out what
  is used again. Uses less than a minute apart count as one.
- **Admission.** `admits(size)` refuses a blob larger than an eighth of the
  limit, and anything while less than half of `min_free_bytes` is free.
- **Disk space.** With `store_dir`, the cache keeps 1 GiB of the disk free
  (`min_free_bytes`). If other files take the space, it shrinks, down to
  nothing.
- **Small blobs.** Each entry counts at least 4 KiB. Small blobs live in the
  store's database, and that file never shrinks.
- **Groups.** `groups()` lists the groups, such as sites, with their size and
  last use. `forget(group)` drops one.
- **Several caches.** Caches can share a store with different tag prefixes,
  such as `cache/` and `media/`. A cache deletes any tag under its prefix
  that it did not set.
- **Restarts.** With `state_dir`, the order of use is saved every 5 minutes
  and on `shutdown`.
- **Stats.** `stats()` counts evictions, refetches of recently evicted blobs,
  and the hits and misses that readers report.

## Known limitations

- iroh-blobs cannot run garbage collection on demand
  ([#235](https://github.com/n0-computer/iroh-blobs/issues/235)). Evicted
  bytes count as reclaiming until the next collection deletes them. If they
  stay for 10 minutes, the cache warns that garbage collection may be off.
- iroh-blobs garbage collection lists the temp tags before the named tags. A
  temp tag taken in between, for a blob whose cache tag is already gone, does
  not keep it. The fix belongs in iroh-blobs.

## License

This project is licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE) or
  https://www.apache.org/licenses/LICENSE-2.0)
- MIT license ([LICENSE-MIT](LICENSE-MIT) or
  https://opensource.org/licenses/MIT)

at your option.

## Contribution

This project follows the [iroh contributing guidelines](https://github.com/n0-computer/iroh/blob/main/CONTRIBUTING.md). Please read them, along with our [AI Policy](https://github.com/n0-computer/iroh-blobs-cache/blob/main/AI_POLICY.md), before opening an issue or pull request.

Unless you explicitly state otherwise, any contribution intentionally submitted
for inclusion in this project by you, as defined in the Apache-2.0 license, shall
be dual licensed as above, without any additional terms or conditions.

[iroh-blobs]: https://github.com/n0-computer/iroh-blobs
