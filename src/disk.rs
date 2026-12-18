//! Files on disk: the sizes of the store's files, and the saved order of use.

#[cfg(unix)]
use std::os::unix::fs::MetadataExt;
use std::{
    collections::HashMap,
    fs::Metadata,
    io::{self, Write},
    path::{Path, PathBuf},
    sync::Mutex,
    time::SystemTime,
};

use iroh_blobs::Hash;
use tracing::{debug, warn};

use crate::state::{Prefix, State};

/// The store's database in a file store's directory.
const STORE_DB_FILE: &str = "blobs.db";
/// Size of a chunk group, the unit of the outboard.
const BLOCK_BYTES: u64 = 16 * 1024;
/// Size of a single outboard entry: two hashes.
const OUTBOARD_ENTRY_BYTES: u64 = 64;
const MAGIC: &[u8; 4] = b"IBCS";
const VERSION: u8 = 1;

/// The last use of each blob, in milliseconds since the Unix epoch, and its use count.
pub(crate) type Uses = HashMap<Hash, (u64, u8)>;

/// The files around the blobs, as a single measure found them.
#[derive(Debug)]
pub(crate) struct Disk {
    /// Disk space of the store's database and the cache's state file.
    pub(crate) overhead: u64,
    /// Free space on the store's disk, or `None` without a store directory.
    pub(crate) free: Option<io::Result<u64>>,
}

impl Disk {
    /// Measures the store's database and `state_file` on a blocking thread.
    ///
    /// An unreadable file counts as empty.
    pub(crate) async fn measure(store_dir: Option<PathBuf>, state_file: Option<PathBuf>) -> Self {
        let has_store_dir = store_dir.is_some();
        tokio::task::spawn_blocking(move || {
            let mut overhead = 0;
            let store_db = store_dir.iter().map(|dir| dir.join(STORE_DB_FILE));
            for file in store_db.chain(state_file) {
                match std::fs::metadata(&file) {
                    Ok(metadata) => overhead += allocated_size(&metadata),
                    Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                    Err(error) => debug!(%error, file = %file.display(), "cannot measure a file"),
                }
            }
            let free = store_dir.map(fs4::available_space);
            Self { overhead, free }
        })
        .await
        .unwrap_or_else(|error| Self {
            overhead: 0,
            free: has_store_dir.then(|| Err(io::Error::other(error))),
        })
    }
}

/// Returns the bytes a blob of `size` takes with `present` bytes of data, and its outboard.
pub(crate) fn blob_bytes(present: u64, size: u64) -> u64 {
    // The outboard holds an entry for each pair of chunk groups below the root.
    present + (size.div_ceil(BLOCK_BYTES).max(1) - 1) * OUTBOARD_ENTRY_BYTES
}

/// Returns the disk space a file occupies, less than its length for a sparse file.
#[cfg(unix)]
fn allocated_size(metadata: &Metadata) -> u64 {
    metadata.blocks() * 512
}

#[cfg(not(unix))]
fn allocated_size(metadata: &Metadata) -> u64 {
    metadata.len()
}

/// The saved order of use of a single cache, in the file `<name>-state`.
#[derive(Debug)]
pub(crate) struct Snapshot {
    dir: PathBuf,
    /// The name of the file, after the cache's tag prefix.
    file: String,
    /// Lets one save run at a time, so that an older one never wins.
    saves: Mutex<()>,
}

impl Snapshot {
    pub(crate) fn new(dir: PathBuf, prefix: &Prefix) -> Self {
        let file = format!("{}-state", prefix.name());
        let saves = Mutex::new(());
        Self { dir, file, saves }
    }

    pub(crate) fn path(&self) -> PathBuf {
        self.dir.join(&self.file)
    }

    /// Reads the saved uses, or none if the file is missing or unreadable. This blocks.
    ///
    /// Also returns the time of the save, if the file is there.
    pub(crate) fn load(&self) -> (Uses, Option<SystemTime>) {
        let path = self.path();
        let saved_at = std::fs::metadata(&path).and_then(|m| m.modified()).ok();
        let uses = match std::fs::read(&path) {
            // The tags still list the cached blobs, so a lost file only costs
            // the order of use.
            Ok(bytes) => decode(&bytes).unwrap_or_else(|| {
                warn!(path = %path.display(), "ignoring an unreadable cache state");
                Uses::new()
            }),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Uses::new(),
            Err(error) => {
                warn!(%error, path = %path.display(), "cannot read the cache state");
                Uses::new()
            }
        };
        (uses, saved_at)
    }

    /// Writes the uses in `state` to a new file, syncs it, and renames it over the old one.
    ///
    /// A crash thus leaves one or the other. This blocks.
    pub(crate) fn save(&self, state: &Mutex<State>) -> io::Result<()> {
        let _save = self.saves.lock().expect("poisoned");
        // The uses are read under the save lock, so that saves happen in order.
        let uses = state.lock().expect("poisoned").uses();
        let bytes = encode(uses).map_err(io::Error::other)?;
        std::fs::create_dir_all(&self.dir)?;
        let temp_path = self.dir.join(format!("{}.tmp", self.file));
        let mut file = std::fs::File::create(&temp_path)?;
        file.write_all(&bytes)?;
        file.sync_all()?;
        drop(file);
        std::fs::rename(&temp_path, self.path())?;
        sync_dir(&self.dir);
        Ok(())
    }
}

/// Returns a state file with `uses`: the magic, the version, and the uses in postcard.
fn encode(uses: impl IntoIterator<Item = (Hash, u64, u8)>) -> postcard::Result<Vec<u8>> {
    let entries: Vec<([u8; 32], u64, u8)> = uses
        .into_iter()
        .map(|(hash, used, count)| (*hash.as_bytes(), used, count))
        .collect();
    let mut bytes = Vec::with_capacity(5 + entries.len() * 42);
    bytes.extend_from_slice(MAGIC);
    bytes.push(VERSION);
    postcard::to_extend(&entries, bytes)
}

/// Returns the uses in a state file, or `None` if it is not one.
fn decode(bytes: &[u8]) -> Option<Uses> {
    let rest = bytes.strip_prefix(MAGIC)?.strip_prefix(&[VERSION])?;
    let entries: Vec<([u8; 32], u64, u8)> = postcard::from_bytes(rest).ok()?;
    let uses = entries
        .into_iter()
        .map(|(hash, used, count)| (Hash::from_bytes(hash), (used, count)))
        .collect();
    Some(uses)
}

/// Makes a rename in `dir` durable, where the system needs that.
fn sync_dir(dir: &Path) {
    #[cfg(unix)]
    if let Err(error) = std::fs::File::open(dir).and_then(|dir| dir.sync_all()) {
        warn!(%error, "cannot sync the cache state directory");
    }
    #[cfg(not(unix))]
    let _ = dir;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn blob_bytes_add_the_outboard() {
        assert_eq!(blob_bytes(0, 0), 0);
        assert_eq!(blob_bytes(BLOCK_BYTES, BLOCK_BYTES), BLOCK_BYTES);
        let above = BLOCK_BYTES + 1;
        assert_eq!(blob_bytes(above, above), BLOCK_BYTES + 65);
        assert_eq!(blob_bytes(1024 * 1024, 1024 * 1024), 1024 * 1024 + 63 * 64);
    }

    #[test]
    fn a_partial_blob_has_the_outboard_of_its_whole_size() {
        assert_eq!(blob_bytes(0, 1024 * 1024), 63 * 64);
    }
}
