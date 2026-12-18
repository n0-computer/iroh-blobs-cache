//! The error of a cache operation.

use n0_error::{AnyError, e, stack_error};

#[cfg(doc)]
use crate::BlobCache;

/// Failure of a [`BlobCache`] operation.
#[stack_error(derive, add_meta)]
#[non_exhaustive]
pub enum CacheError {
    /// The configuration cannot work.
    #[error("invalid cache configuration: {reason}")]
    Config {
        /// The requirement the configuration breaks.
        reason: &'static str,
    },
    /// The store did not carry out a request.
    #[error("blob store failed")]
    Store {
        /// The store's error.
        source: AnyError,
    },
    /// The cache's state file could not be saved.
    #[error("cache state failed")]
    State {
        /// The file system's error.
        source: AnyError,
    },
}

impl CacheError {
    /// Returns a [`CacheError::Store`] for an error of the store.
    #[track_caller]
    pub(crate) fn store(source: impl std::error::Error + Send + Sync + 'static) -> Self {
        e!(Self::Store, AnyError::from_std(source))
    }

    /// Returns a [`CacheError::State`] for an error of the state file.
    #[track_caller]
    pub(crate) fn state(source: impl std::error::Error + Send + Sync + 'static) -> Self {
        e!(Self::State, AnyError::from_std(source))
    }
}
