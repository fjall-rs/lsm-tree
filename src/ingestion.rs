// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use crate::{
    abstract_tree::FlushToTablesResult, blob_tree::ingest::BlobIngestion, tree::ingest::Ingestion,
    AnyTree, SeqNo, UserKey, UserValue,
};

/// Unified ingestion builder over `AnyTree`
// Keep zero allocations and direct dispatch; boxing introduces heap indirection and `dyn` adds virtual dispatch.
// Ingestion calls use `&mut self` in tight loops; the active variant is stable and branch prediction makes the match cheap.
// Allowing this lint preserves hot-path performance at the cost of a larger enum size.
#[expect(clippy::large_enum_variant)]
pub enum AnyIngestion<'a> {
    /// Ingestion for a standard LSM-tree
    Standard(Ingestion<'a>),

    /// Ingestion for a [`BlobTree`] with KV separation
    Blob(BlobIngestion<'a>),
}

/// Calls the same method on whichever ingestion type is inside
macro_rules! dispatch {
    ($self:expr, $ingestion:ident => $call:expr) => {
        match $self {
            AnyIngestion::Standard($ingestion) => $call,
            AnyIngestion::Blob($ingestion) => $call,
        }
    };
}

impl AnyIngestion<'_> {
    /// Sets the target size of the written tables.
    ///
    /// Default = 64 MiB
    #[must_use]
    pub fn with_table_target_size(self, bytes: u64) -> Self {
        match self {
            Self::Standard(i) => Self::Standard(i.with_table_target_size(bytes)),
            Self::Blob(b) => Self::Blob(b.with_table_target_size(bytes)),
        }
    }

    /// Sets the target size of the written blob files.
    ///
    /// Defaults to the blob file target size of the tree's key-value separation options.
    ///
    /// Does nothing if the tree does not use key-value separation.
    #[must_use]
    pub fn with_blob_file_target_size(self, bytes: u64) -> Self {
        match self {
            Self::Standard(i) => Self::Standard(i),
            Self::Blob(b) => Self::Blob(b.with_blob_file_target_size(bytes)),
        }
    }

    /// Writes a key-value pair.
    ///
    /// # Errors
    ///
    /// Will return `Err` if an IO error occurs.
    pub fn write<K: Into<UserKey>, V: Into<UserValue>>(
        &mut self,
        key: K,
        value: V,
    ) -> crate::Result<()> {
        dispatch!(self, i => i.write(key.into(), value.into()))
    }

    /// Writes a tombstone for a key.
    ///
    /// # Errors
    ///
    /// Will return `Err` if an IO error occurs.
    pub fn write_tombstone<K: Into<UserKey>>(&mut self, key: K) -> crate::Result<()> {
        dispatch!(self, i => i.write_tombstone(key.into()))
    }

    /// Writes a weak tombstone for a key.
    ///
    /// # Examples
    ///
    /// ```
    /// # use lsm_tree::{Config, MemorySuperVersionSetProvider, SequenceNumberCounter};
    /// # use std::sync::Arc;
    /// # let folder = tempfile::tempdir()?;
    /// # let seqno = SequenceNumberCounter::default();
    /// # let version_set_provider = Arc::new(MemorySuperVersionSetProvider::default());
    /// # let tree = Config::new(folder, version_set_provider.clone()).open()?;
    /// #
    /// let mut ingestion = tree.ingestion()?;
    /// ingestion.write("a", "abc")?;
    /// ingestion.write_weak_tombstone("b")?;
    ///
    /// if let Some((result, ingestion_seqno)) = ingestion.finish(
    ///     || {
    ///         version_set_provider
    ///             .flush_active_memtable(&tree, seqno.next(), 0)
    ///             .map(|_| ())
    ///     },
    ///     || seqno.next(),
    /// )? {
    ///     version_set_provider.register_flush(result, ingestion_seqno);
    /// }
    /// #
    /// # Ok::<(), lsm_tree::Error>(())
    /// ```
    ///
    /// # Errors
    ///
    /// Will return `Err` if an IO error occurs.
    pub fn write_weak_tombstone<K: Into<UserKey>>(&mut self, key: K) -> crate::Result<()> {
        dispatch!(self, i => i.write_weak_tombstone(key.into()))
    }

    /// Finalizes ingestion and registers created tables (and blob files if present).
    ///
    /// # Errors
    ///
    /// Will return `Err` if an IO error occurs.
    pub fn finish(
        self,
        maybe_rotate_and_flush: impl FnOnce() -> crate::Result<()>,
        get_seqno: impl FnOnce() -> SeqNo,
    ) -> crate::Result<Option<(FlushToTablesResult, SeqNo)>> {
        dispatch!(self, i => i.finish(maybe_rotate_and_flush, get_seqno))
    }
}

impl AnyTree {
    /// Starts an ingestion for any tree type (standard or blob).
    ///
    /// # Errors
    ///
    /// Will return `Err` if an IO error occurs.
    pub fn ingestion(&self) -> crate::Result<AnyIngestion<'_>> {
        match self {
            Self::Standard(t) => Ok(AnyIngestion::Standard(Ingestion::new(t)?)),
            Self::Blob(b) => Ok(AnyIngestion::Blob(BlobIngestion::new(b)?)),
        }
    }
}
