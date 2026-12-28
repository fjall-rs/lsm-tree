//! A minimal manifest: a file of length-prefixed, encoded version edits.
//!
//! lsm-tree leaves persisting version edits to the caller (see [`VersionEditPersister`]),
//! this is the simplest thing that can be replayed.

use lsm_tree::{
    coding::{Decode, Encode},
    RawVersionData, VersionEdit, VersionEditPersister,
};
use std::{
    fs::{File, OpenOptions},
    io::{Read, Write},
    path::{Path, PathBuf},
};

pub const MANIFEST_FILE: &str = "harness-manifest";

pub fn manifest_path(folder: &Path) -> PathBuf {
    folder.join(MANIFEST_FILE)
}

/// Appends every version edit to the manifest file.
///
/// NOTE: Edits are not synced (for performance), the harnesses do not kill the process
pub struct ManifestWriter {
    path: PathBuf,
    file: File,

    /// Number of edits written (since the last rewrite)
    pub edit_count: usize,

    /// If set, the next edit is not written, and fails with [`injected_error`] instead
    pub fail_next: bool,
}

/// The error of an injected persist failure
pub fn injected_error() -> lsm_tree::Error {
    lsm_tree::Error::Io(std::io::Error::other(INJECTED_ERROR))
}

const INJECTED_ERROR: &str = "injected persist failure";

/// Returns `true` if the error is an injected persist failure.
pub fn is_injected_error(e: &lsm_tree::Error) -> bool {
    matches!(e, lsm_tree::Error::Io(e) if e.to_string() == INJECTED_ERROR)
}

impl ManifestWriter {
    /// Opens (or creates) the manifest of a tree folder, appending to existing edits.
    pub fn open(folder: &Path) -> std::io::Result<Self> {
        let path = manifest_path(folder);
        let file = OpenOptions::new().create(true).append(true).open(&path)?;

        Ok(Self {
            path,
            file,
            edit_count: 0,
            fail_next: false,
        })
    }

    /// Replaces the whole manifest with a single edit (e.g. a snapshot of the current version).
    pub fn rewrite(&mut self, edit: &VersionEdit) -> lsm_tree::Result<()> {
        let tmp_path = self.path.with_extension("tmp");

        {
            let mut file = File::create(&tmp_path)?;
            write_edit(&mut file, edit)?;
        }

        std::fs::rename(&tmp_path, &self.path)?;

        self.file = OpenOptions::new().append(true).open(&self.path)?;
        self.edit_count = 1;

        Ok(())
    }
}

fn write_edit(file: &mut File, edit: &VersionEdit) -> lsm_tree::Result<()> {
    let bytes = edit.encode_into_vec();

    let len = u32::try_from(bytes.len()).expect("edit should fit into u32");
    file.write_all(&len.to_le_bytes())?;
    file.write_all(&bytes)?;
    file.flush()?;

    Ok(())
}

impl VersionEditPersister for ManifestWriter {
    type Error = lsm_tree::Error;

    fn persist(&mut self, edit: &VersionEdit) -> lsm_tree::Result<()> {
        if std::mem::take(&mut self.fail_next) {
            return Err(injected_error());
        }

        write_edit(&mut self.file, edit)?;
        self.edit_count += 1;
        Ok(())
    }
}

/// Reads all version edits of a tree folder's manifest.
pub fn read_edits(folder: &Path) -> lsm_tree::Result<Vec<VersionEdit>> {
    let mut bytes = Vec::new();
    File::open(manifest_path(folder))?.read_to_end(&mut bytes)?;

    let mut reader = &bytes[..];
    let mut edits = Vec::new();

    while !reader.is_empty() {
        let mut len = [0; 4];
        reader.read_exact(&mut len)?;

        let (mut edit_bytes, rest) = reader.split_at(u32::from_le_bytes(len) as usize);
        edits.push(VersionEdit::decode_from(&mut edit_bytes)?);

        assert!(edit_bytes.is_empty(), "edit was not decoded completely");
        reader = rest;
    }

    Ok(edits)
}

/// Replays the manifest of a tree folder into a raw version.
pub fn replay(folder: &Path) -> lsm_tree::Result<RawVersionData> {
    let mut raw = RawVersionData::new();

    for edit in read_edits(folder)? {
        raw.apply(&edit);
    }

    Ok(raw)
}
