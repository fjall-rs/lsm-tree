//! Random operations on a tree that persists its version edits through an
//! [`IoSuperVersionSetProvider`].

use crate::{
    manifest::{is_injected_error, replay, ManifestWriter},
    r#gen::{
        random_ingest_items, random_key, random_key_range, random_value, IngestItem, TreeConfig,
        SEPARATION_THRESHOLD,
    },
};
use lsm_tree::{
    AbstractTree, AnyTree, Config, IoSuperVersionSetProvider, KvSeparationOptions, SeqNo,
    SequenceNumberCounter, VersionEdit,
};
use rand::{rngs::StdRng, RngExt};
use std::{ops::Bound, path::Path, sync::Arc};

/// Tiny tables, so compactions create multiple tables and levels
const TABLE_TARGET_SIZE: u64 = 1_024;

/// A tree, its provider and its manifest
///
/// There are no background workers: flushes and compactions are driven by ops (for determinism).
pub struct Db {
    pub tree: AnyTree,
    pub provider: Arc<IoSuperVersionSetProvider>,
    pub manifest: ManifestWriter,
    pub config: TreeConfig,
    pub id_counters: IdCounters,
}

/// The table and blob file ID counters
///
/// The tree only raises them above its live files, so its owner has to keep them above
/// every ID ever handed out (see `Config::with_table_id_counter`): files that are not
/// part of the version may still exist (e.g. of a flush whose edit could not be persisted).
#[derive(Clone, Default)]
pub struct IdCounters {
    pub tables: SequenceNumberCounter,
    pub blob_files: SequenceNumberCounter,
}

fn open_tree(
    folder: &Path,
    config: &TreeConfig,
    id_counters: &IdCounters,
) -> lsm_tree::Result<(AnyTree, Arc<IoSuperVersionSetProvider>)> {
    let provider = Arc::new(IoSuperVersionSetProvider::new());

    let tree = Config::new(folder, provider.clone())
        .with_kv_separation(
            config
                .kv_separation
                .then(|| KvSeparationOptions::default().separation_threshold(SEPARATION_THRESHOLD)),
        )
        .with_table_id_counter(id_counters.tables.clone())
        .with_blob_file_id_counter(id_counters.blob_files.clone())
        .open()?;

    Ok((tree, provider))
}

/// Opens a tree by replaying the manifest in its folder (if there is one).
///
/// NOTE: Memtables are not recovered, lsm-tree has no write-ahead log.
pub fn recover_tree(
    folder: &Path,
    config: &TreeConfig,
    id_counters: &IdCounters,
) -> lsm_tree::Result<(AnyTree, Arc<IoSuperVersionSetProvider>)> {
    let raw = replay(folder)?;

    let (tree, provider) = open_tree(folder, config, id_counters)?;
    provider.hydrate(&tree, &raw)?;

    Ok((tree, provider))
}

impl Db {
    /// Creates a new tree in an empty folder.
    pub fn create(folder: &Path, config: TreeConfig) -> lsm_tree::Result<Self> {
        let manifest = ManifestWriter::open(folder)?;
        let id_counters = IdCounters::default();
        let (tree, provider) = open_tree(folder, &config, &id_counters)?;

        Ok(Self {
            tree,
            provider,
            manifest,
            config,
            id_counters,
        })
    }

    /// Returns `true` if all data is in tables (so a recovered tree has all of it).
    pub fn is_flushed(&self) -> bool {
        self.tree.active_memtable().is_empty() && self.tree.sealed_memtable_count() == 0
    }

    fn flush(
        &mut self,
        rotate: bool,
        seqno: &SequenceNumberCounter,
        gc: bool,
    ) -> lsm_tree::Result<()> {
        flush(
            &self.tree,
            &self.provider,
            &mut self.manifest,
            rotate,
            seqno,
            gc,
        )
    }
}

/// With `gc`, everything below the current seqno can be garbage collected
/// (the harnesses hold no snapshots).
fn gc_watermark(seqno: &SequenceNumberCounter, gc: bool) -> SeqNo {
    if gc {
        seqno.get()
    } else {
        0
    }
}

fn flush(
    tree: &AnyTree,
    provider: &IoSuperVersionSetProvider,
    manifest: &mut ManifestWriter,
    rotate: bool,
    seqno: &SequenceNumberCounter,
    gc: bool,
) -> lsm_tree::Result<()> {
    if rotate {
        provider.rotate_active_memtable(tree);
    }

    let _flush_lock = tree.get_flush_lock();

    if let Some(result) = tree.flush(gc_watermark(seqno, gc))? {
        provider.register_flush(manifest, result, seqno.next())?;
    }

    Ok(())
}

#[derive(Clone)]
pub enum Op {
    Insert {
        key: Vec<u8>,
        value: Vec<u8>,
    },

    Remove {
        key: Vec<u8>,
    },

    RemoveWeak {
        key: Vec<u8>,
    },

    /// Seals the active memtable, without flushing it
    Rotate,

    /// Flushes the sealed memtables (after sealing the active memtable, if `rotate`)
    Flush {
        rotate: bool,
        gc: bool,
    },

    /// Leveled compaction
    Compact {
        gc: bool,
    },

    MajorCompact {
        gc: bool,
    },

    /// `None` = unbounded
    DropRange {
        start: Option<Vec<u8>>,
        end: Option<Vec<u8>>,
    },

    Clear,

    /// Sorted by key, without duplicates
    Ingest {
        items: Vec<IngestItem>,
    },

    /// Replaces the manifest with a snapshot of the current version
    RotateManifest,

    /// Flushes everything, then replaces the tree by one recovered from the manifest
    Reopen,

    /// Runs a compaction, but another op runs before its result is registered
    /// (like a flush that finishes while a compaction is running)
    CompactAround {
        major: bool,
        gc: bool,
        inner: Box<Op>,
    },

    /// The next op that persists a version edit fails to do so
    ///
    /// It must then leave the tree as it was.
    FailNextPersist,
}

fn fmt_key(key: &[u8]) -> std::borrow::Cow<'_, str> {
    String::from_utf8_lossy(key)
}

/// NOTE: Keys are printed as strings, values only by their size, so the op log stays readable
impl std::fmt::Debug for Op {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Insert { key, value } => {
                write!(
                    f,
                    "Insert {{ key: {}, value: {} bytes }}",
                    fmt_key(key),
                    value.len()
                )
            }
            Self::Remove { key } => write!(f, "Remove {{ key: {} }}", fmt_key(key)),
            Self::RemoveWeak { key } => write!(f, "RemoveWeak {{ key: {} }}", fmt_key(key)),
            Self::Rotate => write!(f, "Rotate"),
            Self::Flush { rotate, gc } => write!(f, "Flush {{ rotate: {rotate}, gc: {gc} }}"),
            Self::Compact { gc } => write!(f, "Compact {{ gc: {gc} }}"),
            Self::MajorCompact { gc } => write!(f, "MajorCompact {{ gc: {gc} }}"),
            Self::DropRange { start, end } => write!(
                f,
                "DropRange {{ {}..{} }}",
                start.as_deref().map(fmt_key).unwrap_or_default(),
                end.as_deref().map(fmt_key).unwrap_or_default(),
            ),
            Self::Clear => write!(f, "Clear"),
            Self::Ingest { items } => {
                write!(f, "Ingest {{ ")?;

                for (key, value) in items {
                    match value {
                        Some(value) => write!(f, "{}={}b ", fmt_key(key), value.len())?,
                        None => write!(f, "{}=tombstone ", fmt_key(key))?,
                    }
                }

                write!(f, "}}")
            }
            Self::RotateManifest => write!(f, "RotateManifest"),
            Self::Reopen => write!(f, "Reopen"),
            Self::CompactAround { major, gc, inner } => write!(
                f,
                "CompactAround {{ major: {major}, gc: {gc}, inner: {inner:?} }}",
            ),
            Self::FailNextPersist => write!(f, "FailNextPersist"),
        }
    }
}

pub fn random_op(rng: &mut StdRng) -> Op {
    match rng.random_range(0..100) {
        0..=49 => Op::Insert {
            key: random_key(rng),
            value: random_value(rng),
        },
        50..=57 => Op::Remove {
            key: random_key(rng),
        },
        58..=61 => Op::RemoveWeak {
            key: random_key(rng),
        },
        62..=64 => Op::Rotate,
        65..=77 => Op::Flush {
            rotate: rng.random_range(0..4) > 0,
            gc: rng.random(),
        },
        78..=86 => Op::Compact { gc: rng.random() },
        87..=89 => Op::MajorCompact { gc: rng.random() },
        90..=91 => {
            let (start, end) = random_key_range(rng);
            Op::DropRange { start, end }
        }
        92 => Op::Clear,
        93 => Op::Ingest {
            items: random_ingest_items(rng),
        },
        94..=95 => Op::RotateManifest,
        96 => Op::Reopen,
        97 => Op::FailNextPersist,
        _ => Op::CompactAround {
            major: rng.random(),
            gc: rng.random(),
            inner: Box::new(random_interleaved_op(rng)),
        },
    }
}

/// An op that may finish while a compaction is running
fn random_interleaved_op(rng: &mut StdRng) -> Op {
    match rng.random_range(0..10) {
        0..=4 => Op::Flush {
            rotate: true,
            gc: rng.random(),
        },
        5..=6 => {
            let (start, end) = random_key_range(rng);
            Op::DropRange { start, end }
        }
        7 => Op::Clear,
        8 => Op::Ingest {
            items: random_ingest_items(rng),
        },
        _ => Op::Compact { gc: rng.random() },
    }
}

/// Applies an op.
///
/// An injected persist failure (see [`Op::FailNextPersist`]) is not an error: the op
/// is aborted, and must have left the tree as it was.
pub fn apply(
    folder: &Path,
    db: &mut Db,
    seqno: &SequenceNumberCounter,
    op: Op,
) -> lsm_tree::Result<()> {
    match apply_inner(folder, db, seqno, op) {
        Err(e) if is_injected_error(&e) => {
            log::debug!("op was aborted by an injected persist failure");
            Ok(())
        }
        result => result,
    }
}

fn apply_inner(
    folder: &Path,
    db: &mut Db,
    seqno: &SequenceNumberCounter,
    op: Op,
) -> lsm_tree::Result<()> {
    match op {
        Op::Insert { key, value } => {
            db.tree.insert(key, value, seqno.next());
        }
        Op::Remove { key } => {
            db.tree.remove(key, seqno.next());
        }
        Op::RemoveWeak { key } => {
            db.tree.remove_weak(key, seqno.next());
        }
        Op::Rotate => {
            db.provider.rotate_active_memtable(&db.tree);
        }
        Op::Flush { rotate, gc } => {
            db.flush(rotate, seqno, gc)?;
        }
        Op::Compact { gc } => {
            let strategy = lsm_tree::compaction::Leveled::default()
                .with_l0_threshold(db.config.l0_threshold)
                .with_table_target_size(TABLE_TARGET_SIZE);

            db.provider.compact(
                &mut db.manifest,
                &db.tree,
                Arc::new(strategy),
                seqno.next(),
                gc_watermark(seqno, gc),
            )?;
        }
        Op::MajorCompact { gc } => {
            let strategy = lsm_tree::compaction::Major::new(TABLE_TARGET_SIZE);

            db.provider.compact(
                &mut db.manifest,
                &db.tree,
                Arc::new(strategy),
                seqno.next(),
                gc_watermark(seqno, gc),
            )?;
        }
        Op::DropRange { start, end } => {
            let range: (Bound<Vec<u8>>, Bound<Vec<u8>>) = (
                start.map_or(Bound::Unbounded, Bound::Included),
                end.map_or(Bound::Unbounded, Bound::Excluded),
            );

            db.provider
                .drop_range(&mut db.manifest, &db.tree, range, seqno.next(), 0)?;
        }
        Op::Clear => {
            db.provider
                .clear(&mut db.manifest, &db.tree, seqno.next())?;
        }
        Op::Ingest { items } => {
            let mut ingestion = db.tree.ingestion()?;

            for (key, value) in items {
                match value {
                    Some(value) => ingestion.write(key, value)?,
                    None => ingestion.write_tombstone(key)?,
                }
            }

            let tree = &db.tree;
            let provider = &db.provider;
            let manifest = &mut db.manifest;

            let result = ingestion.finish(
                || {
                    // NOTE: `finish` holds the flush lock
                    provider.rotate_active_memtable(tree);

                    if let Some(result) = tree.flush(0)? {
                        provider.register_flush(manifest, result, seqno.next())?;
                    }

                    Ok(())
                },
                || seqno.next(),
            )?;

            if let Some((result, ingestion_seqno)) = result {
                db.provider
                    .register_flush(&mut db.manifest, result, ingestion_seqno)?;
            }
        }
        Op::RotateManifest => {
            db.manifest
                .rewrite(&VersionEdit::new(db.provider.get_edit_records()))?;
        }
        Op::Reopen => {
            // NOTE: Memtables are not recovered, so flush them first
            db.flush(true, seqno, false)?;

            let (tree, provider) = recover_tree(folder, &db.config, &db.id_counters)?;

            // NOTE: Assigning drops the old tree and provider (including its old versions)
            db.tree = tree;
            db.provider = provider;
        }
        Op::CompactAround { major, gc, inner } => {
            let strategy: Arc<dyn lsm_tree::compaction::CompactionStrategy> = if major {
                Arc::new(lsm_tree::compaction::Major::new(TABLE_TARGET_SIZE))
            } else {
                Arc::new(
                    lsm_tree::compaction::Leveled::default()
                        .with_l0_threshold(db.config.l0_threshold)
                        .with_table_target_size(TABLE_TARGET_SIZE),
                )
            };

            let result = db.tree.run_compaction(strategy, gc_watermark(seqno, gc))?;

            // NOTE: If the inner op is aborted, the compaction result is dropped
            apply_inner(folder, db, seqno, *inner)?;

            db.provider
                .register_compaction(&mut db.manifest, result, seqno.next())?;
        }
        Op::FailNextPersist => {
            db.manifest.fail_next = true;
        }
    }

    Ok(())
}
