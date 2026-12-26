// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use crate::blob_tree::handle::BlobIndirection;
use crate::blob_tree::FragmentationMap;
use crate::coding::{Decode, Encode};
use crate::compaction::worker::{NewCompactionResult, Options};
use crate::compaction::Input as CompactionPayload;
use crate::file::TABLES_FOLDER;
use crate::table::multi_writer::MultiWriter;
use crate::version::Version;
use crate::vlog::blob_file::ScanEntry;
use crate::vlog::{BlobFileId, BlobFileScanner, BlobFileWriter};
use crate::{BlobFile, CompressionType, HashMap, HashSet, InternalValue, Table};
use crate::{EditRecord, VersionEdit};
use std::borrow::Cow;
use std::time::Instant;

/// Returns the blob of a blob file the given vptr points to, skipping all blobs before it.
fn find_blob<I: Iterator<Item = crate::Result<ScanEntry>>>(
    scanner: &mut I,
    vptr: &BlobIndirection,
) -> crate::Result<Option<ScanEntry>> {
    for blob in scanner {
        let blob = blob?;

        if blob.offset >= vptr.vhandle.offset {
            return Ok(Some(blob));
        }
    }

    Ok(None)
}

/// Converts the on-disk bytes of a blob from one compression to another, if necessary.
#[cfg_attr(
    not(feature = "lz4_flex_1"),
    expect(clippy::unnecessary_wraps, unused_variables)
)]
fn transcode_blob(
    on_disk_value: &[u8],
    uncompressed_len: u32,
    from: CompressionType,
    to: CompressionType,
) -> crate::Result<Cow<'_, [u8]>> {
    if from == to {
        return Ok(Cow::Borrowed(on_disk_value));
    }

    let value = match from {
        CompressionType::None => Cow::Borrowed(on_disk_value),

        #[cfg(feature = "lz4_flex_1")]
        CompressionType::Lz4 => Cow::Owned(
            lz4_flex::block::decompress(on_disk_value, uncompressed_len as usize)
                .map_err(|_| crate::Error::Decompress(from))?,
        ),
    };

    Ok(match to {
        CompressionType::None => value,

        #[cfg(feature = "lz4_flex_1")]
        CompressionType::Lz4 => Cow::Owned(lz4_flex::block::compress(&value)),
    })
}

pub(super) fn prepare_table_writer(
    version: &Version,
    opts: &Options,
    payload: &CompactionPayload,
) -> crate::Result<MultiWriter> {
    let table_base_folder = opts.config.path.join(TABLES_FOLDER);

    let dst_lvl = payload.canonical_level.into();

    let data_block_size = opts.config.data_block_size_policy.get(dst_lvl);

    let data_block_restart_interval = opts.config.data_block_restart_interval_policy.get(dst_lvl);
    let index_block_restart_interval = opts.config.index_block_restart_interval_policy.get(dst_lvl);

    let data_block_compression = opts.config.data_block_compression_policy.get(dst_lvl);
    let index_block_compression = opts.config.index_block_compression_policy.get(dst_lvl);

    let data_block_hash_ratio = opts.config.data_block_hash_ratio_policy.get(dst_lvl);

    let index_partitioning = opts.config.index_block_partitioning_policy.get(dst_lvl);
    let filter_partitioning = opts.config.filter_block_partitioning_policy.get(dst_lvl);

    log::debug!(
        "Compacting tables {:?} into L{} (canonical L{}), target_size={}, data_block_restart_interval={data_block_restart_interval}, index_block_restart_interval={index_block_restart_interval}, data_block_size={data_block_size}, data_block_compression={data_block_compression:?}, index_block_compression={index_block_compression:?}, mvcc_gc_watermark={}",
        payload.table_ids,
        payload.dest_level,
        payload.canonical_level,
        payload.target_size,
        opts.mvcc_gc_watermark,
    );

    let mut table_writer = MultiWriter::new(
        table_base_folder,
        opts.table_id_generator.clone(),
        payload.target_size,
        payload.dest_level,
    )?;

    if index_partitioning {
        table_writer = table_writer.use_partitioned_index();
    }
    if filter_partitioning {
        table_writer = table_writer.use_partitioned_filter();
    }

    #[expect(clippy::cast_possible_truncation, reason = "max key size = u16")]
    let last_level = (version.level_count() - 1) as u8;
    let is_last_level = payload.dest_level == last_level;

    Ok(table_writer
        .use_data_block_restart_interval(data_block_restart_interval)
        .use_index_block_restart_interval(index_block_restart_interval)
        .use_data_block_compression(data_block_compression)
        .use_data_block_size(data_block_size)
        .use_data_block_hash_ratio(data_block_hash_ratio)
        .use_index_block_compression(index_block_compression)
        .use_bloom_policy({
            use crate::config::FilterPolicyEntry::{Bloom, None};
            use crate::table::filter::BloomConstructionPolicy;

            if is_last_level && opts.config.expect_point_read_hits {
                BloomConstructionPolicy::BitsPerKey(0.0)
            } else {
                match opts
                    .config
                    .filter_policy
                    .get(usize::from(payload.dest_level))
                {
                    Bloom(policy) => policy,
                    None => BloomConstructionPolicy::BitsPerKey(0.0),
                }
            }
        }))
}

// TODO: find a better name
pub(super) trait CompactionFlavour {
    fn write(&mut self, item: InternalValue) -> crate::Result<()>;

    #[warn(clippy::too_many_arguments)]
    fn finish(
        self: Box<Self>,
        version: &Version,
        opts: &Options,
        payload: &CompactionPayload,
        blob_frag_map: FragmentationMap,
        extra_blob_files: Vec<BlobFile>,
    ) -> crate::Result<NewCompactionResult>;
}

/// Compaction worker that will relocate blobs that sit in blob files that are being rewritten
pub struct RelocatingCompaction {
    inner: StandardCompaction,
    blob_scanners: HashMap<BlobFileId, BlobFileScanner>,
    blob_writer: BlobFileWriter,

    blob_compression: CompressionType,

    rewriting_blob_file_ids: HashSet<BlobFileId>,
    rewriting_blob_files: Vec<BlobFile>,
}

impl RelocatingCompaction {
    pub fn new(
        inner: StandardCompaction,
        blob_scanners: Vec<BlobFileScanner>,
        blob_writer: BlobFileWriter,
        blob_compression: CompressionType,
        rewriting_blob_files: Vec<BlobFile>,
    ) -> Self {
        Self {
            inner,
            blob_scanners: blob_scanners
                .into_iter()
                .map(|scanner| (scanner.blob_file_id(), scanner))
                .collect(),
            blob_writer,
            blob_compression,
            rewriting_blob_file_ids: rewriting_blob_files.iter().map(BlobFile::id).collect(),
            rewriting_blob_files,
        }
    }

    /// Returns the blob the given vptr points to (skipping all blobs before it),
    /// and the compression of its blob file.
    fn take_blob(
        &mut self,
        indirection: &BlobIndirection,
    ) -> crate::Result<(ScanEntry, CompressionType)> {
        #[expect(
            clippy::expect_used,
            reason = "every rewritten blob file is expected to have a scanner"
        )]
        let scanner = self
            .blob_scanners
            .get_mut(&indirection.vhandle.blob_file_id)
            .expect("rewritten blob file should have a scanner");

        #[expect(clippy::expect_used, reason = "vptr is expected to match with blob")]
        let blob_entry = find_blob(scanner, indirection)?
            .expect("vptr was not matched with blob (scanner is unexpectedly exhausted)");

        Ok((blob_entry, scanner.compression()))
    }
}

impl CompactionFlavour for RelocatingCompaction {
    fn write(&mut self, item: InternalValue) -> crate::Result<()> {
        if item.key.value_type.is_indirection() {
            let mut reader = &item.value[..];

            let indirection = BlobIndirection::decode_from(&mut reader).inspect_err(|e| {
                log::error!("Failed to deserialize blob indirection {item:?}: {e:?}");
            })?;

            log::trace!(
                "{:?}:{} => encountered indirection: {indirection:?}",
                item.key.user_key,
                item.key.seqno,
            );

            let indirection = if self
                .rewriting_blob_file_ids
                .contains(&indirection.vhandle.blob_file_id)
            {
                let (blob_entry, source_compression) = self.take_blob(&indirection)?;
                let blob_file_id = indirection.vhandle.blob_file_id;

                assert_eq!(
                    blob_entry.key, item.key.user_key,
                    "matched blob has different key than vptr",
                );
                assert_eq!(
                    blob_entry.offset, indirection.vhandle.offset,
                    "matched blob has different offset than vptr",
                );

                log::trace!(
                    "=> use blob: {:?}:{} offset: {} from BF {}",
                    blob_entry.key,
                    blob_entry.seqno,
                    blob_entry.offset,
                    blob_file_id,
                );

                log::trace!("RELOCATE to {indirection:?}");

                // IMPORTANT: The blob is written as it is (passthrough), so it has to use the
                // compression of the new blob file
                let on_disk_value = transcode_blob(
                    &blob_entry.value,
                    blob_entry.uncompressed_len,
                    source_compression,
                    self.blob_compression,
                )?;

                let new_indirection = BlobIndirection {
                    vhandle: self.blob_writer.write_raw(
                        &item.key.user_key,
                        item.key.seqno,
                        &on_disk_value,
                        blob_entry.uncompressed_len,
                    )?,
                    size: indirection.size,
                };

                debug_assert!(
                    source_compression != self.blob_compression
                        || new_indirection.vhandle.on_disk_size == indirection.vhandle.on_disk_size,
                    "redirecting blob should not change its size",
                );

                self.inner
                    .table_writer
                    .write(InternalValue::from_components(
                        item.key.user_key,
                        new_indirection.encode_into_vec(),
                        item.key.seqno,
                        crate::ValueType::Indirection,
                    ))?;

                new_indirection
            } else {
                // This blob is not part of the rewritten blob files
                // So just pass it through
                log::trace!("Pass through {indirection:?} because it is not being relocated");
                self.inner.table_writer.write(item)?;

                indirection
            };

            self.inner.table_writer.register_blob(indirection);
        } else {
            self.inner.table_writer.write(item)?;
        }

        Ok(())
    }

    fn finish(
        mut self: Box<Self>,
        version: &Version,
        opts: &Options,
        payload: &CompactionPayload,
        blob_frag_map: FragmentationMap,
        extra_blob_files: Vec<BlobFile>,
    ) -> crate::Result<NewCompactionResult> {
        log::debug!(
            "Relocating compaction done in {:?}",
            self.inner.start.elapsed(),
        );

        let tables_to_delete = std::mem::take(&mut self.inner.tables_to_rewrite);
        let dst_lvl = payload.dest_level as usize;

        let created_tables = self.inner.consume_writer(opts, dst_lvl)?;
        let mut created_blob_files = self.blob_writer.finish()?;
        created_blob_files.extend(extra_blob_files);

        let mut blob_files_to_drop = self.rewriting_blob_files;

        for blob_file in version.blob_files.iter() {
            if blob_file.is_dead(version.gc_stats()) {
                blob_files_to_drop.push(blob_file.clone());
            }
        }

        let mut version_edit = vec![
            EditRecord::AddTables {
                level: dst_lvl,
                tables: created_tables.iter().map(Into::into).collect(),
            },
            EditRecord::DropTables(tables_to_delete.iter().map(Table::id).collect()),
        ];

        // IMPORTANT: Relocated blobs (and blobs written by a compaction filter) live in new blob
        // files, which the new tables point to; add them before the other blob file records,
        // because dropping blob files prunes fragmentation stats of unknown blob files
        if !created_blob_files.is_empty() {
            version_edit.push(EditRecord::AddBlobFiles {
                blob_files: created_blob_files.iter().map(Into::into).collect(),
            });
        }

        if !blob_frag_map.is_empty() {
            version_edit.push(EditRecord::UpdateFragMap(blob_frag_map.clone()));
        }

        if !blob_files_to_drop.is_empty() {
            version_edit.push(EditRecord::DropBlobFiles(
                blob_files_to_drop.iter().map(BlobFile::id).collect(),
            ));
        }

        Ok(NewCompactionResult {
            version_edit: VersionEdit::new(version_edit),
            hidden_tables: None,
            inner: crate::compaction::worker::CompactionOperation::Merge {
                created_tables,
                tables_to_delete,
                dst_lvl,
                blob_frag_map,
                created_blob_files,
                blob_files_to_drop,
            },
        })
    }
}

/// Standard compaction worker that just passes through all its data
pub struct StandardCompaction {
    start: Instant,
    table_writer: MultiWriter,
    tables_to_rewrite: Vec<Table>,
}

impl StandardCompaction {
    pub fn new(table_writer: MultiWriter, tables_to_rewrite: Vec<Table>) -> Self {
        Self {
            start: Instant::now(),
            table_writer,
            tables_to_rewrite,
        }
    }

    fn consume_writer(self, opts: &Options, dst_lvl: usize) -> crate::Result<Vec<Table>> {
        let table_base_folder = self.table_writer.base_path.clone();

        let pin_filter = opts.config.filter_block_pinning_policy.get(dst_lvl);
        let pin_index = opts.config.index_block_pinning_policy.get(dst_lvl);

        self.table_writer
            .finish()?
            .into_iter()
            .map(|(table_id, checksum)| -> crate::Result<Table> {
                Table::recover(
                    table_base_folder.join(table_id.to_string()),
                    checksum,
                    0,
                    opts.tree_id,
                    opts.config.cache.clone(),
                    opts.config.descriptor_table.clone(),
                    pin_filter,
                    pin_index,
                    #[cfg(feature = "metrics")]
                    opts.metrics.clone(),
                )
            })
            .collect::<crate::Result<Vec<_>>>()
    }
}

impl CompactionFlavour for StandardCompaction {
    fn write(&mut self, item: InternalValue) -> crate::Result<()> {
        let indirection = if item.key.value_type.is_indirection() {
            Some({
                let mut reader = &item.value[..];
                BlobIndirection::decode_from(&mut reader)?
            })
        } else {
            None
        };

        self.table_writer.write(item)?;

        if let Some(indirection) = indirection {
            self.table_writer.register_blob(indirection);
        }

        Ok(())
    }

    fn finish(
        mut self: Box<Self>,
        version: &Version,
        opts: &Options,
        payload: &CompactionPayload,
        blob_frag_map: FragmentationMap,
        extra_blob_files: Vec<BlobFile>,
    ) -> crate::Result<NewCompactionResult> {
        log::debug!("Compaction done in {:?}", self.start.elapsed());

        let dst_lvl = usize::from(payload.dest_level);
        let tables_to_delete = std::mem::take(&mut self.tables_to_rewrite);
        let created_tables = self.consume_writer(opts, dst_lvl)?;

        let mut blob_files_to_drop = Vec::default();

        for blob_file in version.blob_files.iter() {
            if blob_file.is_dead(version.gc_stats()) {
                blob_files_to_drop.push(blob_file.clone());
            }
        }

        let mut version_edit = vec![
            EditRecord::AddTables {
                level: dst_lvl,
                tables: created_tables.iter().map(Into::into).collect(),
            },
            EditRecord::DropTables(tables_to_delete.iter().map(Table::id).collect()),
        ];

        // IMPORTANT: Blobs written by a compaction filter live in new blob files,
        // see `RelocatingCompaction::finish`
        if !extra_blob_files.is_empty() {
            version_edit.push(EditRecord::AddBlobFiles {
                blob_files: extra_blob_files.iter().map(Into::into).collect(),
            });
        }

        if !blob_frag_map.is_empty() {
            version_edit.push(EditRecord::UpdateFragMap(blob_frag_map.clone()));
        }

        if !blob_files_to_drop.is_empty() {
            version_edit.push(EditRecord::DropBlobFiles(
                blob_files_to_drop.iter().map(BlobFile::id).collect(),
            ));
        }

        Ok(NewCompactionResult {
            version_edit: VersionEdit::new(version_edit),
            hidden_tables: None,
            inner: crate::compaction::worker::CompactionOperation::Merge {
                created_tables,
                tables_to_delete,
                dst_lvl,
                blob_frag_map,
                created_blob_files: extra_blob_files,
                blob_files_to_drop,
            },
        })
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::{vlog::ValueHandle, UserKey, UserValue};

    #[expect(clippy::unnecessary_wraps)]
    fn entry(key: &[u8], offset: u64) -> crate::Result<ScanEntry> {
        Ok(ScanEntry {
            key: UserKey::from(key),
            offset,
            seqno: 0,
            uncompressed_len: 0,
            value: UserValue::empty(),
        })
    }

    fn vptr(offset: u64) -> BlobIndirection {
        BlobIndirection {
            size: 0,
            vhandle: ValueHandle {
                blob_file_id: 0,
                offset,
                on_disk_size: 0,
            },
        }
    }

    #[test]
    fn find_blob_simple() -> crate::Result<()> {
        let mut iter = [
            entry(b"a", 0),
            entry(b"a", 1),
            entry(b"a", 2),
            entry(b"a", 3),
            entry(b"a", 4),
        ]
        .into_iter();

        assert_eq!(entry(b"a", 4)?, find_blob(&mut iter, &vptr(4))?.unwrap());
        assert!(iter.next().is_none());

        Ok(())
    }

    #[test]
    fn find_blob_multiple_keys() -> crate::Result<()> {
        let mut iter = [
            entry(b"a", 0),
            entry(b"b", 1),
            entry(b"c", 2),
            entry(b"d", 3),
            entry(b"e", 4),
        ]
        .into_iter();

        assert_eq!(entry(b"e", 4)?, find_blob(&mut iter, &vptr(4))?.unwrap());

        Ok(())
    }

    #[test]
    fn find_blob_consecutive() -> crate::Result<()> {
        let mut iter = [entry(b"a", 0), entry(b"b", 1), entry(b"c", 2)].into_iter();

        assert_eq!(entry(b"a", 0)?, find_blob(&mut iter, &vptr(0))?.unwrap());
        assert_eq!(entry(b"c", 2)?, find_blob(&mut iter, &vptr(2))?.unwrap());
        assert!(find_blob(&mut iter, &vptr(3))?.is_none());

        Ok(())
    }
}
