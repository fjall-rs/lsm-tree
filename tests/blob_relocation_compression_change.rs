#![cfg(feature = "lz4_flex_0")]

use lsm_tree::{
    get_tmp_folder, AbstractTree, CompressionType, KvSeparationOptions,
    MemorySuperVersionSetProvider, SeqNo, SequenceNumberCounter,
};
use std::sync::Arc;
use test_log::test;

/// Blob GC (relocation) copies the on-disk blob bytes as they are (passthrough),
/// but the new blob file is labelled with the tree's *current* blob compression.
///
/// If the blob compression was changed after the blob was written, the relocated blob
/// is read back with the wrong codec.
fn run(before: CompressionType, after: CompressionType) -> lsm_tree::Result<()> {
    let folder = get_tmp_folder();
    let path = folder.path();

    let seqno = SequenceNumberCounter::default();
    let version_set_provider = Arc::new(MemorySuperVersionSetProvider::default());

    let big_value = b"neptune!".repeat(1_000);
    let filler = b"winter!".repeat(1_000);

    {
        let tree = lsm_tree::Config::new(path, version_set_provider.clone())
            .with_kv_separation(Some(
                KvSeparationOptions::default()
                    .compression(before)
                    .age_cutoff(1.0),
            ))
            .open()?;

        tree.insert("a", &big_value, seqno.next());
        tree.insert("b", &filler, seqno.next());
        version_set_provider.flush_active_memtable(&tree, seqno.next(), 0)?;

        assert_eq!(1, tree.blob_file_count());
        assert_eq!(&*tree.get("a", SeqNo::MAX)?.unwrap(), big_value);
    }

    {
        let tree = lsm_tree::Config::new(path, version_set_provider.clone())
            .with_kv_separation(Some(
                KvSeparationOptions::default()
                    .compression(after)
                    .age_cutoff(1.0),
            ))
            .open()?;

        // Reading a blob file with another compression than the configured one works
        assert_eq!(&*tree.get("a", SeqNo::MAX)?.unwrap(), big_value);

        tree.remove("b", seqno.next());
        version_set_provider.flush_active_memtable(&tree, seqno.next(), 0)?;

        // The first compaction drops "b", so the blob file becomes fragmented...
        version_set_provider.compact(
            &tree,
            Arc::new(lsm_tree::compaction::Major::default()),
            seqno.next(),
            SeqNo::MAX,
        )?;
        assert!(!tree.current_version().gc_stats().is_empty());
        assert_eq!(&*tree.get("a", SeqNo::MAX)?.unwrap(), big_value);

        // ...and the second one rewrites it
        version_set_provider.compact(
            &tree,
            Arc::new(lsm_tree::compaction::Major::default()),
            seqno.next(),
            SeqNo::MAX,
        )?;
        assert!(tree.current_version().gc_stats().is_empty());
        assert_eq!(1, tree.blob_file_count());

        let value = tree.get("a", SeqNo::MAX)?.unwrap();
        assert_eq!(value.len(), big_value.len());
        assert_eq!(&*value, big_value);
    }

    Ok(())
}

#[test]
fn blob_tree_relocation_after_compression_change_lz4_to_none() -> lsm_tree::Result<()> {
    run(CompressionType::Lz4, CompressionType::None)
}

#[test]
fn blob_tree_relocation_after_compression_change_none_to_lz4() -> lsm_tree::Result<()> {
    run(CompressionType::None, CompressionType::Lz4)
}

/// Control: without a compression change, the same steps pass
#[test]
fn blob_tree_relocation_without_compression_change() -> lsm_tree::Result<()> {
    run(CompressionType::Lz4, CompressionType::Lz4)
}
