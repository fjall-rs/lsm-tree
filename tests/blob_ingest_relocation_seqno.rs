use lsm_tree::{
    get_tmp_folder, AbstractTree, KvSeparationOptions, MemorySuperVersionSetProvider, SeqNo,
    SequenceNumberCounter,
};
use std::sync::Arc;
use test_log::test;

/// Blob GC (relocation) merges the rewritten blob files by (key, blob seqno DESC),
/// and expects that order to match the compaction stream's (key, item seqno DESC).
///
/// Ingested blobs are written with seqno 0, but their items get the ingestion's
/// global seqno, so for a key that has an older, regularly written blob, the two orders
/// disagree: the older blob is drained before its vptr shows up in the compaction stream.
#[test]
fn blob_tree_relocation_after_ingest_keeps_old_version() -> lsm_tree::Result<()> {
    run(true)
}

/// Control: the same steps pass if the new value is written regularly instead of ingested
#[test]
fn blob_tree_relocation_after_write_keeps_old_version() -> lsm_tree::Result<()> {
    run(false)
}

fn run(ingest: bool) -> lsm_tree::Result<()> {
    let folder = get_tmp_folder();
    let path = folder.path();

    let seqno = SequenceNumberCounter::default();
    let version_set_provider = Arc::new(MemorySuperVersionSetProvider::default());

    let tree = lsm_tree::Config::new(path, version_set_provider.clone())
        .data_block_size_policy(lsm_tree::config::BlockSizePolicy::all(1))
        .with_kv_separation(Some(
            KvSeparationOptions::default()
                .compression(lsm_tree::CompressionType::None)
                .age_cutoff(1.0),
        ))
        .open()?;

    let old_value = b"old".repeat(2_000);
    let new_value = b"new".repeat(2_000);
    let filler = b"abc".repeat(2_000);

    // NOTE: Start above 0, so the regularly written blob's seqno differs from an ingested blob's
    seqno.next();

    // Regular write: blob is stored with its real seqno
    tree.insert("a", &old_value, seqno.next());
    tree.insert("b", &filler, seqno.next());
    version_set_provider.flush_active_memtable(&tree, seqno.next(), 0)?;

    // A snapshot is opened here; it has to keep seeing the old value
    let snapshot_seqno = seqno.get();
    let gc_watermark = snapshot_seqno - 1;
    assert_eq!(&*tree.get("a", snapshot_seqno)?.unwrap(), old_value);

    if ingest {
        // Ingestion: blobs are stored with seqno 0, the items get the (higher) global seqno
        let mut ingestion = tree.ingestion()?;
        ingestion.write("a", &new_value)?;
        ingestion.write("c", &filler)?;
        let (ingestion_result, ingestion_seqno) = ingestion
            .finish(
                || {
                    version_set_provider
                        .flush_active_memtable(&tree, seqno.next(), gc_watermark)
                        .map(|_| ())
                },
                || seqno.next(),
            )?
            .expect("ingestion should contain writes");
        version_set_provider.register_flush(ingestion_result, ingestion_seqno);
    } else {
        tree.insert("a", &new_value, seqno.next());
        tree.insert("c", &filler, seqno.next());
        version_set_provider.flush_active_memtable(&tree, seqno.next(), gc_watermark)?;
    }

    assert_eq!(2, tree.blob_file_count());

    // Split into one table per key
    version_set_provider.compact(
        &tree,
        Arc::new(lsm_tree::compaction::Major::new(1)),
        seqno.next(),
        gc_watermark,
    )?;
    assert_eq!(3, tree.table_count());
    assert_eq!(2, tree.blob_file_count());

    // Drop the fillers, so both blob files are fragmented (but not dead)
    version_set_provider.drop_range(&tree, "b"..="c", seqno.next(), gc_watermark)?;
    assert_eq!(1, tree.table_count());
    assert_eq!(2, tree.blob_file_count());

    assert_eq!(&*tree.get("a", SeqNo::MAX)?.unwrap(), new_value);
    assert_eq!(&*tree.get("a", snapshot_seqno)?.unwrap(), old_value);

    // Both blob files are stale now, so they are rewritten
    version_set_provider.compact(
        &tree,
        Arc::new(lsm_tree::compaction::Major::default()),
        seqno.next(),
        gc_watermark,
    )?;

    assert_eq!(&*tree.get("a", SeqNo::MAX)?.unwrap(), new_value);
    assert_eq!(&*tree.get("a", snapshot_seqno)?.unwrap(), old_value);

    Ok(())
}
