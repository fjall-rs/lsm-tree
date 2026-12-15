use lsm_tree::{
    get_tmp_folder, AbstractTree, AnyTree, BlobCachePolicy, Cache, Config, KvSeparationOptions,
    SeqNo, SequenceNumberCounter,
};
use std::sync::Arc;
use test_log::test;

const VALUE_LEN: usize = 256 * 1_024;

fn setup(policy: BlobCachePolicy) -> lsm_tree::Result<(tempfile::TempDir, Arc<Cache>, AnyTree)> {
    let folder = get_tmp_folder();
    // Sized so the 256 KiB blob fits one shard's hot limit even at quick_cache's max 256 shards.
    let cache = Arc::new(Cache::with_capacity_bytes(80 * 1_024 * 1_024));

    let tree = Config::new(
        folder.path(),
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .with_kv_separation(Some(
        KvSeparationOptions::default()
            .separation_threshold(1_024)
            .blob_cache_policy(policy),
    ))
    .use_cache(cache.clone())
    .open()?;

    Ok((folder, cache, tree))
}

fn big_value() -> Vec<u8> {
    let mut value = Vec::with_capacity(VALUE_LEN);
    let mut x = 0x9E37_79B9_7F4A_7C15u64;

    for _ in 0..VALUE_LEN {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        value.push((x & 0xFF) as u8);
    }

    value
}

#[test]
fn blob_cache_always_inserts_blob_into_cache() -> lsm_tree::Result<()> {
    let (_folder, cache, tree) = setup(BlobCachePolicy::Always)?;

    let value = big_value();
    tree.insert("blob", &value, 0);
    tree.flush_active_memtable(0)?;

    let before = cache.size();

    let got = tree.get("blob", SeqNo::MAX)?.expect("should exist");
    assert_eq!(&*got, value);

    let after = cache.size();
    assert!(
        after - before >= 256 * 1_024,
        "expected blob to be inserted into cache: before={before}, after={after}"
    );

    Ok(())
}

#[test]
fn blob_cache_never_skips_blob_insert() -> lsm_tree::Result<()> {
    let (_folder, cache, tree) = setup(BlobCachePolicy::Never)?;

    let value = big_value();
    tree.insert("blob", &value, 0);
    tree.flush_active_memtable(0)?;

    let before = cache.size();

    let got = tree.get("blob", SeqNo::MAX)?.expect("should exist");
    assert_eq!(&*got, value);

    let after = cache.size();
    assert!(
        after - before < 256 * 1_024,
        "expected blob to not be inserted into cache: before={before}, after={after}"
    );

    let got = tree.get("blob", SeqNo::MAX)?.expect("should exist");
    assert_eq!(&*got, value);

    Ok(())
}
