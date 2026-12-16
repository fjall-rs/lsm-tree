use lsm_tree::{
    compaction::filter::{
        CompactionFilter, Context as CompactionFilterContext, Factory, ItemAccessor, Verdict,
    },
    get_tmp_folder, AbstractTree, AnyTree, BlobCachePolicy, Cache, Config, Guard as _,
    KvSeparationOptions, SeqNo, SequenceNumberCounter,
};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};
use test_log::test;

const VALUE_LEN: usize = 256 * 1_024;

// 128 MiB. lsm-tree's 10_000-item estimate and quick_cache's 32-item-per-shard floor cap the
// shard count at 256, so each shard holds 512 KiB and the blob fits one shard.
const CACHE_BYTES: u64 = 128 * 1_024 * 1_024;

/// Builds a fresh tree whose only key is a blob, runs `read`, and returns how much the cache grew.
fn cache_growth(
    policy: BlobCachePolicy,
    filter: Option<Arc<dyn Factory>>,
    read: impl FnOnce(&AnyTree) -> lsm_tree::Result<()>,
) -> lsm_tree::Result<u64> {
    let folder = get_tmp_folder();
    let cache = Arc::new(Cache::with_capacity_bytes(CACHE_BYTES));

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
    .with_compaction_filter_factory(filter)
    .use_cache(cache.clone())
    .open()?;

    let value = big_value();
    tree.insert("blob", &value, 0);
    tree.flush_active_memtable(0)?;

    let before = cache.size();
    read(&tree)?;
    Ok(cache.size().saturating_sub(before))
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

fn read_get(tree: &AnyTree) -> lsm_tree::Result<()> {
    let got = tree.get("blob", SeqNo::MAX)?.expect("should exist");
    assert_eq!(&*got, big_value());

    let got = tree.get("blob", SeqNo::MAX)?.expect("should exist");
    assert_eq!(&*got, big_value());

    Ok(())
}

fn read_iter_into_inner(tree: &AnyTree) -> lsm_tree::Result<()> {
    let (_, got) = tree
        .iter(SeqNo::MAX, None)
        .next()
        .expect("should exist")
        .into_inner()?;
    assert_eq!(&*got, big_value());
    Ok(())
}

fn read_iter_into_inner_if(tree: &AnyTree) -> lsm_tree::Result<()> {
    let (_, got) = tree
        .iter(SeqNo::MAX, None)
        .next()
        .expect("should exist")
        .into_inner_if(|_| true)?;
    assert_eq!(&*got.expect("predicate matched"), big_value());
    Ok(())
}

fn read_compaction(tree: &AnyTree) -> lsm_tree::Result<()> {
    tree.major_compact(u64::MAX, SeqNo::MAX)
}

/// Records how many bytes of each value the compaction filter could read.
struct LenFilter(Arc<AtomicUsize>);

impl CompactionFilter for LenFilter {
    fn filter_item(
        &mut self,
        item: ItemAccessor<'_>,
        _ctx: &CompactionFilterContext,
    ) -> lsm_tree::Result<Verdict> {
        self.0.store(item.value()?.len(), Ordering::SeqCst);
        Ok(Verdict::Keep)
    }
}

struct LenFactory(Arc<AtomicUsize>);

impl Factory for LenFactory {
    fn name(&self) -> &str {
        "blob_cache_len"
    }

    fn make_filter(&self, _ctx: &CompactionFilterContext) -> Box<dyn CompactionFilter> {
        Box::new(LenFilter(self.0.clone()))
    }
}

#[test]
fn blob_cache_always_inserts_blob_into_cache() -> lsm_tree::Result<()> {
    let growth = cache_growth(BlobCachePolicy::Always, None, read_get)?;
    assert!(
        growth >= VALUE_LEN as u64,
        "expected blob in cache: growth={growth}"
    );
    Ok(())
}

#[test]
fn blob_cache_never_skips_blob_insert() -> lsm_tree::Result<()> {
    let growth = cache_growth(BlobCachePolicy::Never, None, read_get)?;
    assert!(
        growth < VALUE_LEN as u64,
        "expected blob to skip cache: growth={growth}"
    );
    Ok(())
}

#[test]
fn blob_cache_always_inserts_on_iter_into_inner() -> lsm_tree::Result<()> {
    let growth = cache_growth(BlobCachePolicy::Always, None, read_iter_into_inner)?;
    assert!(
        growth >= VALUE_LEN as u64,
        "expected blob in cache: growth={growth}"
    );
    Ok(())
}

#[test]
fn blob_cache_never_skips_on_iter_into_inner() -> lsm_tree::Result<()> {
    let growth = cache_growth(BlobCachePolicy::Never, None, read_iter_into_inner)?;
    assert!(
        growth < VALUE_LEN as u64,
        "expected blob to skip cache: growth={growth}"
    );
    Ok(())
}

#[test]
fn blob_cache_always_inserts_on_iter_into_inner_if() -> lsm_tree::Result<()> {
    let growth = cache_growth(BlobCachePolicy::Always, None, read_iter_into_inner_if)?;
    assert!(
        growth >= VALUE_LEN as u64,
        "expected blob in cache: growth={growth}"
    );
    Ok(())
}

#[test]
fn blob_cache_never_skips_on_iter_into_inner_if() -> lsm_tree::Result<()> {
    let growth = cache_growth(BlobCachePolicy::Never, None, read_iter_into_inner_if)?;
    assert!(
        growth < VALUE_LEN as u64,
        "expected blob to skip cache: growth={growth}"
    );
    Ok(())
}

#[test]
fn blob_cache_always_inserts_on_compaction_filter() -> lsm_tree::Result<()> {
    let seen = Arc::new(AtomicUsize::new(0));
    let filter: Arc<dyn Factory> = Arc::new(LenFactory(seen.clone()));
    let growth = cache_growth(BlobCachePolicy::Always, Some(filter), read_compaction)?;
    assert_eq!(seen.load(Ordering::SeqCst), VALUE_LEN);
    assert!(
        growth >= VALUE_LEN as u64,
        "expected blob in cache: growth={growth}"
    );
    Ok(())
}

#[test]
fn blob_cache_never_skips_on_compaction_filter() -> lsm_tree::Result<()> {
    let seen = Arc::new(AtomicUsize::new(0));
    let filter: Arc<dyn Factory> = Arc::new(LenFactory(seen.clone()));
    let growth = cache_growth(BlobCachePolicy::Never, Some(filter), read_compaction)?;
    assert_eq!(seen.load(Ordering::SeqCst), VALUE_LEN);
    assert!(
        growth < VALUE_LEN as u64,
        "expected blob to skip cache: growth={growth}"
    );
    Ok(())
}
