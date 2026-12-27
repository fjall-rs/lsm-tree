use lsm_tree::{get_tmp_folder, AbstractTree, Cache, Config, SeqNo, SequenceNumberCounter};
use std::sync::Arc;
use test_log::test;

const ITEM_COUNT: u32 = 2_000;

// NOTE: Shard count is a power of two, so these divide evenly between shards
const LARGE: u64 = 64 * 1_024 * 1_024;
const SMALL: u64 = 1_024 * 1_024;

fn value(i: u32) -> Vec<u8> {
    i.to_be_bytes().repeat(1_000)
}

#[test]
fn cache_set_capacity() -> lsm_tree::Result<()> {
    let folder = get_tmp_folder();

    let cache = Arc::new(Cache::with_capacity_bytes(LARGE));

    let tree = Config::new(
        &folder,
        SequenceNumberCounter::default(),
        SequenceNumberCounter::default(),
    )
    .use_cache(cache.clone())
    .open()?;

    for i in 0..ITEM_COUNT {
        tree.insert(i.to_be_bytes(), value(i), 0);
    }
    tree.flush_active_memtable(0)?;

    let read_all = || -> lsm_tree::Result<()> {
        for i in 0..ITEM_COUNT {
            let item = tree.get(i.to_be_bytes(), SeqNo::MAX)?;
            assert_eq!(Some(&*value(i)), item.as_deref());
        }
        Ok(())
    };

    read_all()?;
    assert!(cache.size() > SMALL);

    for capacity in [SMALL, 0] {
        // Shrinking evicts right away...
        cache.set_capacity(capacity);
        assert_eq!(capacity, cache.capacity());
        assert!(cache.size() <= capacity);

        // ...and the new capacity is upheld by subsequent reads
        read_all()?;
        assert!(cache.size() <= capacity);

        // Growing makes space again
        cache.set_capacity(LARGE);
        assert_eq!(LARGE, cache.capacity());

        read_all()?;
        assert!(cache.size() > SMALL);
    }

    Ok(())
}
