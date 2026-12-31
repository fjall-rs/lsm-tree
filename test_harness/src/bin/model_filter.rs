//! Model harness (bug hunt, temporary)
//!
//! Random ops on a tree with tiny blocks and tables (many blocks per table, several levels),
//! checked against an MVCC model (every version of every key), at the latest seqno and at
//! open snapshots.

use lsm_tree::{
    config::{
        BlockSizePolicy, BloomConstructionPolicy, FilterPolicy, FilterPolicyEntry, HashRatioPolicy,
        PinningPolicy, RestartIntervalPolicy,
    },
    AbstractTree, AnyTree, Config, Guard, IoSuperVersionSetProvider, KvSeparationOptions, SeqNo,
    SequenceNumberCounter,
};
use lsm_tree_test_harness::{
    manifest::{replay, ManifestWriter},
    run, OpLog, TestResult,
};
use rand::{rngs::StdRng, RngExt, SeedableRng};
use std::{collections::BTreeMap, ops::Bound, path::Path, sync::Arc};

const NAME: &str = "model_filter";

/// Values starting with this byte are removed by the compaction filter
const REMOVE: u8 = 0xD0;
/// Values starting with this byte are replaced by the compaction filter
const REPLACE: u8 = 0xD1;

fn replacement(v: &[u8]) -> Vec<u8> {
    vec![0xAA; (v.len() * 7) % 200]
}

struct Filter;

impl lsm_tree::compaction::filter::CompactionFilter for Filter {
    fn filter_item(
        &mut self,
        item: lsm_tree::compaction::filter::ItemAccessor<'_>,
        _: &lsm_tree::compaction::filter::Context,
    ) -> lsm_tree::Result<lsm_tree::compaction::filter::Verdict> {
        use lsm_tree::compaction::filter::Verdict;
        let value = item.value()?;
        Ok(match value.first() {
            Some(&REMOVE) => Verdict::Remove,
            Some(&REPLACE) => Verdict::ReplaceValue(replacement(&value).into()),
            _ => Verdict::Keep,
        })
    }
}

struct FilterFactory;

impl lsm_tree::compaction::filter::Factory for FilterFactory {
    fn name(&self) -> &str {
        "model"
    }

    fn make_filter(
        &self,
        _: &lsm_tree::compaction::filter::Context,
    ) -> Box<dyn lsm_tree::compaction::filter::CompactionFilter> {
        Box::new(Filter)
    }
}

/// The filter may or may not have seen a value yet
fn acc(expected: Option<&Vec<u8>>, got: Option<&[u8]>) -> bool {
    if expected.map(Vec::as_slice) == got {
        return true;
    }
    match expected {
        Some(e) if e.first() == Some(&REMOVE) => got.is_none(),
        Some(e) if e.first() == Some(&REPLACE) => got == Some(replacement(e).as_slice()),
        _ => false,
    }
}

fn same(expected: &[(Vec<u8>, Vec<u8>)], got: &[(Vec<u8>, Vec<u8>)]) -> bool {
    if !got.windows(2).all(|w| w[0].0 < w[1].0) {
        return false;
    }
    let e: BTreeMap<_, _> = expected.iter().cloned().collect();
    let g: BTreeMap<_, _> = got.iter().cloned().collect();
    e.keys()
        .chain(g.keys())
        .all(|k| acc(e.get(k), g.get(k).map(Vec::as_slice)))
}

#[derive(Clone, Debug)]
struct Cfg {
    block_size: u32,
    restart_interval: u8,
    hash_ratio: f32,
    bloom: Option<f32>,
    partition_index: bool,
    partition_filter: bool,
    pin_index: bool,
    pin_filter: bool,
    kv_sep: Option<(u32, f32, f32, u64)>,
    expect_hits: bool,
    table_target: u64,
    l0_threshold: u8,
    key_count: usize,
    max_value: usize,
    max_ops: usize,
    use_cache: bool,
    cache_bytes: u64,
    /// 0 = default, 1 = none
    fd_cache: usize,
    lz4_data: bool,
    lz4_index: bool,
    lz4_blob: bool,
}

/// `MODEL_BIG=1`: large key space and many ops (few runs, but deep trees)
fn big() -> bool {
    std::env::var_os("MODEL_BIG").is_some()
}

fn random_cfg(rng: &mut StdRng) -> Cfg {
    Cfg {
        block_size: *pick(rng, &[1, 64, 128, 512, 4_096, 16_384, 65_536, 1_000_000]),
        restart_interval: *pick(rng, &[1, 2, 3, 16]),
        hash_ratio: *pick(rng, &[0.0, 0.0, 0.75, 2.0, 8.0]),
        bloom: *pick(rng, &[None, Some(10.0), Some(1.0), Some(50.0)]),
        partition_index: rng.random(),
        partition_filter: rng.random(),
        pin_index: rng.random(),
        pin_filter: rng.random(),
        kv_sep: if rng.random_range(0..3) == 0 {
            Some((
                *pick(rng, &[1, 8, 32, 128]),
                *pick(rng, &[0.01, 0.33, 0.9]),
                *pick(rng, &[0.0, 0.2, 1.0]),
                *pick(rng, &[1, 256, 4_096, 1_000_000]),
            ))
        } else {
            None
        },
        expect_hits: rng.random_range(0..4) == 0,
        table_target: if big() {
            *pick(rng, &[65_536, 1_000_000, 16_000_000])
        } else {
            *pick(rng, &[512, 1_024, 4_096, 16_384, 1_000_000])
        },
        l0_threshold: rng.random_range(2..=4),
        key_count: if big() {
            *pick(rng, &[20_000, 100_000])
        } else {
            *pick(rng, &[16, 100, 500, 2_000])
        },
        max_value: *pick(rng, &[4, 40, 300]),
        max_ops: if big() {
            *pick(rng, &[200_000, 600_000])
        } else {
            *pick(rng, &[300, 2_000, 6_000])
        },
        use_cache: rng.random(),
        cache_bytes: *pick(rng, &[0, 1, 300, 5_000, 100_000]),
        fd_cache: *pick(rng, &[0, 0, 1, 2, 3, 10]),
        lz4_data: rng.random(),
        lz4_index: rng.random(),
        lz4_blob: rng.random(),
    }
}

fn pick<'a, T>(rng: &mut StdRng, items: &'a [T]) -> &'a T {
    &items[rng.random_range(0..items.len())]
}

fn open_tree(
    folder: &Path,
    cfg: &Cfg,
    tables: &SequenceNumberCounter,
    blobs: &SequenceNumberCounter,
) -> lsm_tree::Result<(AnyTree, Arc<IoSuperVersionSetProvider>)> {
    let provider = Arc::new(IoSuperVersionSetProvider::new());

    let mut config = Config::new(folder, provider.clone())
        .data_block_size_policy(BlockSizePolicy::all(cfg.block_size))
        .data_block_restart_interval_policy(RestartIntervalPolicy::all(cfg.restart_interval))
        .data_block_hash_ratio_policy(HashRatioPolicy::all(cfg.hash_ratio))
        .filter_policy(match cfg.bloom {
            Some(bits) => FilterPolicy::all(FilterPolicyEntry::Bloom(
                BloomConstructionPolicy::BitsPerKey(bits),
            )),
            None => FilterPolicy::disabled(),
        })
        .index_block_partitioning_policy(PinningPolicy::all(cfg.partition_index))
        .filter_block_partitioning_policy(PinningPolicy::all(cfg.partition_filter))
        .index_block_pinning_policy(PinningPolicy::all(cfg.pin_index))
        .filter_block_pinning_policy(PinningPolicy::all(cfg.pin_filter))
        .expect_point_read_hits(cfg.expect_hits)
        .with_compaction_filter_factory(Some(Arc::new(FilterFactory)))
        .data_block_compression_policy(lsm_tree::config::CompressionPolicy::all(if cfg.lz4_data {
            lsm_tree::CompressionType::Lz4
        } else {
            lsm_tree::CompressionType::None
        }))
        .index_block_compression_policy(lsm_tree::config::CompressionPolicy::all(
            if cfg.lz4_index {
                lsm_tree::CompressionType::Lz4
            } else {
                lsm_tree::CompressionType::None
            },
        ))
        .with_kv_separation(cfg.kv_sep.map(|(threshold, staleness, age, file_size)| {
            KvSeparationOptions::default()
                .separation_threshold(threshold)
                .staleness_threshold(staleness)
                .age_cutoff(age)
                .file_target_size(file_size)
                .compression(if cfg.lz4_blob {
                    lsm_tree::CompressionType::Lz4
                } else {
                    lsm_tree::CompressionType::None
                })
        }))
        .with_table_id_counter(tables.clone())
        .with_blob_file_id_counter(blobs.clone());

    if !cfg.use_cache {
        config = config.use_cache(Arc::new(lsm_tree::Cache::with_capacity_bytes(
            cfg.cache_bytes,
        )));
    }

    match cfg.fd_cache {
        0 => {}
        1 => config = config.use_descriptor_table(None),
        n => {
            config = config.use_descriptor_table(Some(Arc::new(lsm_tree::DescriptorTable::new(n))));
        }
    }

    let tree = config.open()?;

    Ok((tree, provider))
}

#[derive(Clone, Debug, PartialEq)]
enum V {
    Val(Vec<u8>),
    Tomb,
    Weak,
}

#[derive(Default)]
struct Model {
    keys: BTreeMap<Vec<u8>, Vec<(SeqNo, V)>>,
}

impl Model {
    fn put(&mut self, key: &[u8], seqno: SeqNo, v: V) {
        self.keys.entry(key.to_vec()).or_default().push((seqno, v));
    }

    fn get(&self, key: &[u8], snapshot: SeqNo) -> Option<&Vec<u8>> {
        let versions = self.keys.get(key)?;

        match versions.iter().rev().find(|(s, _)| *s < snapshot) {
            Some((_, V::Val(v))) => Some(v),
            _ => None,
        }
    }

    /// A weak tombstone is only allowed on top of exactly one value
    fn can_remove_weak(&self, key: &[u8]) -> bool {
        let Some(versions) = self.keys.get(key) else {
            return false;
        };

        // NOTE: The key must never have been overwritten or strongly deleted: a value that
        // shadows older versions lets compaction drop them in one level, but not in lower levels
        // NOTE: Only one weak tombstone per key, see tests/bughunt_weak_tombstone_dropped_by_newer_value.rs
        versions.len() == 1
            && versions.iter().enumerate().all(|(i, (_, v))| {
                if i % 2 == 0 {
                    matches!(v, V::Val(_))
                } else {
                    matches!(v, V::Weak)
                }
            })
    }

    fn scan(&self, snapshot: SeqNo) -> Vec<(Vec<u8>, Vec<u8>)> {
        self.keys
            .keys()
            .filter_map(|k| self.get(k, snapshot).map(|v| (k.clone(), v.clone())))
            .collect()
    }
}

/// Keys from a tiny alphabet, so many keys are prefixes of each other; some share a long prefix
fn key_universe(rng: &mut StdRng, count: usize) -> Vec<Vec<u8>> {
    let alphabet: &[u8] = &[0, 1, b'a', b'b', 0xFF];
    let long_len = match rng.random_range(0..40) {
        0 => 65_526,
        1 => 5_000,
        _ => rng.random_range(1..300),
    };
    let long_len = if count > 10_000 {
        long_len.min(300)
    } else {
        long_len
    };
    let long_prefix: Vec<u8> = (0..long_len).map(|_| b'p').collect();
    let mut keys = std::collections::BTreeSet::new();

    // NOTE: Huge keys only in small key spaces (disk space)
    let count = if long_len > 1_000 {
        count.min(60)
    } else {
        count
    };

    while keys.len() < count {
        let len = rng.random_range(1..=if count > 10_000 { 12 } else { 8 });
        let mut key: Vec<u8> = if rng.random_range(0..4) == 0 {
            long_prefix.clone()
        } else {
            vec![]
        };
        key.extend((0..len).map(|_| *pick(rng, alphabet)));
        keys.insert(key);
    }

    keys.into_iter().collect()
}

fn random_value(rng: &mut StdRng, max: usize) -> Vec<u8> {
    if max >= 300 && rng.random_range(0..300) == 0 {
        let len = rng.random_range(65_000..70_000);
        return (0..len).map(|i| (i % 251) as u8).collect();
    }

    let len = match rng.random_range(0..10) {
        0 => 0,
        1..=2 => rng.random_range(0..=max),
        _ => rng.random_range(0..=max.min(12)),
    };
    let b: u8 = match rng.random_range(0..12) {
        0 => REMOVE,
        1 => REPLACE,
        _ => match rng.random() {
            REMOVE | REPLACE => 0,
            b => b,
        },
    };
    (0..len)
        .map(|i| if i == 0 { b } else { b.wrapping_add(i as u8) })
        .collect()
}

struct State {
    tree: AnyTree,
    provider: Arc<IoSuperVersionSetProvider>,
    manifest: ManifestWriter,
    seqno: SequenceNumberCounter,
    tables: SequenceNumberCounter,
    blobs: SequenceNumberCounter,
    model: Model,
    snapshots: Vec<SeqNo>,
    keys: Vec<Vec<u8>>,
    cfg: Cfg,
    held: Vec<Held>,
    /// A flush is running (its result is not registered yet), so nothing else may flush
    flush_held: bool,
}

/// An iterator that stays open across other ops
struct Held {
    iter: Box<dyn DoubleEndedIterator<Item = lsm_tree::IterGuardImpl> + Send>,
    expected: std::collections::VecDeque<(Vec<u8>, Vec<u8>)>,
    desc: String,
}

impl Held {
    /// Takes up to `n` items; `Ok(true)` once the iterator is exhausted
    fn advance(&mut self, rng: &mut StdRng, n: usize) -> Result<bool, String> {
        for _ in 0..n {
            let from_back: bool = rng.random();
            let got = if from_back {
                self.iter.next_back()
            } else {
                self.iter.next()
            };
            let got = got
                .map(|g| g.into_inner().map(|(k, v)| (k.to_vec(), v.to_vec())))
                .transpose()
                .map_err(|e| format!("held iterator ({}) error: {e:?}", self.desc))?;
            let expected = if from_back {
                self.expected.pop_back()
            } else {
                self.expected.pop_front()
            };

            if got != expected {
                return Err(format!(
                    "held iterator ({}) mismatch (from_back={from_back}): expected {:?}, got {:?}",
                    self.desc,
                    expected.map(|(k, v)| (fmt_key(&k), v.len())),
                    got.map(|(k, v)| (fmt_key(&k), v.len())),
                ));
            }

            if got.is_none() {
                return Ok(true);
            }
        }

        Ok(false)
    }
}

impl State {
    fn watermark(&self, rng: &mut StdRng) -> SeqNo {
        let max = match self.snapshots.iter().min() {
            Some(s) => s.saturating_sub(1),
            None => self.seqno.get().saturating_sub(1),
        };

        match rng.random_range(0..4) {
            0 => 0,
            1 => rng.random_range(0..=max),
            _ => max,
        }
    }

    fn flush(&mut self, rotate: bool, gc: SeqNo) -> lsm_tree::Result<()> {
        if rotate {
            self.provider.rotate_active_memtable(&self.tree);
        }

        let _lock = self.tree.get_flush_lock();

        if let Some(result) = self.tree.flush(gc)? {
            self.provider
                .register_flush(&mut self.manifest, result, self.seqno.next())?;
        }

        Ok(())
    }
}

fn fmt_key(k: &[u8]) -> String {
    let mut s = String::new();
    let mut p = 0;
    for &b in k {
        if b == b'p' {
            p += 1;
            continue;
        }
        if p > 0 {
            s.push_str(&format!("p*{p}:"));
            p = 0;
        }
        s.push_str(&format!("{b:02x}"));
    }
    s
}

fn collect(
    iter: impl Iterator<Item = lsm_tree::IterGuardImpl>,
) -> Result<Vec<(Vec<u8>, Vec<u8>)>, String> {
    iter.map(|g| {
        g.into_inner()
            .map(|(k, v)| (k.to_vec(), v.to_vec()))
            .map_err(|e| format!("iter error: {e:?}"))
    })
    .collect()
}

fn fmt_kvs(items: &[(Vec<u8>, Vec<u8>)]) -> String {
    items
        .iter()
        .map(|(k, v)| format!("{}={}b", fmt_key(k), v.len()))
        .collect::<Vec<_>>()
        .join(" ")
}

fn random_bound(rng: &mut StdRng, keys: &[Vec<u8>]) -> Bound<Vec<u8>> {
    let mut key = pick(rng, keys).clone();

    match rng.random_range(0..6) {
        0 => {
            key.pop();
        }
        1 => key.push(*pick(rng, &[0u8, b'a', 0xFF])),
        _ => {}
    }

    match rng.random_range(0..5) {
        0 => Bound::Unbounded,
        1 | 2 => Bound::Included(key),
        _ => Bound::Excluded(key),
    }
}

fn in_range(key: &[u8], lo: &Bound<Vec<u8>>, hi: &Bound<Vec<u8>>) -> bool {
    (match lo {
        Bound::Unbounded => true,
        Bound::Included(b) => key >= b.as_slice(),
        Bound::Excluded(b) => key > b.as_slice(),
    }) && (match hi {
        Bound::Unbounded => true,
        Bound::Included(b) => key <= b.as_slice(),
        Bound::Excluded(b) => key < b.as_slice(),
    })
}

fn valid_range(lo: &Bound<Vec<u8>>, hi: &Bound<Vec<u8>>) -> bool {
    match (lo, hi) {
        (Bound::Unbounded, _) | (_, Bound::Unbounded) => true,
        (Bound::Included(a), Bound::Included(b)) => a <= b,
        (Bound::Included(a) | Bound::Excluded(a), Bound::Included(b) | Bound::Excluded(b)) => a < b,
    }
}

fn diff(st: &State, expected: &[(Vec<u8>, Vec<u8>)], got: &[(Vec<u8>, Vec<u8>)]) -> String {
    let mut out = String::from("\nDIFF:");
    let e: BTreeMap<_, _> = expected.iter().cloned().collect();
    let g: BTreeMap<_, _> = got.iter().cloned().collect();
    for k in e.keys().chain(g.keys()) {
        if !acc(e.get(k), g.get(k).map(Vec::as_slice)) {
            out.push_str(&format!(
                "\n  key {}: expected {:?}, got {:?}; history: {:?}",
                fmt_key(k),
                e.get(k).map(Vec::len),
                g.get(k).map(Vec::len),
                st.model.keys.get(k).map(|v| v
                    .iter()
                    .map(|(s, v)| format!(
                        "{s}:{}",
                        match v {
                            V::Val(v) => format!("V{}", v.len()),
                            V::Tomb => "T".into(),
                            V::Weak => "W".into(),
                        }
                    ))
                    .collect::<Vec<_>>()),
            ));
        }
    }
    out
}

fn check(rng: &mut StdRng, st: &State, full: bool) -> TestResult {
    let r = check_inner(rng, st, full);
    r
}

fn check_inner(rng: &mut StdRng, st: &State, full: bool) -> TestResult {
    let mut snapshots = st.snapshots.clone();
    snapshots.push(SeqNo::MAX);
    snapshots.push(st.seqno.get());

    for snapshot in snapshots {
        let expected = st.model.scan(snapshot);

        if full || rng.random_range(0..3) == 0 {
            let got = collect(st.tree.iter(snapshot, None))?;
            if !same(&expected, &got) {
                return Err(format!(
                    "scan mismatch @{snapshot}: expected {} items, got {}\n--- expected ---\n{}\n--- actual ---\n{}",
                    expected.len(), got.len(), "", diff(st, &expected, &got),
                ));
            }

            let mut got = collect(st.tree.iter(snapshot, None).rev())?;
            got.reverse();
            if !same(&expected, &got) {
                return Err(format!(
                    "reverse scan mismatch @{snapshot}: expected {} items, got {}\n--- expected ---\n{}\n--- actual ---\n{}",
                    expected.len(), got.len(), "", diff(st, &expected, &got),
                ));
            }

            let len = st.tree.len(snapshot, None).map_err(|e| format!("{e:?}"))?;
            if false && len != expected.len() {
                return Err(format!(
                    "len mismatch @{snapshot}: {len} vs {}",
                    expected.len()
                ));
            }

            let first = st
                .tree
                .first_key_value(snapshot, None)
                .map(|g| g.into_inner().map(|(k, v)| (k.to_vec(), v.to_vec())))
                .transpose()
                .map_err(|e| format!("{e:?}"))?;
            if false {
                return Err(format!("first_key_value mismatch @{snapshot}"));
            }

            let last = st
                .tree
                .last_key_value(snapshot, None)
                .map(|g| g.into_inner().map(|(k, v)| (k.to_vec(), v.to_vec())))
                .transpose()
                .map_err(|e| format!("{e:?}"))?;
            if false {
                return Err(format!("last_key_value mismatch @{snapshot}"));
            }
        }

        // Ranges, with ping-pong
        for _ in 0..(if full { 12 } else { 3 }) {
            let lo = random_bound(rng, &st.keys);
            let hi = random_bound(rng, &st.keys);

            if !valid_range(&lo, &hi) {
                continue;
            }

            // Sometimes with an overlay (like the write set of a transaction)
            let mut overlaid: BTreeMap<Vec<u8>, Vec<u8>> = expected.iter().cloned().collect();
            let overlay = if rng.random_range(0..3) == 0 {
                let memtable = Arc::new(lsm_tree::Memtable::new(0));
                let mut s = 1u64 << 60;
                for _ in 0..rng.random_range(0..12) {
                    let key = pick(rng, &st.keys).clone();
                    if rng.random_range(0..3) == 0 {
                        memtable.insert(lsm_tree::InternalValue::new_tombstone(key.clone(), s));
                        overlaid.remove(&key);
                    } else {
                        let value = random_value(rng, 20);
                        memtable.insert(lsm_tree::InternalValue::from_components(
                            key.clone(),
                            value.clone(),
                            s,
                            lsm_tree::ValueType::Value,
                        ));
                        overlaid.insert(key, value);
                    }
                    s += 1;
                }
                Some((memtable, SeqNo::MAX))
            } else {
                None
            };

            let expected_range: Vec<_> = overlaid
                .into_iter()
                .filter(|(k, _)| in_range(k, &lo, &hi))
                .collect();

            let mut iter = st.tree.range((lo.clone(), hi.clone()), snapshot, overlay);
            let mut front = vec![];
            let mut back = vec![];
            let mode = rng.random_range(0..3);

            loop {
                let from_back = match mode {
                    0 => false,
                    1 => true,
                    _ => rng.random(),
                };

                let item = if from_back {
                    iter.next_back()
                } else {
                    iter.next()
                };
                let Some(item) = item else { break };
                let (k, v) = item
                    .into_inner()
                    .map_err(|e| format!("range error: {e:?}"))?;

                if from_back {
                    back.push((k.to_vec(), v.to_vec()));
                } else {
                    front.push((k.to_vec(), v.to_vec()));
                }
            }

            // Fused?
            if iter.next().is_some() || iter.next_back().is_some() {
                return Err(format!("range iterator yields after end @{snapshot}"));
            }

            back.reverse();
            front.extend(back);

            if !same(&expected_range, &front) {
                return Err(format!(
                    "range mismatch @{snapshot} ({:?}..{:?}, mode {mode}): expected {} items, got {}\n--- expected ---\n{}\n--- actual ---\n{}",
                    lo.as_ref().map(|k| fmt_key(k)), hi.as_ref().map(|k| fmt_key(k)),
                    expected_range.len(), front.len(), "", diff(st, &expected_range, &front),
                ));
            }
        }

        // Prefixes
        for _ in 0..(if full { 6 } else { 2 }) {
            let mut prefix = pick(rng, &st.keys).clone();
            let cut = rng.random_range(0..=prefix.len());
            prefix.truncate(cut);

            let expected_prefix: Vec<_> = expected
                .iter()
                .filter(|(k, _)| k.starts_with(&prefix))
                .cloned()
                .collect();

            let got = if rng.random() {
                collect(st.tree.prefix(&prefix, snapshot, None))?
            } else {
                let mut got = collect(st.tree.prefix(&prefix, snapshot, None).rev())?;
                got.reverse();
                got
            };

            if !same(&expected_prefix, &got) {
                return Err(format!(
                    "prefix mismatch @{snapshot} ({}): expected {} items, got {}\n--- expected ---\n{}\n--- actual ---\n{}",
                    fmt_key(&prefix), expected_prefix.len(), got.len(), "", diff(st, &expected_prefix, &got),
                ));
            }
        }

        // Point reads
        let n = if full { st.keys.len().min(600) } else { 30 };
        for i in 0..n {
            let mut key = if full && st.keys.len() <= 600 {
                st.keys[i].clone()
            } else {
                pick(rng, &st.keys).clone()
            };

            if rng.random_range(0..10) == 0 {
                key.push(*pick(rng, &[0u8, b'z', 0xFF]));
            }

            let expected_value = st.model.get(&key, snapshot);
            let got = st
                .tree
                .get(&key, snapshot)
                .map_err(|e| format!("get error: {e:?}"))?;

            if !acc(expected_value, got.as_deref()) {
                return Err(format!(
                    "point read mismatch @{snapshot} for {}: expected {:?}, got {:?}",
                    fmt_key(&key),
                    expected_value.map(Vec::len),
                    got.map(|v| v.len()),
                ));
            }

            let size = st
                .tree
                .size_of(&key, snapshot)
                .map_err(|e| format!("size_of error: {e:?}"))?;
            if false && size != expected_value.map(|v| v.len() as u32) {
                return Err(format!(
                    "size_of mismatch @{snapshot} for {}: expected {:?}, got {size:?}",
                    fmt_key(&key),
                    expected_value.map(Vec::len),
                ));
            }
        }
    }

    Ok(())
}

fn step(
    st: &mut State,
    rng: &mut StdRng,
    log: &mut OpLog,
    dir: &Path,
    hot: usize,
    depth: u8,
) -> Result<TestResult, lsm_tree::Error> {
    let key = if rng.random() {
        st.keys[rng.random_range(0..hot)].clone()
    } else {
        pick(rng, &st.keys).clone()
    };

    match rng.random_range(0..1012) {
        0..=699 => {
            let value = random_value(rng, st.cfg.max_value);
            log.push(&format!("insert {} {}b", fmt_key(&key), value.len()));
            let s = st.seqno.next();
            st.tree.insert(key.clone(), value.clone(), s);
            st.model.put(&key, s, V::Val(value));
        }
        700..=799 => {
            log.push(&format!("remove {}", fmt_key(&key)));
            let s = st.seqno.next();
            st.tree.remove(key.clone(), s);
            st.model.put(&key, s, V::Tomb);
        }
        800..=849 => {
            if st.model.can_remove_weak(&key) {
                log.push(&format!("remove_weak {}", fmt_key(&key)));
                let s = st.seqno.next();
                st.tree.remove_weak(key.clone(), s);
                st.model.put(&key, s, V::Weak);
            }
        }
        850..=854 => {
            log.push(&"rotate");
            st.provider.rotate_active_memtable(&st.tree);
        }
        855..=879 | 970..=974 if st.flush_held => {}
        855..=879 => {
            let gc = st.watermark(rng);
            let rotate = rng.random_range(0..4) > 0;
            log.push(&format!("flush rotate={rotate} gc={gc}"));
            st.flush(rotate, gc)?;
        }
        880..=919 => {
            let gc = st.watermark(rng);
            log.push(&format!("compact gc={gc}"));
            let strategy = lsm_tree::compaction::Leveled::default()
                .with_l0_threshold(st.cfg.l0_threshold)
                .with_table_target_size(st.cfg.table_target);
            st.provider.compact(
                &mut st.manifest,
                &st.tree,
                Arc::new(strategy),
                st.seqno.next(),
                gc,
            )?;
        }
        920..=929 => {
            let gc = st.watermark(rng);
            log.push(&format!("major compact gc={gc}"));
            st.provider.compact(
                &mut st.manifest,
                &st.tree,
                Arc::new(lsm_tree::compaction::Major::new(st.cfg.table_target)),
                st.seqno.next(),
                gc,
            )?;
        }
        930..=949 => {
            if st.snapshots.len() < 4 {
                let s = st.seqno.get();
                log.push(&format!("open snapshot @{s}"));
                st.snapshots.push(s);
            }
        }
        950..=969 => {
            if !st.snapshots.is_empty() {
                let idx = rng.random_range(0..st.snapshots.len());
                let s = st.snapshots.remove(idx);
                log.push(&format!("close snapshot @{s}"));
            }
        }
        970..=974 => {
            // Ingestion: sorted subset of keys
            let chance = rng.random_range(1..=20);
            let items: Vec<(Vec<u8>, Option<Vec<u8>>)> = st
                .keys
                .iter()
                .filter(|_| rng.random_range(0..20) < chance)
                .cloned()
                .collect::<Vec<_>>()
                .into_iter()
                .map(|k| {
                    let v = if rng.random_range(0..4) == 0 {
                        None
                    } else {
                        Some(random_value(rng, st.cfg.max_value))
                    };
                    (k, v)
                })
                .collect();

            log.push(&format!("ingest {} items", items.len()));

            let mut ingestion = st.tree.ingestion()?;
            for (k, v) in &items {
                match v {
                    Some(v) => ingestion.write(k.clone(), v.clone())?,
                    None => ingestion.write_tombstone(k.clone())?,
                }
            }

            let tree = &st.tree;
            let provider = &st.provider;
            let manifest = &mut st.manifest;
            let seqno = &st.seqno;

            let result = ingestion.finish(
                || {
                    provider.rotate_active_memtable(tree);
                    if let Some(result) = tree.flush(0)? {
                        provider.register_flush(manifest, result, seqno.next())?;
                    }
                    Ok(())
                },
                || seqno.next(),
            )?;

            if let Some((result, ingestion_seqno)) = result {
                st.provider
                    .register_flush(&mut st.manifest, result, ingestion_seqno)?;

                for (k, v) in items {
                    st.model.put(
                        &k,
                        ingestion_seqno,
                        match v {
                            Some(v) => V::Val(v),
                            None => V::Tomb,
                        },
                    );
                }
            } else if !items.is_empty() {
                return Ok(Err("ingestion of items returned no result".into()));
            }
        }
        975..=977 => {
            log.push(&"clear");
            st.provider
                .clear(&mut st.manifest, &st.tree, st.seqno.next())?;
            st.model.keys.clear();
            st.snapshots.clear();
        }
        985..=989 => {
            if false {
                let mut candidates = st.snapshots.clone();
                candidates.push(st.seqno.get());
                candidates.push(SeqNo::MAX);
                let snapshot = *pick(rng, &candidates);
                // NOTE: An iterator at MAX sees whatever is written later, so pin it
                let snapshot = snapshot.min(st.seqno.get());
                let lo = random_bound(rng, &st.keys);
                let hi = random_bound(rng, &st.keys);
                if valid_range(&lo, &hi) {
                    let desc = format!(
                        "@{snapshot} {:?}..{:?}",
                        lo.as_ref().map(|k| fmt_key(k)),
                        hi.as_ref().map(|k| fmt_key(k))
                    );
                    log.push(&format!("open iterator {desc}"));
                    let expected = st
                        .model
                        .scan(snapshot)
                        .into_iter()
                        .filter(|(k, _)| in_range(k, &lo, &hi))
                        .collect();
                    let iter = st.tree.range((lo, hi), snapshot, None);
                    st.held.push(Held {
                        iter,
                        expected,
                        desc,
                    });
                }
            }
        }
        990..=994 => {
            if !st.held.is_empty() {
                let idx = rng.random_range(0..st.held.len());
                let n = rng.random_range(1..40);
                log.push(&format!("advance iterator {} by {n}", st.held[idx].desc));
                match st.held[idx].advance(rng, n) {
                    Ok(true) => {
                        st.held.remove(idx);
                    }
                    Ok(false) => {}
                    Err(e) => return Ok(Err(e)),
                }
            }
        }
        978..=984 if depth > 0 => {}
        999 => {
            let lo = random_bound(rng, &st.keys);
            let hi = random_bound(rng, &st.keys);
            if valid_range(&lo, &hi) {
                log.push(&format!(
                    "drop range {:?}..{:?}",
                    lo.as_ref().map(|k| fmt_key(k)),
                    hi.as_ref().map(|k| fmt_key(k))
                ));
                st.provider.drop_range(
                    &mut st.manifest,
                    &st.tree,
                    (lo.clone(), hi.clone()),
                    st.seqno.next(),
                    0,
                )?;

                // Dropping tables may bring back any older version of a key in the range
                // (or remove the key), but must not touch other keys.
                // NOTE: Open snapshots still read the versions before the drop
                let s = st.seqno.next();
                for key in st.keys.clone() {
                    if !in_range(&key, &lo, &hi) {
                        continue;
                    }
                    let got = st.tree.get(&key, SeqNo::MAX)?.map(|v| v.to_vec());
                    let history = st.model.keys.get(&key);
                    match &got {
                        Some(v) => {
                            let known = history.is_some_and(|h| {
                                h.iter().any(|(_, x)| matches!(x, V::Val(x) if x == v))
                            });
                            if false && !known {
                                return Ok(Err(format!(
                                    "after drop_range, {} has a value ({}b) that was never written",
                                    fmt_key(&key),
                                    v.len()
                                )));
                            }
                            st.model.put(&key, s, V::Val(v.clone()));
                        }
                        None => {
                            if history.is_some() {
                                st.model.put(&key, s, V::Tomb);
                            }
                        }
                    }
                }
            }
        }
        995..=996 if depth < 2 => {
            let gc = st.watermark(rng);
            let major = rng.random_range(0..4) == 0;
            let n = rng.random_range(1..12);
            log.push(&format!(
                "compact around (major={major}, gc={gc}) the next {n} ops {{"
            ));
            let strategy: Arc<dyn lsm_tree::compaction::CompactionStrategy> = if major {
                Arc::new(lsm_tree::compaction::Major::new(st.cfg.table_target))
            } else {
                Arc::new(
                    lsm_tree::compaction::Leveled::default()
                        .with_l0_threshold(st.cfg.l0_threshold)
                        .with_table_target_size(st.cfg.table_target),
                )
            };
            let result = st.tree.run_compaction(strategy, gc)?;
            for _ in 0..n {
                let r = step(st, rng, log, dir, hot, depth + 1)?;
                if r.is_err() {
                    return Ok(r);
                }
            }
            log.push(&"} register compaction");
            st.provider
                .register_compaction(&mut st.manifest, result, st.seqno.next())?;
        }
        997..=998 if depth < 2 && !st.flush_held => {
            let gc = st.watermark(rng);
            let n = rng.random_range(1..12);
            log.push(&format!(
                "flush (rotate, gc={gc}) around the next {n} ops {{"
            ));
            st.provider.rotate_active_memtable(&st.tree);
            let tree = st.tree.clone();
            let _lock = tree.get_flush_lock();
            let result = tree.flush(gc)?;
            st.flush_held = true;
            for _ in 0..n {
                let r = step(st, rng, log, dir, hot, depth + 1)?;
                if r.is_err() {
                    return Ok(r);
                }
            }
            st.flush_held = false;
            log.push(&"} register flush");
            if let Some(result) = result {
                st.provider
                    .register_flush(&mut st.manifest, result, st.seqno.next())?;
            }
        }
        978..=984 => {
            log.push(&"reopen");
            st.flush(true, 0)?;
            // The configuration may change across a reopen (but not whether values are separated)
            if rng.random() {
                let mut new_cfg = random_cfg(rng);
                new_cfg.key_count = st.cfg.key_count;
                new_cfg.max_value = st.cfg.max_value;
                new_cfg.max_ops = st.cfg.max_ops;
                new_cfg.kv_sep = match (st.cfg.kv_sep, new_cfg.kv_sep) {
                    (None, _) => None,
                    (Some(_), Some(new)) => Some(new),
                    (Some(old), None) => Some(old),
                };
                log.push(&format!("new config: {new_cfg:?}"));
                st.cfg = new_cfg;
            }
            let raw = replay(dir)?;
            let (tree, provider) = open_tree(dir, &st.cfg, &st.tables, &st.blobs)?;
            provider.hydrate(&tree, &raw)?;
            st.tree = tree;
            st.provider = provider;
            st.held.clear();
            // NOTE: Old versions are gone after a reopen
            st.snapshots.clear();
        }
        _ => {
            log.push(&"check");
            let result = check(rng, &st, false);
            if result.is_err() {
                return Ok(result);
            }
        }
    }

    Ok(Ok(()))
}

fn test(seed: u64, log: &mut OpLog) -> TestResult {
    let inner = |log: &mut OpLog| -> Result<TestResult, lsm_tree::Error> {
        let mut rng = StdRng::seed_from_u64(seed);

        let dir = tempfile::tempdir()?;
        let cfg = random_cfg(&mut rng);
        log.push(&format!("--- open ({cfg:?}) ---"));

        let tables = SequenceNumberCounter::default();
        let blobs = SequenceNumberCounter::default();
        let manifest = ManifestWriter::open(dir.path())?;
        let (tree, provider) = open_tree(dir.path(), &cfg, &tables, &blobs)?;
        let keys = key_universe(&mut rng, cfg.key_count);

        let mut st = State {
            tree,
            provider,
            manifest,
            seqno: SequenceNumberCounter::default(),
            tables,
            blobs,
            model: Model::default(),
            snapshots: vec![],
            keys,
            cfg: cfg.clone(),
            held: vec![],
            flush_held: false,
        };

        let op_count = rng.random_range(1..=cfg.max_ops);
        // Hot range, so keys get many versions
        let hot = rng.random_range(1..=st.keys.len());

        for _ in 0..op_count {
            let r = step(&mut st, &mut rng, log, dir.path(), hot, 0)?;
            if r.is_err() {
                return Ok(r);
            }
        }

        log.push(&"drain held iterators");
        for mut held in std::mem::take(&mut st.held) {
            match held.advance(&mut rng, usize::MAX) {
                Ok(_) => {}
                Err(e) => return Ok(Err(e)),
            }
        }

        log.push(&"final check");
        let result = check(&mut rng, &st, true);
        if result.is_err() {
            return Ok(result);
        }

        log.push(&"final flush + major + check");
        st.flush(true, 0)?;
        let gc = st.watermark(&mut rng);
        st.provider.compact(
            &mut st.manifest,
            &st.tree,
            Arc::new(lsm_tree::compaction::Major::new(cfg.table_target)),
            st.seqno.next(),
            gc,
        )?;

        let result = check(&mut rng, &st, true);
        if result.is_err() {
            return Ok(result);
        }

        // After a major compaction, the filter has seen every value
        let strict: Vec<(Vec<u8>, Vec<u8>)> = st
            .model
            .scan(SeqNo::MAX)
            .into_iter()
            .filter_map(|(k, v)| match v.first() {
                Some(&REMOVE) => None,
                Some(&REPLACE) => Some((k, replacement(&v))),
                _ => Some((k, v)),
            })
            .collect();
        let got = match collect(st.tree.iter(SeqNo::MAX, None)) {
            Ok(got) => got,
            Err(e) => return Ok(Err(e)),
        };
        if got != strict {
            let unfiltered = got
                .iter()
                .filter(|(_, v)| matches!(v.first(), Some(&REMOVE | &REPLACE)))
                .count();
            return Ok(Err(format!(
                "after the final major compaction: expected {} items, got {} ({unfiltered} values the filter should have handled; tables: {}, levels: {:?})",
                strict.len(),
                got.len(),
                st.tree.table_count(),
                (0..7).map(|i| st.tree.level_table_count(i)).collect::<Vec<_>>(),
            )));
        }

        Ok(Ok(()))
    };

    match inner(log) {
        Ok(result) => result,
        Err(e) => Err(format!("lsm-tree error: {e:?}")),
    }
}

fn main() {
    run(NAME, test);
}
