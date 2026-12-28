//! Concurrent stress test (bug hunt, temporary; not deterministic)
//!
//! One writer, one flush thread, one compaction thread and several snapshot readers,
//! which compare what they read against an MVCC model.

use lsm_tree::{
    config::BlockSizePolicy, AbstractTree, AnyTree, Config, Guard, IoSuperVersionSetProvider,
    KvSeparationOptions, SeqNo, SequenceNumberCounter,
};
use lsm_tree_test_harness::manifest::ManifestWriter;
use rand::{rngs::StdRng, RngExt, SeedableRng};
use std::{
    collections::BTreeMap,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
    time::{Duration, Instant},
};

#[derive(Default)]
struct Shared {
    model: BTreeMap<Vec<u8>, Vec<(SeqNo, Option<Vec<u8>>)>>,
    snapshots: Vec<SeqNo>,
}

impl Shared {
    fn scan(&self, snapshot: SeqNo) -> Vec<(Vec<u8>, Vec<u8>)> {
        self.model
            .iter()
            .filter_map(
                |(k, versions)| match versions.iter().rev().find(|(s, _)| *s < snapshot) {
                    Some((_, Some(v))) => Some((k.clone(), v.clone())),
                    _ => None,
                },
            )
            .collect()
    }
}

fn key(i: u32) -> Vec<u8> {
    format!("key{i:05}").into_bytes()
}

fn fail(msg: String) -> ! {
    eprintln!("STRESS FAILURE: {msg}");
    std::process::exit(1);
}

fn main() {
    let seed: u64 = std::env::args()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or_else(rand::random);
    let secs: u64 = std::env::args()
        .nth(2)
        .and_then(|s| s.parse().ok())
        .unwrap_or(20);
    eprintln!("seed {seed}, {secs}s");

    let mut rng = StdRng::seed_from_u64(seed);
    let dir = tempfile::tempdir().unwrap();
    let provider = Arc::new(IoSuperVersionSetProvider::new());
    let kv_sep = rng.random_range(0..2) == 0;
    let key_count: u32 = *[50u32, 500, 5_000].get(rng.random_range(0..3)).unwrap();
    let table_target: u64 = *[1_024u64, 8_192, 65_536]
        .get(rng.random_range(0..3))
        .unwrap();
    eprintln!("kv_sep={kv_sep} key_count={key_count} table_target={table_target}");

    let tree: AnyTree = Config::new(dir.path(), provider.clone())
        .data_block_size_policy(BlockSizePolicy::all(256))
        .with_kv_separation(kv_sep.then(|| {
            KvSeparationOptions::default()
                .separation_threshold(16)
                .staleness_threshold(0.1)
                .age_cutoff(1.0)
                .file_target_size(4_096)
        }))
        .open()
        .unwrap();

    let manifest = Arc::new(Mutex::new(ManifestWriter::open(dir.path()).unwrap()));
    let seqno = SequenceNumberCounter::default();
    let shared = Arc::new(Mutex::new(Shared::default()));
    let stop = Arc::new(AtomicBool::new(false));

    let watermark = {
        let shared = shared.clone();
        let seqno = seqno.clone();
        move || {
            let shared = shared.lock().unwrap();
            match shared.snapshots.iter().min() {
                Some(s) => s.saturating_sub(1),
                None => seqno.get().saturating_sub(1),
            }
        }
    };

    let mut threads = vec![];

    // Writer
    {
        let (tree, seqno, shared, stop) =
            (tree.clone(), seqno.clone(), shared.clone(), stop.clone());
        let mut rng = StdRng::seed_from_u64(seed ^ 1);
        threads.push(std::thread::spawn(move || {
            while !stop.load(Ordering::Relaxed) {
                let k = key(rng.random_range(0..key_count));
                let mut shared = shared.lock().unwrap();
                let s = seqno.next();
                if rng.random_range(0..5) == 0 {
                    tree.remove(k.clone(), s);
                    shared.model.entry(k).or_default().push((s, None));
                } else {
                    let len = if rng.random_range(0..4) == 0 {
                        rng.random_range(0..200)
                    } else {
                        rng.random_range(0..12)
                    };
                    let b: u8 = rng.random();
                    let v: Vec<u8> = (0..len).map(|i| b.wrapping_add(i as u8)).collect();
                    tree.insert(k.clone(), v.clone(), s);
                    shared.model.entry(k).or_default().push((s, Some(v)));
                }
                drop(shared);
                if rng.random_range(0..50) == 0 {
                    std::thread::sleep(Duration::from_micros(rng.random_range(0..300)));
                }
            }
        }));
    }

    // Flusher
    {
        let (tree, seqno, provider, manifest, stop, watermark) = (
            tree.clone(),
            seqno.clone(),
            provider.clone(),
            manifest.clone(),
            stop.clone(),
            watermark.clone(),
        );
        let mut rng = StdRng::seed_from_u64(seed ^ 2);
        threads.push(std::thread::spawn(move || {
            while !stop.load(Ordering::Relaxed) {
                std::thread::sleep(Duration::from_micros(rng.random_range(0..30_000)));
                provider.rotate_active_memtable(&tree);
                if rng.random_range(0..3) == 0 {
                    continue;
                }
                let gc = watermark();
                let _lock = tree.get_flush_lock();
                if let Some(result) = tree.flush(gc).unwrap() {
                    let mut manifest = manifest.lock().unwrap();
                    provider
                        .register_flush(&mut *manifest, result, seqno.next())
                        .unwrap();
                }
            }
        }));
    }

    // Compactors
    for c in 0..2u64 {
        let (tree, seqno, provider, manifest, stop, watermark) = (
            tree.clone(),
            seqno.clone(),
            provider.clone(),
            manifest.clone(),
            stop.clone(),
            watermark.clone(),
        );
        let mut rng = StdRng::seed_from_u64(seed ^ (3 + c * 100));
        threads.push(std::thread::spawn(move || {
            while !stop.load(Ordering::Relaxed) {
                std::thread::sleep(Duration::from_micros(rng.random_range(0..2_000)));
                let strategy: Arc<dyn lsm_tree::compaction::CompactionStrategy> =
                    if rng.random_range(0..20) == 0 {
                        Arc::new(lsm_tree::compaction::Major::new(table_target))
                    } else {
                        Arc::new(
                            lsm_tree::compaction::Leveled::default()
                                .with_l0_threshold(2)
                                .with_table_target_size(table_target),
                        )
                    };
                let gc = watermark();
                let result = tree.run_compaction(strategy, gc).unwrap();
                let mut manifest = manifest.lock().unwrap();
                provider
                    .register_compaction(&mut *manifest, result, seqno.next())
                    .unwrap();
            }
        }));
    }

    // Ingestion and clear
    {
        let (tree, seqno, provider, manifest, stop, shared) = (
            tree.clone(),
            seqno.clone(),
            provider.clone(),
            manifest.clone(),
            stop.clone(),
            shared.clone(),
        );
        let with_clear = seed % 2 == 0;
        let mut rng = StdRng::seed_from_u64(seed ^ 4);
        threads.push(std::thread::spawn(move || {
            while !stop.load(Ordering::Relaxed) {
                std::thread::sleep(Duration::from_millis(rng.random_range(0..400)));

                // NOTE: No writes while the lock is held
                let mut shared = shared.lock().unwrap();

                if with_clear && rng.random_range(0..4) == 0 {
                    let mut manifest = manifest.lock().unwrap();
                    provider.clear(&mut *manifest, &tree, seqno.next()).unwrap();
                    shared.model.clear();
                    continue;
                }

                let chance = rng.random_range(1..=10);
                let items: Vec<(Vec<u8>, Option<Vec<u8>>)> = (0..key_count)
                    .filter_map(|i| {
                        if rng.random_range(0..10) >= chance {
                            return None;
                        }
                        let v = if rng.random_range(0..4) != 0 {
                            let len = rng.random_range(0..40);
                            Some(vec![0xEE; len])
                        } else {
                            None
                        };
                        Some((key(i), v))
                    })
                    .collect();

                let mut ingestion = tree.ingestion().unwrap();
                for (k, v) in &items {
                    match v {
                        Some(v) => ingestion.write(k.clone(), v.clone()).unwrap(),
                        None => ingestion.write_tombstone(k.clone()).unwrap(),
                    }
                }

                let result = ingestion
                    .finish(
                        || {
                            provider.rotate_active_memtable(&tree);
                            if let Some(result) = tree.flush(0)? {
                                let mut manifest = manifest.lock().unwrap();
                                provider
                                    .register_flush(&mut *manifest, result, seqno.next())
                                    .map_err(|e| lsm_tree::Error::from(e))?;
                            }
                            Ok(())
                        },
                        || seqno.next(),
                    )
                    .unwrap();

                if let Some((result, s)) = result {
                    let mut manifest = manifest.lock().unwrap();
                    provider.register_flush(&mut *manifest, result, s).unwrap();
                    for (k, v) in items {
                        shared.model.entry(k).or_default().push((s, v));
                    }
                }
            }
        }));
    }

    // Readers
    for r in 0..4u64 {
        let (tree, seqno, shared, stop) =
            (tree.clone(), seqno.clone(), shared.clone(), stop.clone());
        let mut rng = StdRng::seed_from_u64(seed ^ (10 + r));
        threads.push(std::thread::spawn(move || {
            let mut checks = 0u64;
            while !stop.load(Ordering::Relaxed) {
                let (snapshot, expected) = {
                    let mut shared = shared.lock().unwrap();
                    let s = seqno.get();
                    shared.snapshots.push(s);
                    (s, shared.scan(s))
                };

                // Sometimes hold the snapshot for a while
                if rng.random_range(0..3) == 0 {
                    std::thread::sleep(Duration::from_millis(rng.random_range(0..30)));
                }

                for round in 0..rng.random_range(1..4) {
                    let collect = |iter: Box<dyn DoubleEndedIterator<Item = lsm_tree::IterGuardImpl> + Send>, rev: bool| {
                        let mut items: Vec<(Vec<u8>, Vec<u8>)> = if rev {
                            iter.rev().map(|g| g.into_inner().map(|(k, v)| (k.to_vec(), v.to_vec())).unwrap()).collect()
                        } else {
                            iter.map(|g| g.into_inner().map(|(k, v)| (k.to_vec(), v.to_vec())).unwrap()).collect()
                        };
                        if rev {
                            items.reverse();
                        }
                        items
                    };

                    let rev: bool = rng.random();
                    let got = collect(tree.iter(snapshot, None), rev);
                    if got != expected {
                        let e: BTreeMap<_, _> = expected.iter().cloned().collect();
                        let g: BTreeMap<_, _> = got.iter().cloned().collect();
                        let mut msg = format!("scan mismatch @{snapshot} (rev={rev}, round={round}): expected {} items, got {}", expected.len(), got.len());
                        let shared = shared.lock().unwrap();
                        for k in e.keys().chain(g.keys()).take(2_000) {
                            if e.get(k) != g.get(k) {
                                msg.push_str(&format!(
                                    "\n  {}: expected {:?}, got {:?}, history {:?}",
                                    String::from_utf8_lossy(k),
                                    e.get(k).map(Vec::len),
                                    g.get(k).map(Vec::len),
                                    shared.model.get(k).map(|v| v.iter().map(|(s, v)| (*s, v.as_ref().map(Vec::len))).collect::<Vec<_>>()),
                                ));
                            }
                        }
                        fail(msg);
                    }

                    for _ in 0..50 {
                        let k = key(rng.random_range(0..key_count));
                        let got = tree.get(&k, snapshot).unwrap();
                        let exp = expected.binary_search_by(|(ek, _)| ek.cmp(&k)).ok().map(|i| &expected[i].1);
                        if got.as_deref() != exp.map(Vec::as_slice) {
                            fail(format!(
                                "point read mismatch @{snapshot} for {}: expected {:?}, got {:?}",
                                String::from_utf8_lossy(&k),
                                exp.map(Vec::len),
                                got.map(|v| v.len())
                            ));
                        }
                    }
                    checks += 1;
                }

                let mut shared = shared.lock().unwrap();
                let idx = shared.snapshots.iter().position(|s| *s == snapshot).unwrap();
                shared.snapshots.remove(idx);
            }
            eprintln!("reader {r}: {checks} checks");
        }));
    }

    let start = Instant::now();
    while start.elapsed() < Duration::from_secs(secs) {
        std::thread::sleep(Duration::from_millis(50));
        if threads.iter().any(|t| t.is_finished()) {
            fail("a thread died".into());
        }
    }
    stop.store(true, Ordering::Relaxed);
    for t in threads {
        if t.join().is_err() {
            fail("a thread panicked".into());
        }
    }

    eprintln!(
        "OK: seqno {}, tables {}, blob files {}",
        seqno.get(),
        tree.table_count(),
        tree.blob_file_count()
    );
}
