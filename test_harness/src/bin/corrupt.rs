//! Corruption probe (bug hunt, temporary): flips a byte in (or truncates) a table or blob file,
//! then recovers the tree and reads everything. Reads must fail or return the right data.

use lsm_tree::{
    config::BlockSizePolicy, AbstractTree, Config, Guard, IoSuperVersionSetProvider,
    KvSeparationOptions, SeqNo, SequenceNumberCounter,
};
use lsm_tree_test_harness::manifest::{replay, ManifestWriter};
use rand::{rngs::StdRng, RngExt, SeedableRng};
use std::{path::Path, sync::Arc};

fn open(
    dir: &Path,
    kv: bool,
    lz4: bool,
) -> lsm_tree::Result<(lsm_tree::AnyTree, Arc<IoSuperVersionSetProvider>)> {
    let provider = Arc::new(IoSuperVersionSetProvider::new());
    let c = if lz4 {
        lsm_tree::CompressionType::Lz4
    } else {
        lsm_tree::CompressionType::None
    };
    let tree = Config::new(dir, provider.clone())
        .data_block_size_policy(BlockSizePolicy::all(512))
        .data_block_compression_policy(lsm_tree::config::CompressionPolicy::all(c))
        .index_block_compression_policy(lsm_tree::config::CompressionPolicy::all(c))
        .use_cache(Arc::new(lsm_tree::Cache::with_capacity_bytes(0)))
        .with_kv_separation(kv.then(|| {
            KvSeparationOptions::default()
                .separation_threshold(20)
                .compression(c)
        }))
        .open()?;
    Ok((tree, provider))
}

fn copy_dir_all(src: &Path, dst: &Path) {
    std::fs::create_dir_all(dst).unwrap();
    for e in std::fs::read_dir(src).unwrap() {
        let e = e.unwrap();
        let t = dst.join(e.file_name());
        if e.file_type().unwrap().is_dir() {
            copy_dir_all(&e.path(), &t)
        } else {
            std::fs::copy(e.path(), t).unwrap();
        }
    }
}

fn main() {
    let seed: u64 = std::env::args()
        .nth(1)
        .and_then(|s| s.parse().ok())
        .unwrap_or(1);
    let trials: usize = std::env::args()
        .nth(2)
        .and_then(|s| s.parse().ok())
        .unwrap_or(500);
    let mut rng = StdRng::seed_from_u64(seed);
    let kv = seed % 2 == 0;
    let lz4 = seed % 4 >= 2;

    let dir = tempfile::tempdir().unwrap();
    let seqno = SequenceNumberCounter::default();
    let expected: Vec<(Vec<u8>, Vec<u8>)> = {
        let mut manifest = ManifestWriter::open(dir.path()).unwrap();
        let (tree, provider) = open(dir.path(), kv, lz4).unwrap();
        for round in 0..5u32 {
            for i in 0..300u32 {
                let k = format!("key{:05}", (i * 13 + round * 7) % 600);
                let len = if i % 3 == 0 { 100 } else { 8 };
                tree.insert(k, vec![(i + round) as u8; len], seqno.next());
            }
            provider.rotate_active_memtable(&tree);
            let _l = tree.get_flush_lock();
            if let Some(r) = tree.flush(0).unwrap() {
                provider
                    .register_flush(&mut manifest, r, seqno.next())
                    .unwrap();
            }
            drop(_l);
            if round == 2 {
                provider
                    .compact(
                        &mut manifest,
                        &tree,
                        Arc::new(
                            lsm_tree::compaction::Leveled::default()
                                .with_l0_threshold(2)
                                .with_table_target_size(4_096),
                        ),
                        seqno.next(),
                        0,
                    )
                    .unwrap();
            }
        }
        tree.iter(SeqNo::MAX, None)
            .map(|g| {
                let (k, v) = g.into_inner().unwrap();
                (k.to_vec(), v.to_vec())
            })
            .collect()
    };

    let mut files = vec![];
    for sub in ["tables", "blobs"] {
        if let Ok(rd) = std::fs::read_dir(dir.path().join(sub)) {
            for e in rd {
                let e = e.unwrap();
                if e.file_type().unwrap().is_file() {
                    files.push(format!("{sub}/{}", e.file_name().to_string_lossy()));
                }
            }
        }
    }
    files.sort();
    eprintln!(
        "seed {seed} kv={kv} lz4={lz4}: {} items, {} files",
        expected.len(),
        files.len()
    );

    std::panic::set_hook(Box::new(|_| {}));
    let (mut ok, mut err, mut panics, mut wrong) = (0, 0, 0, 0);

    for trial in 0..trials {
        let copy = tempfile::tempdir().unwrap();
        copy_dir_all(dir.path(), copy.path());
        let file = &files[rng.random_range(0..files.len())];
        let path = copy.path().join(file);
        let mut bytes = std::fs::read(&path).unwrap();
        let desc = match rng.random_range(0..10) {
            0 => {
                let n = rng.random_range(0..bytes.len());
                bytes.truncate(n);
                format!("truncate to {n}")
            }
            1 => {
                let n = rng.random_range(1..64);
                bytes.extend(std::iter::repeat(0u8).take(n));
                format!("append {n} zeros")
            }
            _ => {
                let i = rng.random_range(0..bytes.len());
                let bit = 1u8 << rng.random_range(0..8);
                bytes[i] ^= bit;
                format!("flip byte {i}/{} bit {bit}", bytes.len())
            }
        };
        std::fs::write(&path, &bytes).unwrap();

        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(
            || -> Result<Option<String>, String> {
                let raw = replay(copy.path()).map_err(|e| format!("{e:?}"))?;
                let (tree, provider) = open(copy.path(), kv, lz4).map_err(|e| format!("{e:?}"))?;
                provider
                    .hydrate(&tree, &raw)
                    .map_err(|e| format!("{e:?}"))?;
                let mut got = vec![];
                for g in tree.iter(SeqNo::MAX, None) {
                    let (k, v) = g.into_inner().map_err(|e| format!("{e:?}"))?;
                    got.push((k.to_vec(), v.to_vec()));
                }
                if got != expected {
                    return Ok(Some(format!(
                        "scan returned {} items instead of {}",
                        got.len(),
                        expected.len()
                    )));
                }
                let mut rev = vec![];
                for g in tree.iter(SeqNo::MAX, None).rev() {
                    let (k, v) = g.into_inner().map_err(|e| format!("{e:?}"))?;
                    rev.push((k.to_vec(), v.to_vec()));
                }
                rev.reverse();
                if rev != expected {
                    return Ok(Some("reverse scan differs".into()));
                }
                for (k, v) in &expected {
                    let g = tree.get(k, SeqNo::MAX).map_err(|e| format!("{e:?}"))?;
                    if g.as_deref() != Some(v.as_slice()) {
                        return Ok(Some(format!(
                            "get {} returned {:?}",
                            String::from_utf8_lossy(k),
                            g.map(|v| v.len())
                        )));
                    }
                }
                Ok(None)
            },
        ));

        match result {
            Ok(Ok(None)) => ok += 1,
            Ok(Err(_)) => err += 1,
            Ok(Ok(Some(msg))) => {
                wrong += 1;
                eprintln!("WRONG DATA trial {trial}: {file}: {desc}: {msg}");
            }
            Err(p) => {
                panics += 1;
                let msg = p
                    .downcast_ref::<String>()
                    .cloned()
                    .or(p.downcast_ref::<&str>().map(|s| s.to_string()))
                    .unwrap_or_default();
                eprintln!(
                    "PANIC trial {trial}: {file}: {desc}: {}",
                    &msg[..msg.len().min(200)]
                );
            }
        }
    }

    eprintln!("seed {seed}: ok (not noticed, right data) {ok}, error {err}, panic {panics}, wrong data {wrong}");
}
