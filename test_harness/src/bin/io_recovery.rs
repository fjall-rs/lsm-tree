//! IO provider recovery harness
//!
//! Runs random operations on a tree that persists its version edits through an
//! `IoSuperVersionSetProvider`. After every operation that may change the version or
//! the manifest, a second tree is recovered from the manifest (while the original is still open).
//!
//! Then both trees must match: the version layout (levels, runs, tables, blob files),
//! blob fragmentation statistics, watermarks and (if nothing is left in memtables) all reads.

use lsm_tree::{AbstractTree, SequenceNumberCounter};
use lsm_tree_test_harness::{
    compare::{compare_reads, compare_versions, layout},
    manifest::read_edits,
    ops::{apply, random_op, recover_tree, Db, Op},
    r#gen::{random_tree_config, MAX_OPS},
    run, OpLog, TestResult,
};
use rand::{rngs::StdRng, RngExt, SeedableRng};
use std::path::Path;

const NAME: &str = "io_recovery";

/// Recovers a second tree from the manifest, and compares it to the live one.
fn check(folder: &Path, db: &Db) -> Result<TestResult, lsm_tree::Error> {
    let (recovered, _provider) = recover_tree(folder, &db.config, &db.id_counters)?;

    let mut result = compare_versions(&db.tree, &recovered);

    if result.is_ok() && db.is_flushed() {
        result = compare_reads(&db.tree, &recovered);
    }

    // NOTE: Set `HARNESS_DUMP=1` to print the version layout of both trees, and the manifest on failure
    if result.is_err() && std::env::var_os("HARNESS_DUMP").is_some() {
        eprintln!("=== original ===\n{}", layout(&db.tree.current_version()));
        eprintln!(
            "=== recovered ===\n{}",
            layout(&recovered.current_version())
        );
        eprintln!("=== manifest ===");

        for edit in read_edits(folder)? {
            eprintln!("{edit:?}");
        }
    }

    Ok(result)
}

fn test(seed: u64, log: &mut OpLog) -> TestResult {
    let inner = |log: &mut OpLog| -> Result<TestResult, lsm_tree::Error> {
        let mut rng = StdRng::seed_from_u64(seed);

        let dir = tempfile::tempdir()?;
        let seqno = SequenceNumberCounter::default();

        let config = random_tree_config(&mut rng);
        log.push(&format!("--- open ({config:?}) ---"));
        let mut db = Db::create(dir.path(), config)?;

        let op_count = rng.random_range(1..=MAX_OPS);

        for _ in 0..op_count {
            let op = random_op(&mut rng);
            log.push(&op);

            // NOTE: These ops change neither the version nor the manifest
            let is_memtable_op = matches!(
                op,
                Op::Insert { .. }
                    | Op::Remove { .. }
                    | Op::RemoveWeak { .. }
                    | Op::Rotate
                    | Op::FailNextPersist
            );

            apply(dir.path(), &mut db, &seqno, op)?;

            if !is_memtable_op {
                let result = check(dir.path(), &db)?;

                if result.is_err() {
                    return Ok(result);
                }
            }
        }

        // Flush everything, so all reads can be compared
        let op = Op::Flush {
            rotate: true,
            gc: false,
        };
        log.push(&op);
        apply(dir.path(), &mut db, &seqno, op)?;

        check(dir.path(), &db)
    };

    match inner(log) {
        Ok(result) => result,
        Err(e) => Err(format!("lsm-tree error: {e:?}")),
    }
}

fn main() {
    run(NAME, test);
}
