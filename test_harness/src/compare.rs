//! Comparison of two trees (e.g. a live tree, and one recovered from its manifest).

use crate::{r#gen::all_keys, TestResult};
use lsm_tree::{AbstractTree, AnyTree, Guard, SeqNo, Version};

pub type KvList = Vec<(Vec<u8>, Vec<u8>)>;

fn fmt_err(e: impl std::fmt::Debug) -> String {
    format!("lsm-tree error: {e:?}")
}

/// The version's layout (levels, runs, tables, blob files), seqno and flush watermark.
///
/// NOTE: Without the version ID, which is not persisted
pub fn layout(version: &Version) -> String {
    let dump = format!("{version:?}");

    match dump.split_once(" (") {
        Some((_, rest)) => format!("Version ({rest}"),
        None => dump,
    }
}

pub fn scan(tree: &AnyTree, reverse: bool) -> Result<KvList, String> {
    let iter = tree.iter(SeqNo::MAX, None);

    let iter: Box<dyn Iterator<Item = _>> = if reverse {
        Box::new(iter.rev())
    } else {
        Box::new(iter)
    };

    iter.map(|guard| {
        let (k, v) = guard.into_inner().map_err(fmt_err)?;
        Ok((k.to_vec(), v.to_vec()))
    })
    .collect()
}

fn is_sorted(items: &KvList, reverse: bool) -> bool {
    items.windows(2).all(|w| match w {
        [a, b] if reverse => a.0 > b.0,
        [a, b] => a.0 < b.0,
        _ => true,
    })
}

fn fmt_kvs(items: &KvList) -> String {
    items
        .iter()
        .map(|(k, v)| format!("{}={}b", String::from_utf8_lossy(k), v.len()))
        .collect::<Vec<_>>()
        .join(",")
}

/// Compares what is on disk: the version layout, blob file statistics and watermarks.
pub fn compare_versions(expected: &AnyTree, actual: &AnyTree) -> TestResult {
    let expected_version = expected.current_version();
    let actual_version = actual.current_version();

    let expected_layout = layout(&expected_version);
    let actual_layout = layout(&actual_version);

    if expected_layout != actual_layout {
        return Err(format!(
            "version layout mismatch:\n--- expected ---\n{expected_layout}\n--- actual ---\n{actual_layout}",
        ));
    }

    if expected_version.gc_stats() != actual_version.gc_stats() {
        return Err(format!(
            "blob fragmentation mismatch: expected {:?}, got {:?}",
            expected_version.gc_stats(),
            actual_version.gc_stats(),
        ));
    }

    if expected.get_flush_watermark() != actual.get_flush_watermark() {
        return Err(format!(
            "flush watermark mismatch: expected {:?}, got {:?}",
            expected.get_flush_watermark(),
            actual.get_flush_watermark(),
        ));
    }

    if expected.table_count() != actual.table_count()
        || expected.blob_file_count() != actual.blob_file_count()
    {
        return Err(format!(
            "file count mismatch: expected {} tables and {} blob files, got {} and {}",
            expected.table_count(),
            expected.blob_file_count(),
            actual.table_count(),
            actual.blob_file_count(),
        ));
    }

    Ok(())
}

/// Compares what can be read: scans (both directions), length and point reads of every key.
///
/// NOTE: Only makes sense if neither tree has data in memtables the other one does not have
pub fn compare_reads(expected: &AnyTree, actual: &AnyTree) -> TestResult {
    for reverse in [false, true] {
        let expected_items = scan(expected, reverse)?;
        let actual_items = scan(actual, reverse)?;

        if expected_items != actual_items {
            return Err(format!(
                "scan mismatch (reverse={reverse}): expected {} items (sorted: {}), got {} (sorted: {})\n--- expected ---\n{}\n--- actual ---\n{}",
                expected_items.len(),
                is_sorted(&expected_items, reverse),
                actual_items.len(),
                is_sorted(&actual_items, reverse),
                fmt_kvs(&expected_items),
                fmt_kvs(&actual_items),
            ));
        }

        if !is_sorted(&expected_items, reverse) {
            return Err(format!(
                "scan is not in key order (reverse={reverse}): {}",
                fmt_kvs(&expected_items),
            ));
        }
    }

    let expected_len = expected.len(SeqNo::MAX, None).map_err(fmt_err)?;
    let actual_len = actual.len(SeqNo::MAX, None).map_err(fmt_err)?;

    if expected_len != actual_len {
        return Err(format!(
            "len mismatch: expected {expected_len}, got {actual_len}"
        ));
    }

    let scanned = scan(expected, false)?;

    if scanned.len() != expected_len {
        return Err(format!(
            "len ({expected_len}) does not match the scan ({} items)",
            scanned.len(),
        ));
    }

    for key in all_keys() {
        let expected_value = expected.get(&key, SeqNo::MAX).map_err(fmt_err)?;
        let actual_value = actual.get(&key, SeqNo::MAX).map_err(fmt_err)?;

        if expected_value != actual_value {
            return Err(format!(
                "point read mismatch for {:?}: expected {:?}, got {:?}",
                String::from_utf8_lossy(&key),
                expected_value.map(|v| v.len()),
                actual_value.map(|v| v.len()),
            ));
        }

        // A point read must agree with the scan
        let scanned_value = scanned
            .iter()
            .find(|(k, _)| *k == key)
            .map(|(_, v)| v.as_slice());

        if expected_value.as_deref() != scanned_value {
            return Err(format!(
                "point read of {:?} does not match the scan: get={:?}, scan={:?}",
                String::from_utf8_lossy(&key),
                expected_value.map(|v| v.len()),
                scanned_value.map(<[u8]>::len),
            ));
        }
    }

    Ok(())
}
