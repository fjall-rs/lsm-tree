//! Random input generators shared by the harnesses.

use rand::{rngs::StdRng, RngExt};

pub const KEY_SPACE: u32 = 64;
pub const MAX_OPS: usize = 400;

/// Values above this size are separated into blob files (if the tree uses KV separation)
pub const SEPARATION_THRESHOLD: u32 = 128;

pub fn format_key(idx: u32) -> Vec<u8> {
    format!("key{idx:03}").into_bytes()
}

pub fn random_key(rng: &mut StdRng) -> Vec<u8> {
    format_key(rng.random_range(0..KEY_SPACE))
}

/// Every key ops can touch
pub fn all_keys() -> impl Iterator<Item = Vec<u8>> {
    (0..KEY_SPACE).map(format_key)
}

/// NOTE: Mostly tiny values (for performance), sometimes above the separation threshold
pub fn random_value(rng: &mut StdRng) -> Vec<u8> {
    let len = match rng.random_range(0..20) {
        0..=3 => rng.random_range(16..512),
        _ => rng.random_range(0..16),
    };

    (0..len).map(|_| rng.random()).collect()
}

/// An item to ingest; `None` = tombstone
pub type IngestItem = (Vec<u8>, Option<Vec<u8>>);

/// Random items to ingest, sorted by key without duplicates (as ingestion requires)
pub fn random_ingest_items(rng: &mut StdRng) -> Vec<IngestItem> {
    let chance = rng.random_range(1..=4);
    let mut items = Vec::new();

    for key in all_keys() {
        if rng.random_range(0..4) >= chance {
            continue;
        }

        let value = if rng.random_range(0..4) == 0 {
            None
        } else {
            Some(random_value(rng))
        };

        items.push((key, value));
    }

    items
}

/// Random tree configuration, so compactions and blob files are covered
#[derive(Debug, Clone)]
pub struct TreeConfig {
    pub kv_separation: bool,
    pub l0_threshold: u8,
}

pub fn random_tree_config(rng: &mut StdRng) -> TreeConfig {
    TreeConfig {
        kv_separation: rng.random_range(0..3) == 0,
        l0_threshold: rng.random_range(2..=4),
    }
}

/// Random half-open key range; `None` = unbounded
pub fn random_key_range(rng: &mut StdRng) -> (Option<Vec<u8>>, Option<Vec<u8>>) {
    // NOTE: Sometimes cover everything, so trees without any tables are covered
    if rng.random_range(0..5) == 0 {
        return (None, None);
    }

    let a = rng.random_range(0..=KEY_SPACE);
    let b = rng.random_range(0..=KEY_SPACE);

    (Some(format_key(a.min(b))), Some(format_key(a.max(b))))
}
