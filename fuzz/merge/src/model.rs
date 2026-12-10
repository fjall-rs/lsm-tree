//! `Merger` against a model that knows nothing about heaps: sources and a sequence of `next` / `next_back`
//! calls come from the fuzzer; each `next` must return the smallest remaining key, each `next_back` the
//! largest, items with equal keys may come out in either order, and every item comes out exactly once.
use arbitrary::{Arbitrary, Unstructured};
use lsm_tree::{InternalValue, ValueType, merge::Merger};

pub fn check(data: &[u8]) {
    let mut u = Unstructured::new(data);
    let Ok(sources) = (|| -> arbitrary::Result<Vec<Vec<InternalValue>>> {
        let n = u.int_in_range(0..=6)?;
        (0..n)
            .map(|_| {
                let len = u.int_in_range(0..=16)?;
                let mut items = (0..len)
                    .map(|i| {
                        // Small key and seqno ranges so ties and versions across sources are common.
                        let key = vec![u.int_in_range(0..=7u8)?];
                        let seqno = u.int_in_range(0..=4u64)?;
                        let vt = if bool::arbitrary(&mut u)? {
                            ValueType::Tombstone
                        } else {
                            ValueType::Value
                        };
                        Ok(InternalValue::from_components(
                            key,
                            vec![i as u8],
                            seqno,
                            vt,
                        ))
                    })
                    .collect::<arbitrary::Result<Vec<_>>>()?;
                items.sort_by(|a, b| a.key.cmp(&b.key));
                items.dedup_by(|a, b| a.key == b.key); // a source never repeats an internal key
                Ok(items)
            })
            .collect()
    })() else {
        return;
    };

    let mut remaining: Vec<InternalValue> = sources.iter().flatten().cloned().collect();
    remaining.sort_by(|a, b| a.key.cmp(&b.key));
    let mut merger = Merger::new(sources.into_iter().map(|s| s.into_iter().map(Ok)).collect());

    loop {
        let front = bool::arbitrary(&mut u).unwrap_or(true);
        let got = if front {
            merger.next()
        } else {
            merger.next_back()
        };
        let Some(got) = got else {
            assert!(
                remaining.is_empty(),
                "merger ended with {} items left",
                remaining.len()
            );
            return;
        };
        let got = got.expect("in-memory sources don't fail");
        let edge = if front {
            &remaining[0].key
        } else {
            &remaining[remaining.len() - 1].key
        };
        assert_eq!(
            &got.key,
            edge,
            "{} returned the wrong key",
            if front { "next" } else { "next_back" }
        );
        let at = remaining
            .iter()
            .position(|v| {
                v.key == got.key && v.key.value_type == got.key.value_type && v.value == got.value
            })
            .expect("an item came out twice or was never put in");
        remaining.remove(at);
    }
}
