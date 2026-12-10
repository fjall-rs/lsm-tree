// Copyright (c) 2024-present, fjall-rs
// This source code is licensed under both the Apache 2.0 and MIT License
// (found in the LICENSE-* files in the repository)

use crate::InternalValue;
use interval_heap::IntervalHeap as Heap;

type IterItem = crate::Result<InternalValue>;

pub type BoxedIterator<'a> = Box<dyn DoubleEndedIterator<Item = IterItem> + Send + 'a>;

struct HeapItem(usize, InternalValue);

impl Eq for HeapItem {}

impl PartialEq for HeapItem {
    fn eq(&self, other: &Self) -> bool {
        self.1.key == other.1.key
    }
}

impl Ord for HeapItem {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.1.key.cmp(&other.1.key)
    }
}

impl PartialOrd for HeapItem {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

/// Merges multiple KV iterators
pub struct Merger<I> {
    iterators: Vec<I>,
    heap: Heap<HeapItem>,
    initialized_lo: bool,
    initialized_hi: bool,

    // The successor of the last emitted item, taken from the same source, kept out of the heap:
    // if it still wins (always, when the other sources are exhausted) it costs one compare
    // instead of a heap push and pop.
    lo: Option<HeapItem>,
    hi: Option<HeapItem>,
}

impl<I: Iterator<Item = IterItem>> Merger<I> {
    #[must_use]
    pub fn new(iterators: Vec<I>) -> Self {
        let heap = Heap::with_capacity(iterators.len());

        let iterators = iterators.into_iter().collect::<Vec<_>>();

        Self {
            iterators,
            heap,
            initialized_lo: false,
            initialized_hi: false,
            lo: None,
            hi: None,
        }
    }

    fn initialize_lo(&mut self) -> crate::Result<()> {
        for (idx, it) in self.iterators.iter_mut().enumerate() {
            if let Some(item) = it.next() {
                let item = item?;
                self.heap.push(HeapItem(idx, item));
            }
        }
        self.initialized_lo = true;
        Ok(())
    }
}

impl<I: DoubleEndedIterator<Item = IterItem>> Merger<I> {
    fn initialize_hi(&mut self) -> crate::Result<()> {
        for (idx, it) in self.iterators.iter_mut().enumerate() {
            if let Some(item) = it.next_back() {
                let item = item?;
                self.heap.push(HeapItem(idx, item));
            }
        }
        self.initialized_hi = true;
        Ok(())
    }
}

impl<I: Iterator<Item = IterItem>> Iterator for Merger<I> {
    type Item = IterItem;

    fn next(&mut self) -> Option<Self::Item> {
        if !self.initialized_lo {
            fail_iter!(self.initialize_lo());
        }

        // The item held for the other direction takes part in the ordering again
        if let Some(item) = self.hi.take() {
            self.heap.push(item);
        }

        let min_item = match self.lo.take() {
            Some(held) => match self.heap.min() {
                // On a tie, go through the heap as before, so equal keys come out in the old order
                Some(min) if *min <= held => {
                    self.heap.push(held);
                    #[expect(clippy::expect_used, reason = "we just pushed")]
                    self.heap.pop_min().expect("should exist")
                }
                _ => held,
            },
            None => self.heap.pop_min()?,
        };

        #[expect(clippy::indexing_slicing, reason = "we trust the HeapItem index")]
        if let Some(next_item) = self.iterators[min_item.0].next() {
            let next_item = fail_iter!(next_item);
            self.lo = Some(HeapItem(min_item.0, next_item));
        }

        Some(Ok(min_item.1))
    }
}

impl<I: DoubleEndedIterator<Item = IterItem>> DoubleEndedIterator for Merger<I> {
    fn next_back(&mut self) -> Option<Self::Item> {
        if !self.initialized_hi {
            fail_iter!(self.initialize_hi());
        }

        if let Some(item) = self.lo.take() {
            self.heap.push(item);
        }

        let max_item = match self.hi.take() {
            Some(held) => match self.heap.max() {
                Some(max) if *max >= held => {
                    self.heap.push(held);
                    #[expect(clippy::expect_used, reason = "we just pushed")]
                    self.heap.pop_max().expect("should exist")
                }
                _ => held,
            },
            None => self.heap.pop_max()?,
        };

        #[expect(clippy::indexing_slicing, reason = "we trust the HeapItem index")]
        if let Some(next_item) = self.iterators[max_item.0].next_back() {
            let next_item = fail_iter!(next_item);
            self.hi = Some(HeapItem(max_item.0, next_item));
        }

        Some(Ok(max_item.1))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ValueType::Value;
    use crate::{key::InternalKey, ValueType};
    use rand::{Rng, SeedableRng};
    use test_log::test;

    #[test]
    #[expect(clippy::unwrap_used)]
    fn merge_simple() -> crate::Result<()> {
        #[rustfmt::skip]
        let a = vec![
            Ok(InternalValue::from_components("a", b"", 0, Value)),
        ];
        #[rustfmt::skip]
        let b = vec![
            Ok(InternalValue::from_components("b", b"", 0, Value)),
        ];

        let mut iter = Merger::new(vec![a.into_iter(), b.into_iter()]);

        assert_eq!(
            iter.next().unwrap()?,
            InternalValue::from_components("a", b"", 0, Value),
        );
        assert_eq!(
            iter.next().unwrap()?,
            InternalValue::from_components("b", b"", 0, Value),
        );
        assert!(iter.next().is_none(), "iter should be closed");

        Ok(())
    }

    #[test]
    #[ignore = "maybe not needed"]
    #[expect(clippy::unwrap_used)]
    fn merge_dup() -> crate::Result<()> {
        #[rustfmt::skip]
        let a = vec![
            Ok(InternalValue::from_components("a", b"", 0, Value)),
        ];
        #[rustfmt::skip]
        let b = vec![
            Ok(InternalValue::from_components("a", b"", 0, Value)),
        ];

        let mut iter = Merger::new(vec![a.into_iter(), b.into_iter()]);

        assert_eq!(
            iter.next().unwrap()?,
            InternalValue::from_components("a", b"", 0, Value),
        );
        assert!(iter.next().is_none(), "iter should be closed");

        Ok(())
    }

    /// Random sources and a random mix of `next` / `next_back`, checked against a model that knows nothing about
    /// heaps: each `next` returns the smallest remaining key, each `next_back` the largest, items with equal keys
    /// may come out in either order, and every item comes out exactly once. `MERGE_MODEL_CASES` sets the cases.
    #[test]
    #[expect(clippy::unwrap_used, clippy::indexing_slicing)]
    fn merge_model_random() {
        let cases: u64 = std::env::var("MERGE_MODEL_CASES")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(2_000);
        for seed in 0..cases {
            let mut rng = rand::rngs::StdRng::seed_from_u64(seed);
            // Small key and seqno ranges so ties and same-key versions across sources are common.
            let sources: Vec<Vec<InternalValue>> = (0..rng.random_range(0..5))
                .map(|_| {
                    let mut items: Vec<InternalValue> = (0..rng.random_range(0..12u8))
                        .map(|i| {
                            let vt = if rng.random_bool(0.2) {
                                ValueType::Tombstone
                            } else {
                                ValueType::Value
                            };
                            InternalValue::from_components(
                                vec![rng.random_range(0..6u8)],
                                vec![i],
                                rng.random_range(0..4),
                                vt,
                            )
                        })
                        .collect();
                    items.sort_by(|a, b| a.key.cmp(&b.key));
                    items.dedup_by(|a, b| a.key == b.key); // a source never repeats an internal key
                    items
                })
                .collect();

            let mut remaining: Vec<InternalValue> = sources.iter().flatten().cloned().collect();
            remaining.sort_by(|a, b| a.key.cmp(&b.key));
            let mut merger =
                Merger::new(sources.into_iter().map(|s| s.into_iter().map(Ok)).collect());

            loop {
                let front = rng.random_bool(0.5);
                let got = if front {
                    merger.next()
                } else {
                    merger.next_back()
                };
                let Some(got) = got else {
                    assert!(
                        remaining.is_empty(),
                        "seed {seed}: merger ended with {} items left",
                        remaining.len()
                    );
                    break;
                };
                let got = got.unwrap();
                let edge: &InternalKey = if front {
                    &remaining[0].key
                } else {
                    &remaining[remaining.len() - 1].key
                };
                assert_eq!(
                    &got.key,
                    edge,
                    "seed {seed}: {} returned the wrong key",
                    if front { "next" } else { "next_back" }
                );
                let at = remaining.iter().position(|v| v == &got).unwrap_or_else(|| {
                    panic!("seed {seed}: {got:?} came out twice or was never put in")
                });
                remaining.remove(at);
            }
        }
    }
}
