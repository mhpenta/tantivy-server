//! Bounded top-K for numeric sort keys. Keep the worst retained candidate at the root.
use crate::SortMissing;
use std::cmp::Ordering;
use tantivy::DocId;

#[derive(Clone, Copy)]
pub(super) struct RawEntry {
    pub(super) val: u64,
    pub(super) doc: DocId,
    pub(super) missing: bool,
}

impl RawEntry {
    #[inline]
    pub(super) fn present(val: u64, doc: DocId) -> Self {
        Self {
            val,
            doc,
            missing: false,
        }
    }

    #[inline]
    pub(super) fn missing(doc: DocId) -> Self {
        Self {
            val: 0,
            doc,
            missing: true,
        }
    }
}

/// Compact max-heap where `items[0]` is the worst retained entry.
pub(super) struct RawTopK {
    items: Vec<RawEntry>,
    limit: usize,
    desc: bool,
    missing: SortMissing,
}

impl RawTopK {
    pub(super) fn new(limit: usize, desc: bool, missing: SortMissing) -> Self {
        Self {
            items: Vec::with_capacity(limit.min(64)),
            limit,
            desc,
            missing,
        }
    }

    #[inline]
    pub(super) fn is_full(&self) -> bool {
        self.items.len() >= self.limit
    }

    /// Returns the worst entry's `u64` value when the heap is full and `items[0]` is present.
    #[inline]
    pub(super) fn full_present_worst(&self) -> Option<u64> {
        let worst = self.items.first()?;
        (self.is_full() && !worst.missing).then_some(worst.val)
    }

    #[inline]
    fn cmp_entries(&self, a: &RawEntry, b: &RawEntry) -> Ordering {
        let ord = match (a.missing, b.missing) {
            (true, true) => Ordering::Equal,
            (true, false) => match self.missing {
                SortMissing::First => Ordering::Less,
                SortMissing::Last => Ordering::Greater,
            },
            (false, true) => match self.missing {
                SortMissing::First => Ordering::Greater,
                SortMissing::Last => Ordering::Less,
            },
            (false, false) => {
                if self.desc {
                    b.val.cmp(&a.val)
                } else {
                    a.val.cmp(&b.val)
                }
            }
        };
        ord.then_with(|| a.doc.cmp(&b.doc))
    }

    /// Returns true if the heap contents changed.
    #[inline]
    pub(super) fn push(&mut self, item: RawEntry) -> bool {
        if self.limit == 0 {
            return false;
        }
        if self.items.len() < self.limit {
            let idx = self.items.len();
            self.items.push(item);
            self.sift_up(idx);
            true
        } else if self.cmp_entries(&item, &self.items[0]) == Ordering::Less {
            self.items[0] = item;
            self.sift_down(0);
            true
        } else {
            false
        }
    }

    #[inline]
    fn sift_up(&mut self, mut idx: usize) {
        while idx > 0 {
            let parent = (idx - 1) / 2;
            if self.cmp_entries(&self.items[idx], &self.items[parent]) == Ordering::Greater {
                self.items.swap(idx, parent);
                idx = parent;
            } else {
                break;
            }
        }
    }

    #[inline]
    fn sift_down(&mut self, mut idx: usize) {
        let len = self.items.len();
        loop {
            let left = 2 * idx + 1;
            if left >= len {
                break;
            }
            let right = left + 1;
            let mut largest = idx;
            if self.cmp_entries(&self.items[left], &self.items[largest]) == Ordering::Greater {
                largest = left;
            }
            if right < len
                && self.cmp_entries(&self.items[right], &self.items[largest]) == Ordering::Greater
            {
                largest = right;
            }
            if largest != idx {
                self.items.swap(idx, largest);
                idx = largest;
            } else {
                break;
            }
        }
    }

    pub(super) fn into_vec(self) -> Vec<RawEntry> {
        self.items
    }
}
