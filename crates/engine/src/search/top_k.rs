use std::cmp::Ordering;

/// Bounded max-heap keeping the `limit` smallest elements according to `cmp`
/// (`items[0]` is the worst element currently retained).
pub(crate) struct TopKHeap<T> {
    items: Vec<T>,
    limit: usize,
}

impl<T> TopKHeap<T> {
    pub(crate) fn new(limit: usize) -> Self {
        Self {
            items: Vec::with_capacity(limit.min(64)),
            limit,
        }
    }

    #[inline]
    pub(crate) fn push_with<F>(&mut self, item: T, mut cmp: F)
    where
        F: FnMut(&T, &T) -> Ordering,
    {
        if self.limit == 0 {
            return;
        }
        if self.items.len() < self.limit {
            let idx = self.items.len();
            self.items.push(item);
            self.sift_up(idx, &mut cmp);
        } else if cmp(&item, &self.items[0]) == Ordering::Less {
            self.items[0] = item;
            self.sift_down(0, &mut cmp);
        }
    }

    fn sift_up<F>(&mut self, mut idx: usize, cmp: &mut F)
    where
        F: FnMut(&T, &T) -> Ordering,
    {
        while idx > 0 {
            let parent = (idx - 1) / 2;
            if cmp(&self.items[idx], &self.items[parent]) == Ordering::Greater {
                self.items.swap(idx, parent);
                idx = parent;
            } else {
                break;
            }
        }
    }

    fn sift_down<F>(&mut self, mut idx: usize, cmp: &mut F)
    where
        F: FnMut(&T, &T) -> Ordering,
    {
        let len = self.items.len();
        loop {
            let left = 2 * idx + 1;
            if left >= len {
                break;
            }
            let right = left + 1;
            let mut largest = idx;
            if cmp(&self.items[left], &self.items[largest]) == Ordering::Greater {
                largest = left;
            }
            if right < len && cmp(&self.items[right], &self.items[largest]) == Ordering::Greater {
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

    /// Once full, the worst retained entry bounds every future winner.
    pub(crate) fn cutoff(&self) -> Option<&T> {
        if self.items.len() == self.limit {
            self.items.first()
        } else {
            None
        }
    }

    pub(super) fn into_vec(self) -> Vec<T> {
        self.items
    }

    pub(crate) fn into_sorted_vec<F>(mut self, cmp: F) -> Vec<T>
    where
        F: FnMut(&T, &T) -> Ordering,
    {
        self.items.sort_by(cmp);
        self.items
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn top_k_heap_keeps_smallest_elements_in_order() {
        let mut heap = TopKHeap::new(3);
        for v in [9, 1, 7, 3, 2, 8, 1, 5, 0, 4] {
            heap.push_with(v, |a, b| a.cmp(b));
        }
        assert_eq!(heap.into_sorted_vec(|a, b| a.cmp(b)), vec![0, 1, 1]);

        let mut empty = TopKHeap::new(0);
        empty.push_with(42, |a, b| a.cmp(b));
        assert!(empty.into_vec().is_empty());

        let mut large_limit = TopKHeap::new(10);
        for v in [3, 1, 2] {
            large_limit.push_with(v, |a, b| b.cmp(a));
        }
        assert_eq!(large_limit.into_sorted_vec(|a, b| b.cmp(a)), vec![3, 2, 1]);
    }
}
