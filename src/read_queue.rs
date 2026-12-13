//! Bounded per-tenant FIFO queues served in round-robin order.
use std::collections::{BTreeMap, VecDeque};

pub(crate) struct FairQueue<T> {
    tenants: BTreeMap<String, VecDeque<T>>,
    turns: VecDeque<String>,
    len: usize,
    capacity: usize,
}

impl<T> FairQueue<T> {
    pub fn new(capacity: usize) -> Self {
        assert!(capacity > 0);
        Self {
            tenants: BTreeMap::new(),
            turns: VecDeque::new(),
            len: 0,
            capacity,
        }
    }

    pub fn push(&mut self, tenant: String, item: T) -> Result<(), T> {
        // A lone tenant may use both native workers, but cannot fill every
        // waiting slot when capacity > 1. This is admission, not a rate limit.
        if self.len == self.capacity
            || self.tenants.get(&tenant).map_or(0, VecDeque::len) >= self.capacity.div_ceil(2)
        {
            return Err(item);
        }
        if !self.tenants.contains_key(&tenant) {
            self.turns.push_back(tenant.clone());
        }
        self.tenants.entry(tenant).or_default().push_back(item);
        self.len += 1;
        Ok(())
    }

    pub fn pop(&mut self) -> Option<T> {
        let tenant = self.turns.pop_front()?;
        let queue = self.tenants.get_mut(&tenant).unwrap();
        let item = queue.pop_front().unwrap();
        if queue.is_empty() {
            self.tenants.remove(&tenant);
        } else {
            self.turns.push_back(tenant);
        }
        self.len -= 1;
        Some(item)
    }

    /// Reclaim abandoned entries without changing the order of surviving work.
    /// Callers return terminal errors to removed requests before dropping them.
    pub fn extract_if(&mut self, mut remove: impl FnMut(&T) -> bool) -> Vec<T> {
        let mut removed = Vec::new();
        for queue in self.tenants.values_mut() {
            // Rotate the original length once, reusing existing queue storage.
            for _ in 0..queue.len() {
                let item = queue.pop_front().unwrap();
                if remove(&item) {
                    removed.push(item);
                } else {
                    queue.push_back(item);
                }
            }
        }
        self.tenants.retain(|_, queue| !queue.is_empty());
        self.turns
            .retain(|tenant| self.tenants.contains_key(tenant));
        self.len -= removed.len();
        removed
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_robin_preserves_each_tenant_fifo_and_removes_empty_turns() {
        let mut queue = FairQueue::new(8);
        for (tenant, item) in [("hot", 1), ("hot", 2), ("hot", 3), ("cold", 4)] {
            queue.push(tenant.into(), item).unwrap();
        }
        assert_eq!(queue.pop(), Some(1));
        queue.push("new".into(), 5).unwrap();
        assert_eq!(queue.pop(), Some(4));
        assert_eq!(queue.pop(), Some(2));
        assert_eq!(queue.pop(), Some(5));
        assert_eq!(queue.pop(), Some(3));
        assert_eq!(queue.pop(), None);
        queue.push("cold".into(), 6).unwrap();
        assert_eq!(queue.pop(), Some(6));
    }

    #[test]
    fn global_and_per_tenant_caps_reject_without_disturbing_existing_work() {
        for capacity in 1..=9 {
            let mut queue = FairQueue::new(capacity);
            let tenant_cap = capacity.div_ceil(2);
            for item in 0..tenant_cap {
                queue.push("hot".into(), item).unwrap();
            }
            assert_eq!(queue.push("hot".into(), 99), Err(99));
            for item in tenant_cap..capacity {
                queue.push(format!("other-{item}"), item).unwrap();
            }
            assert_eq!(queue.push("new".into(), 100), Err(100));
            let mut delivered = Vec::new();
            while let Some(item) = queue.pop() {
                delivered.push(item);
            }
            delivered.sort();
            assert_eq!(delivered, (0..capacity).collect::<Vec<_>>());
        }
    }

    #[test]
    fn removing_abandoned_work_reclaims_both_caps_and_preserves_turns() {
        let mut queue = FairQueue::new(6);
        for (tenant, item) in [("a", 1), ("a", 2), ("a", 3), ("b", 4), ("c", 5)] {
            queue.push(tenant.into(), item).unwrap();
        }
        assert_eq!(queue.extract_if(|item| *item == 4 || *item == 2), [2, 4]);
        queue.push("a".into(), 6).unwrap();
        queue.push("b".into(), 7).unwrap();
        let mut delivered = Vec::new();
        while let Some(item) = queue.pop() {
            delivered.push(item);
        }
        assert_eq!(delivered, [1, 5, 7, 3, 6]);
        assert!(queue.extract_if(|_| true).is_empty());
    }
}
