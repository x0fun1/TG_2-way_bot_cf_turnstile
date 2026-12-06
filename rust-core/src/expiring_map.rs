use std::{
    collections::HashMap,
    time::{Duration, Instant},
};

/// Expiration is checked on every access. Full reclamation runs once per TTL.
pub(crate) struct ExpiringMap<V> {
    entries: HashMap<i64, (Instant, V)>,
    ttl: Duration,
    last_sweep: Option<Instant>,
}

impl<V> ExpiringMap<V> {
    pub(crate) fn new(ttl: Duration) -> Self {
        assert!(!ttl.is_zero());
        Self {
            entries: HashMap::new(),
            ttl,
            last_sweep: None,
        }
    }

    fn expire(&mut self, key: i64, now: Instant) {
        if self
            .last_sweep
            .is_none_or(|last| now.saturating_duration_since(last) >= self.ttl)
        {
            self.entries
                .retain(|_, (created, _)| now.saturating_duration_since(*created) < self.ttl);
            self.last_sweep = Some(now);
        } else if self
            .entries
            .get(&key)
            .is_some_and(|(created, _)| now.saturating_duration_since(*created) >= self.ttl)
        {
            self.entries.remove(&key);
        }
    }

    pub(crate) fn get_mut(&mut self, key: i64, now: Instant) -> Option<&mut V> {
        self.expire(key, now);
        self.entries.get_mut(&key).map(|(_, value)| value)
    }

    pub(crate) fn get_or_insert_with(
        &mut self,
        key: i64,
        now: Instant,
        create: impl FnOnce() -> V,
    ) -> &mut V {
        self.expire(key, now);
        &mut self.entries.entry(key).or_insert_with(|| (now, create())).1
    }

    pub(crate) fn insert(&mut self, key: i64, created: Instant, value: V) {
        self.expire(key, created);
        self.entries.insert(key, (created, value));
    }

    pub(crate) fn remove(&mut self, key: i64, now: Instant) -> Option<V> {
        self.expire(key, now);
        self.entries.remove(&key).map(|(_, value)| value)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        #[test]
        fn expiration_matches_reference_for_arbitrary_accesses(
            ttl in 1u64..120,
            operations in prop::collection::vec((0u8..4, 0i64..10, 0u64..20, 0u64..150, any::<i32>()), 1..200),
        ) {
            let start = Instant::now();
            let mut elapsed = 0;
            let mut actual = ExpiringMap::new(Duration::from_secs(ttl));
            let mut expected = HashMap::new();
            for (operation, key, advance, age, value) in operations {
                elapsed += advance;
                let now = start + Duration::from_secs(elapsed);
                expected.retain(|_, (created, _)| elapsed - *created < ttl);
                match operation {
                    0 => {
                        let created = elapsed.saturating_sub(age);
                        actual.insert(key, start + Duration::from_secs(created), value);
                        if elapsed - created < ttl {
                            expected.insert(key, (created, value));
                        } else {
                            expected.remove(&key);
                        }
                    }
                    1 => { prop_assert_eq!(actual.remove(key, now), expected.remove(&key).map(|(_, value)| value)); }
                    2 => { prop_assert_eq!(actual.get_mut(key, now).copied(), expected.get(&key).map(|(_, value)| *value)); }
                    _ => { prop_assert_eq!(*actual.get_or_insert_with(key, now, || value), expected.entry(key).or_insert((elapsed, value)).1); }
                }
                for key in 0..10 {
                    prop_assert_eq!(actual.get_mut(key, now).copied(), expected.get(&key).map(|(_, value)| *value));
                }
            }
        }
    }
}
