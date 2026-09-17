use std::{collections::BTreeMap, ops::Bound};

/// An in-memory ordered key-value store. Keys are ordered byte-lexicographically.
#[derive(Default)]
pub struct Store {
    map: BTreeMap<Vec<u8>, Vec<u8>>,
}

impl Store {
    #[must_use]
    pub fn new() -> Self { Self::default() }

    pub fn put(&mut self, key: impl Into<Vec<u8>>, value: impl Into<Vec<u8>>) {
        self.map.insert(key.into(), value.into());
    }

    #[must_use]
    pub fn get(&self, key: &[u8]) -> Option<&[u8]> { self.map.get(key).map(Vec::as_slice) }

    pub fn delete(&mut self, key: &[u8]) -> Option<Vec<u8>> { self.map.remove(key) }

    /// Iterates over `[start, end)` in key order.
    pub fn scan(&self, start: &[u8], end: &[u8]) -> impl Iterator<Item = (&[u8], &[u8])> {
        self.map
            .range((Bound::Included(start.to_vec()), Bound::Excluded(end.to_vec())))
            .map(|(k, v)| (k.as_slice(), v.as_slice()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn get_returns_none_for_missing_key() {
        let store = Store::new();
        assert_eq!(store.get(b"a"), None);
    }

    #[test]
    fn put_then_get_returns_value() {
        let mut store = Store::new();
        store.put(b"a".to_vec(), b"1".to_vec());
        assert_eq!(store.get(b"a"), Some(b"1".as_slice()));
    }

    #[test]
    fn put_overwrites_existing_value() {
        let mut store = Store::new();
        store.put(b"a".to_vec(), b"1".to_vec());
        store.put(b"a".to_vec(), b"2".to_vec());
        assert_eq!(store.get(b"a"), Some(b"2".as_slice()));
    }

    #[test]
    fn delete_removes_key_and_returns_old_value() {
        let mut store = Store::new();
        store.put(b"a".to_vec(), b"1".to_vec());
        assert_eq!(store.delete(b"a"), Some(b"1".to_vec()));
        assert_eq!(store.get(b"a"), None);
    }

    #[test]
    fn delete_of_missing_key_returns_none() {
        let mut store = Store::new();
        assert_eq!(store.delete(b"a"), None);
    }

    #[test]
    fn scan_is_ordered_and_half_open() {
        let mut store = Store::new();
        store.put(b"c".to_vec(), b"3".to_vec());
        store.put(b"a".to_vec(), b"1".to_vec());
        store.put(b"b".to_vec(), b"2".to_vec());
        store.put(b"d".to_vec(), b"4".to_vec());

        let results: Vec<_> = store.scan(b"a", b"d").collect();
        assert_eq!(
            results,
            vec![
                (b"a".as_slice(), b"1".as_slice()),
                (b"b".as_slice(), b"2".as_slice()),
                (b"c".as_slice(), b"3".as_slice()),
            ]
        );
    }

    #[test]
    fn scan_over_empty_range_yields_nothing() {
        let mut store = Store::new();
        store.put(b"a".to_vec(), b"1".to_vec());
        assert!(store.scan(b"x", b"y").next().is_none());
    }
}
