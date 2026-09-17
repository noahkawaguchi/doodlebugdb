mod wal;

use {
    std::{collections::BTreeMap, io, ops::Bound, path::Path},
    wal::Wal,
};

/// An ordered key-value store, durable via a write-ahead log.
///
/// Keys are ordered byte-lexicographically. Every write is appended to the log and `fsync`'d before
/// it is applied to the in-memory map, and the log is replayed on `open` to recover the map after a
/// crash.
pub struct Store {
    map: BTreeMap<Vec<u8>, Vec<u8>>,
    wal: Wal,
}

impl Store {
    /// # Errors
    ///
    /// Returns `Err` if the write-ahead log can't be opened or its contents can't be replayed (I/O
    /// failure or corrupt/truncated data).
    pub fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        let mut wal = Wal::open(path)?;
        let map = wal.replay()?;
        Ok(Self { map, wal })
    }

    /// # Errors
    ///
    /// Returns `Err` if the write-ahead log append or its `fsync` fails.
    pub fn put(&mut self, key: impl Into<Vec<u8>>, value: impl Into<Vec<u8>>) -> io::Result<()> {
        let owned_key = key.into();
        let owned_value = value.into();
        self.wal.append_put(&owned_key, &owned_value)?;
        let _previous = self.map.insert(owned_key, owned_value);
        Ok(())
    }

    #[must_use]
    pub fn get(&self, key: &[u8]) -> Option<&[u8]> { self.map.get(key).map(Vec::as_slice) }

    /// # Errors
    ///
    /// Returns `Err` if the write-ahead log append or its `fsync` fails.
    pub fn delete(&mut self, key: &[u8]) -> io::Result<Option<Vec<u8>>> {
        self.wal.append_delete(key)?;
        Ok(self.map.remove(key))
    }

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

    fn open_temp() -> io::Result<(tempfile::TempDir, Store)> {
        let dir = tempfile::tempdir()?;
        let store = Store::open(dir.path().join("wal.log"))?;
        Ok((dir, store))
    }

    #[test]
    fn get_returns_none_for_missing_key() -> io::Result<()> {
        let (_dir, store) = open_temp()?;
        assert_eq!(store.get(b"a"), None);
        Ok(())
    }

    #[test]
    fn put_then_get_returns_value() -> io::Result<()> {
        let (_dir, mut store) = open_temp()?;
        store.put(b"a".to_vec(), b"1".to_vec())?;
        assert_eq!(store.get(b"a"), Some(b"1".as_slice()));
        Ok(())
    }

    #[test]
    fn put_overwrites_existing_value() -> io::Result<()> {
        let (_dir, mut store) = open_temp()?;
        store.put(b"a".to_vec(), b"1".to_vec())?;
        store.put(b"a".to_vec(), b"2".to_vec())?;
        assert_eq!(store.get(b"a"), Some(b"2".as_slice()));
        Ok(())
    }

    #[test]
    fn delete_removes_key_and_returns_old_value() -> io::Result<()> {
        let (_dir, mut store) = open_temp()?;
        store.put(b"a".to_vec(), b"1".to_vec())?;
        assert_eq!(store.delete(b"a")?, Some(b"1".to_vec()));
        assert_eq!(store.get(b"a"), None);
        Ok(())
    }

    #[test]
    fn delete_of_missing_key_returns_none() -> io::Result<()> {
        let (_dir, mut store) = open_temp()?;
        assert_eq!(store.delete(b"a")?, None);
        Ok(())
    }

    #[test]
    fn scan_is_ordered_and_half_open() -> io::Result<()> {
        let (_dir, mut store) = open_temp()?;
        store.put(b"c".to_vec(), b"3".to_vec())?;
        store.put(b"a".to_vec(), b"1".to_vec())?;
        store.put(b"b".to_vec(), b"2".to_vec())?;
        store.put(b"d".to_vec(), b"4".to_vec())?;

        let results = store.scan(b"a", b"d").collect::<Vec<_>>();
        assert_eq!(
            results,
            vec![
                (b"a".as_slice(), b"1".as_slice()),
                (b"b".as_slice(), b"2".as_slice()),
                (b"c".as_slice(), b"3".as_slice()),
            ]
        );
        Ok(())
    }

    #[test]
    fn scan_over_empty_range_yields_nothing() -> io::Result<()> {
        let (_dir, mut store) = open_temp()?;
        store.put(b"a".to_vec(), b"1".to_vec())?;
        assert!(store.scan(b"x", b"y").next().is_none());
        Ok(())
    }

    #[test]
    fn reopening_replays_prior_writes() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("wal.log");

        let mut store = Store::open(&path)?;
        store.put(b"a".to_vec(), b"1".to_vec())?;
        store.put(b"b".to_vec(), b"2".to_vec())?;
        store.delete(b"a")?;
        drop(store);

        let reopened = Store::open(&path)?;
        assert_eq!(reopened.get(b"a"), None);
        assert_eq!(reopened.get(b"b"), Some(b"2".as_slice()));

        Ok(())
    }
}
