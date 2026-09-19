mod framing;
mod sstable;
mod wal;

use {
    framing::Op,
    std::{
        collections::BTreeMap,
        io,
        ops::Bound,
        path::Path,
        sync::{PoisonError, RwLock},
    },
    wal::Wal,
};

/// An ordered key-value store, durable via a write-ahead log and safe to share across threads (e.g.
/// via `Arc<Store>`).
///
/// Keys are ordered byte-lexicographically. Every write is appended to the log and `fsync`'d before
/// it is applied to the in-memory map, and the log is replayed on `open` to recover the map after a
/// crash.
///
/// Reads (`get`/`scan`) may run concurrently with each other, while a write
/// (`put`/`delete`/`write`) holds an exclusive lock for the whole operation, so a concurrent reader
/// never observes a partially applied batch.
pub struct Store {
    inner: RwLock<Inner>,
}

struct Inner {
    map: BTreeMap<Vec<u8>, Vec<u8>>,
    wal: Wal,
}

/// A group of `put`/`delete` operations to be applied atomically via [`Store::write`]. Either
/// every operation in the batch becomes durable and visible, or if the write errors, none of it
/// does.
#[derive(Default)]
pub struct WriteBatch {
    ops: Vec<Op>,
}

impl WriteBatch {
    #[must_use]
    pub fn new() -> Self { Self::default() }

    #[must_use = "Consumes `self` and returns updated batch"]
    pub fn put(mut self, key: impl Into<Vec<u8>>, value: impl Into<Vec<u8>>) -> Self {
        self.ops.push(Op::Put(key.into(), value.into()));
        self
    }

    #[must_use = "Consumes `self` and returns updated batch"]
    pub fn delete(mut self, key: impl Into<Vec<u8>>) -> Self {
        self.ops.push(Op::Delete(key.into()));
        self
    }
}

impl Store {
    /// # Errors
    ///
    /// Returns `Err` if the write-ahead log can't be opened or its contents can't be replayed (I/O
    /// failure or corrupt data).
    pub fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        let mut wal = Wal::open(path)?;
        let map = wal.replay()?;
        Ok(Self { inner: RwLock::new(Inner { map, wal }) })
    }

    /// # Errors
    ///
    /// Returns `Err` if the write-ahead log append or its `fsync` fails, or if the internal lock
    /// is poisoned by a prior panic.
    pub fn put(&self, key: impl Into<Vec<u8>>, value: impl Into<Vec<u8>>) -> io::Result<()> {
        self.write(WriteBatch::new().put(key, value))
    }

    /// # Errors
    ///
    /// Returns `Err` if the internal lock is poisoned by a prior panic.
    pub fn get(&self, key: &[u8]) -> io::Result<Option<Vec<u8>>> {
        Ok(self.inner.read().map_err(poisoned)?.map.get(key).cloned())
    }

    /// # Errors
    ///
    /// Returns `Err` if the write-ahead log append or its `fsync` fails, or if the internal lock
    /// is poisoned by a prior panic.
    pub fn delete(&self, key: &[u8]) -> io::Result<Option<Vec<u8>>> {
        let mut inner = self.inner.write().map_err(poisoned)?;
        let previous = inner.map.get(key).cloned();

        inner.wal.append(&[Op::Delete(key.to_vec())])?;
        inner.map.remove(key);
        drop(inner);

        Ok(previous)
    }

    /// Applies every operation in `batch` as a single atomic, durable unit. The lock is held for
    /// the whole batch, so a concurrent reader never observes a partially applied batch.
    ///
    /// # Errors
    ///
    /// Returns `Err` if the write-ahead log append or its `fsync` fails, or if the internal lock
    /// is poisoned by a prior panic. On error, none of the batch's operations are applied.
    pub fn write(&self, batch: WriteBatch) -> io::Result<()> {
        if batch.ops.is_empty() {
            return Ok(());
        }

        let mut inner = self.inner.write().map_err(poisoned)?;
        inner.wal.append(&batch.ops)?;

        for op in batch.ops {
            match op {
                Op::Put(key, value) => inner.map.insert(key, value),
                Op::Delete(key) => inner.map.remove(&key),
            };
        }
        drop(inner);

        Ok(())
    }

    /// Returns every entry in `[start, end)` in key order.
    ///
    /// # Errors
    ///
    /// Returns `Err` if the internal lock is poisoned by a prior panic.
    pub fn scan(&self, start: &[u8], end: &[u8]) -> io::Result<Vec<(Vec<u8>, Vec<u8>)>> {
        Ok(self
            .inner
            .read()
            .map_err(poisoned)?
            .map
            .range((Bound::Included(start.to_vec()), Bound::Excluded(end.to_vec())))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect())
    }
}

fn poisoned<T>(_: PoisonError<T>) -> io::Error { io::Error::other("Lock poisoned") }

#[cfg(test)]
mod tests {
    use {
        super::*,
        std::{sync::Arc, thread},
    };

    fn open_temp() -> io::Result<(tempfile::TempDir, Store)> {
        let dir = tempfile::tempdir()?;
        let store = Store::open(dir.path().join("wal.log"))?;
        Ok((dir, store))
    }

    #[test]
    fn get_returns_none_for_missing_key() -> io::Result<()> {
        let (_dir, store) = open_temp()?;
        assert_eq!(store.get(b"a")?, None);
        Ok(())
    }

    #[test]
    fn put_then_get_returns_value() -> io::Result<()> {
        let (_dir, store) = open_temp()?;
        store.put(b"a".to_vec(), b"1".to_vec())?;
        assert_eq!(store.get(b"a")?, Some(b"1".to_vec()));
        Ok(())
    }

    #[test]
    fn put_overwrites_existing_value() -> io::Result<()> {
        let (_dir, store) = open_temp()?;
        store.put(b"a".to_vec(), b"1".to_vec())?;
        store.put(b"a".to_vec(), b"2".to_vec())?;
        assert_eq!(store.get(b"a")?, Some(b"2".to_vec()));
        Ok(())
    }

    #[test]
    fn delete_removes_key_and_returns_old_value() -> io::Result<()> {
        let (_dir, store) = open_temp()?;
        store.put(b"a".to_vec(), b"1".to_vec())?;
        assert_eq!(store.delete(b"a")?, Some(b"1".to_vec()));
        assert_eq!(store.get(b"a")?, None);
        Ok(())
    }

    #[test]
    fn delete_of_missing_key_returns_none() -> io::Result<()> {
        let (_dir, store) = open_temp()?;
        assert_eq!(store.delete(b"a")?, None);
        Ok(())
    }

    #[test]
    fn write_applies_mixed_ops_in_one_batch() -> io::Result<()> {
        let (_dir, store) = open_temp()?;

        store.put(b"a".to_vec(), b"1".to_vec())?;
        store.write(
            WriteBatch::new()
                .put(b"b", b"2")
                .delete(b"a")
                .put(b"c", b"3"),
        )?;

        assert_eq!(store.get(b"a")?, None);
        assert_eq!(store.get(b"b")?, Some(b"2".to_vec()));
        assert_eq!(store.get(b"c")?, Some(b"3".to_vec()));

        Ok(())
    }

    #[test]
    fn scan_is_ordered_and_half_open() -> io::Result<()> {
        let (_dir, store) = open_temp()?;
        store.put(b"c".to_vec(), b"3".to_vec())?;
        store.put(b"a".to_vec(), b"1".to_vec())?;
        store.put(b"b".to_vec(), b"2".to_vec())?;
        store.put(b"d".to_vec(), b"4".to_vec())?;

        let results = store.scan(b"a", b"d")?;
        assert_eq!(
            results,
            [
                (b"a".to_vec(), b"1".to_vec()),
                (b"b".to_vec(), b"2".to_vec()),
                (b"c".to_vec(), b"3".to_vec()),
            ]
        );
        Ok(())
    }

    #[test]
    fn scan_over_empty_range_yields_nothing() -> io::Result<()> {
        let (_dir, store) = open_temp()?;
        store.put(b"a".to_vec(), b"1".to_vec())?;
        assert!(store.scan(b"x", b"y")?.is_empty());
        Ok(())
    }

    #[test]
    fn reopening_replays_prior_writes() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("wal.log");

        let store = Store::open(&path)?;
        store.put(b"a".to_vec(), b"1".to_vec())?;
        store.put(b"b".to_vec(), b"2".to_vec())?;
        store.write(WriteBatch::new().put(b"c", b"3").delete(b"a"))?;
        drop(store);

        let reopened = Store::open(&path)?;
        assert_eq!(reopened.get(b"a")?, None);
        assert_eq!(reopened.get(b"b")?, Some(b"2".to_vec()));
        assert_eq!(reopened.get(b"c")?, Some(b"3".to_vec()));

        Ok(())
    }

    #[test]
    fn concurrent_reader_never_observes_a_partially_applied_batch() -> io::Result<()> {
        const ITERATIONS: u32 = 200;

        let (_dir, store) = open_temp()?;
        let shared = Arc::new(store);

        let writer = {
            let writer_store = Arc::clone(&shared);

            thread::spawn(move || -> io::Result<()> {
                for generation in 0..ITERATIONS {
                    let value = generation.to_le_bytes().to_vec();
                    writer_store.write(
                        WriteBatch::new()
                            .put(b"a", value.clone())
                            .put(b"b", value.clone())
                            .put(b"c", value),
                    )?;
                }

                Ok(())
            })
        };

        let reader = {
            let reader_store = Arc::clone(&shared);

            thread::spawn(move || -> io::Result<()> {
                for _ in 0..ITERATIONS {
                    // A single `scan` call reads all three keys under one lock acquisition, unlike
                    // three separate `get` calls, which could each observe a different completed
                    // batch and would not actually test batch atomicity
                    let entries = reader_store.scan(b"a", b"d")?;

                    assert!(
                        entries.is_empty() || entries.len() == 3,
                        "Reader observed a partially applied batch (saw {} of 3 keys)",
                        entries.len()
                    );

                    if let [(_, a), (_, b), (_, c)] = entries.as_slice() {
                        assert_eq!(a, b, "Reader observed a partially applied batch");
                        assert_eq!(b, c, "Reader observed a partially applied batch");
                    }
                }

                Ok(())
            })
        };

        writer
            .join()
            .map_err(|_| io::Error::other("Writer thread panicked"))??;

        reader
            .join()
            .map_err(|_| io::Error::other("Reader thread panicked"))??;

        Ok(())
    }
}
