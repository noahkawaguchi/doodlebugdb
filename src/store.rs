use {
    crate::{framing::Op, sstable::SsTable, wal::Wal},
    itertools::Itertools as _,
    std::{
        collections::BTreeMap,
        fs, io,
        ops::Bound,
        path::{Path, PathBuf},
        sync::{PoisonError, RwLock},
    },
};

/// A byte-lexicographically ordered key-value store, durable via a write-ahead log and SSTables,
/// and safe to share across threads (e.g. via `Arc<Store>`).
///
/// Reads (`get`/`scan`) may run concurrently with each other, while a write
/// (`put`/`delete`/`write`/`flush`) holds an exclusive lock for the whole operation, so a
/// concurrent reader never observes a partially applied batch.
pub struct Store {
    inner: RwLock<Inner>,
}

struct Inner {
    map: BTreeMap<Vec<u8>, Op>,
    wal: Wal,
    /// Flushed SSTables, oldest first.
    sstables: Vec<SsTable>,
    base_path: PathBuf,
    next_sstable_id: usize,
}

impl Inner {
    /// Resolves `key` against the in-memory map first, then each flushed table newest to oldest,
    /// stopping at the first entry found (value or tombstone).
    fn look_up(&self, key: &[u8]) -> Option<Vec<u8>> {
        self.map
            .get(key)
            .or_else(|| {
                self.sstables
                    .iter()
                    .rev()
                    .find_map(|sstable| sstable.get(key))
            })
            .and_then(Op::value)
            .map(<[_]>::to_vec)
    }

    /// Creates a path to use for the next flushed SSTable, then advances the ID counter.
    fn next_sstable_path(&mut self) -> io::Result<PathBuf> {
        let mut path = self.base_path.as_os_str().to_owned();
        path.push(format!(".sst.{}", self.next_sstable_id));

        self.next_sstable_id = self
            .next_sstable_id
            .checked_add(1)
            .ok_or_else(|| io::Error::other("SSTable ID counter overflowed"))?;

        Ok(path.into())
    }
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
    /// Opens the store at `path`, creating a new write-ahead log there if none exists yet. Recovers
    /// durable state by replaying the log and reloading every SSTable left over from a prior run,
    /// so a flushed table and any write since survive a restart.
    ///
    /// # Errors
    ///
    /// Returns `Err` if the write-ahead log can't be opened or its contents can't be replayed (I/O
    /// failure or corrupt data).
    pub fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        let mut wal = Wal::open(&path)?;

        // The WAL collapses history to the final op per key, including tombstones for deleted keys.
        // Tombstones are kept so one for a key deleted after a table was flushed can shadow the
        // stale entry still sitting in that table.
        let map = wal.replay()?;

        let sstable_paths = find_sstable_paths(path.as_ref())?;

        let next_sstable_id = sstable_paths
            .last()
            .map(|(id, _)| {
                id.checked_add(1)
                    .ok_or_else(|| io::Error::other("SSTable ID counter overflowed"))
            })
            .transpose()?
            .unwrap_or_default();

        let sstables = sstable_paths
            .into_iter()
            .map(|(_, sstable_path)| SsTable::open(sstable_path))
            .try_collect()?;

        Ok(Self {
            inner: RwLock::new(Inner {
                map,
                wal,
                sstables,
                base_path: path.as_ref().to_path_buf(),
                next_sstable_id,
            }),
        })
    }

    /// Inserts `key`, or overwrites its value if already present.
    ///
    /// # Errors
    ///
    /// Returns `Err` if the write-ahead log append or its `fsync` fails, or if the internal lock
    /// is poisoned by a prior panic.
    pub fn put(&self, key: impl Into<Vec<u8>>, value: impl Into<Vec<u8>>) -> io::Result<()> {
        self.write(WriteBatch::new().put(key, value))
    }

    /// Retrieves the value most recently associated with `key`, or `None` if it was never present
    /// or most recently deleted.
    ///
    /// # Errors
    ///
    /// Returns `Err` if the internal lock is poisoned by a prior panic.
    pub fn get(&self, key: &[u8]) -> io::Result<Option<Vec<u8>>> {
        self.inner
            .read()
            .map_err(poisoned)
            .map(|inner| inner.look_up(key))
    }

    /// Deletes `key`, returning its previous value if it had one. Appended to the write-ahead log
    /// and `fsync`'d before applied to the in-memory map, so it's durable once this returns.
    ///
    /// # Errors
    ///
    /// Returns `Err` if the write-ahead log append or its `fsync` fails, or if the internal lock
    /// is poisoned by a prior panic.
    pub fn delete(&self, key: &[u8]) -> io::Result<Option<Vec<u8>>> {
        let mut inner = self.inner.write().map_err(poisoned)?;
        let previous = inner.look_up(key);

        inner.wal.append(&[Op::Delete(key.to_vec())])?;
        inner.map.insert(key.to_vec(), Op::Delete(key.to_vec()));
        drop(inner);

        Ok(previous)
    }

    /// Applies every operation in `batch` as a single atomic, durable unit that is appended to the
    /// write-ahead log and `fsync`'d as one record, then applied to the in-memory map. The lock is
    /// held for the whole batch, so a concurrent reader never observes a partially applied batch.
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
        inner
            .map
            .extend(batch.ops.into_iter().map(|op| (op.key().to_vec(), op)));

        drop(inner);

        Ok(())
    }

    /// Returns every live entry in `[start, end)` in key order, merged across the in-memory map
    /// and every flushed table, with the newest entries taking priority.
    ///
    /// # Errors
    ///
    /// Returns `Err` if the internal lock is poisoned by a prior panic.
    pub fn scan(&self, start: &[u8], end: &[u8]) -> io::Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let inner = self.inner.read().map_err(poisoned)?;

        // Iterate through tables oldest to newest, followed by the in-memory map last, so each
        // newer source's entries (including tombstones) overwrite any older source's entries for
        // the same keys
        Ok(inner
            .sstables
            .iter()
            .flat_map(|sstable| sstable.scan(start, end))
            .map(|op| (op.key().to_vec(), op.clone()))
            .chain(
                inner
                    .map
                    .range((Bound::Included(start.to_vec()), Bound::Excluded(end.to_vec())))
                    .map(|(key, op)| (key.clone(), op.clone())),
            )
            .collect::<BTreeMap<_, _>>()
            .into_iter()
            .filter_map(|(key, op)| op.into_value().map(|v| (key, v)))
            .collect())
    }

    /// If the in-memory map is not empty, writes the current in-memory state out as a new,
    /// immutable SSTable, then truncates the WAL and clears the map. The lock is held for the whole
    /// operation (including the file write), so this blocks concurrent reads and writes until it
    /// completes.
    ///
    /// # Errors
    ///
    /// Returns `Err` if the table can't be written, if the WAL can't be truncated, if the store has
    /// flushed more tables than a `usize` can count, or if the internal lock is poisoned by a prior
    /// panic.
    pub fn flush(&self) -> io::Result<()> {
        let mut inner = self.inner.write().map_err(poisoned)?;

        if inner.map.is_empty() {
            return Ok(());
        }

        // Write the table first, so if the table write succeeds but the WAL truncation fails, the
        // WAL is left holding records that are now redundant with the new table rather than any
        // data loss
        let path = inner.next_sstable_path()?;
        SsTable::write(&path, &inner.map.values().cloned().collect::<Vec<_>>())?;
        inner.sstables.push(SsTable::open(&path)?);
        inner.wal.truncate()?;
        inner.map.clear();
        drop(inner);

        Ok(())
    }

    /// Merges every flushed table into one, dropping entries shadowed by a newer table and every
    /// tombstone (since there is nothing left for a tombstone to shadow). Deletes the old table
    /// files once the merged table has been written successfully. A no-op if there are no flushed
    /// tables. The lock is held for the whole operation, so this blocks concurrent reads and writes
    /// until it completes.
    ///
    /// # Errors
    ///
    /// Returns `Err` if the merged table can't be written, if an old table's file can't be removed,
    /// if the store has flushed more tables than a `usize` can count, or if the internal lock is
    /// poisoned by a prior panic.
    pub fn compact(&self) -> io::Result<()> {
        let mut inner = self.inner.write().map_err(poisoned)?;

        if inner.sstables.is_empty() {
            return Ok(());
        }

        let merged = inner
            .sstables
            .iter()
            .flat_map(IntoIterator::into_iter) // Merge all old SSTables
            .map(|op| (op.key().to_vec(), op.clone()))
            .collect::<BTreeMap<_, _>>() // Older ops with the same key are shadowed by newer ops
            .into_values()
            .filter(|op| matches!(op, Op::Put(..))) // No need to keep tombstone-only entries
            .collect::<Vec<_>>();

        let compacted = (!merged.is_empty())
            .then(|| {
                let path = inner.next_sstable_path()?;
                SsTable::write(&path, &merged)?;
                SsTable::open(&path)
            })
            .transpose()?;

        for old in &inner.sstables {
            fs::remove_file(old.path())?;
        }

        inner.sstables = compacted.into_iter().collect();
        drop(inner);

        Ok(())
    }
}

fn poisoned<T>(_: PoisonError<T>) -> io::Error { io::Error::other("Lock poisoned") }

/// Finds every SSTable left over from a prior run for the store at `base_path`, i.e. every sibling
/// file named `<base_path>.sst.<id>`, sorted oldest (lowest ID) first.
///
/// # Errors
///
/// Returns `Err` if `base_path` has no file name, if its file name isn't valid UTF-8, or if the
/// store's directory can't be read.
fn find_sstable_paths(base_path: &Path) -> io::Result<Vec<(usize, PathBuf)>> {
    let prefix = format!(
        "{}.sst.",
        base_path
            .file_name()
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("Store path has no file name: {}", base_path.display()),
                )
            })?
            .to_str()
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("Store path's file name is not valid UTF-8: {}", base_path.display()),
                )
            })?
    );

    fs::read_dir(match base_path.parent() {
        Some(dir) if !dir.as_os_str().is_empty() => dir,
        _ => Path::new("."),
    })?
    .map(|entry_res| entry_res.map(|entry| entry.path()))
    .filter_map(|path_res| {
        path_res
            .map(|path| {
                path.file_name()
                    .and_then(|name| name.to_str())
                    .and_then(|name| name.strip_prefix(&prefix))
                    .and_then(|id| id.parse().ok())
                    .map(|id| (id, path))
            })
            .transpose()
    })
    .try_collect()
    .map(|found: Vec<_>| {
        found
            .into_iter()
            .sorted_unstable_by_key(|(id, _)| *id)
            .collect()
    })
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        std::{assert_matches, sync::Arc, thread},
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
    fn flush_of_empty_store_is_a_no_op() -> io::Result<()> {
        let (_dir, store) = open_temp()?;
        store.flush()?;
        assert_eq!(store.get(b"a")?, None);
        Ok(())
    }

    #[test]
    fn get_still_finds_a_value_after_flush() -> io::Result<()> {
        let (_dir, store) = open_temp()?;
        store.put(b"a".to_vec(), b"1".to_vec())?;
        store.flush()?;
        assert_eq!(store.get(b"a")?, Some(b"1".to_vec()));
        Ok(())
    }

    #[test]
    fn delete_after_flush_shadows_the_flushed_value() -> io::Result<()> {
        let (_dir, store) = open_temp()?;
        store.put(b"a".to_vec(), b"1".to_vec())?;
        store.flush()?;
        assert_eq!(store.delete(b"a")?, Some(b"1".to_vec()));
        assert_eq!(store.get(b"a")?, None);
        Ok(())
    }

    #[test]
    fn put_after_flush_shadows_the_flushed_value() -> io::Result<()> {
        let (_dir, store) = open_temp()?;
        store.put(b"a".to_vec(), b"1".to_vec())?;
        store.flush()?;
        store.put(b"a".to_vec(), b"2".to_vec())?;
        assert_eq!(store.get(b"a")?, Some(b"2".to_vec()));
        Ok(())
    }

    #[test]
    fn scan_merges_flushed_and_live_data() -> io::Result<()> {
        let (_dir, store) = open_temp()?;

        store.put(b"a".to_vec(), b"1".to_vec())?;
        store.put(b"b".to_vec(), b"2".to_vec())?;
        store.flush()?;

        store.delete(b"a")?;
        store.put(b"c".to_vec(), b"3".to_vec())?;

        assert_eq!(
            store.scan(b"a", b"d")?,
            [(b"b".to_vec(), b"2".to_vec()), (b"c".to_vec(), b"3".to_vec())]
        );

        Ok(())
    }

    #[test]
    fn older_flushed_table_is_shadowed_by_a_newer_one() -> io::Result<()> {
        let (_dir, store) = open_temp()?;

        store.put(b"a".to_vec(), b"1".to_vec())?;
        store.flush()?;
        store.put(b"a".to_vec(), b"2".to_vec())?;
        store.flush()?;

        assert_eq!(store.get(b"a")?, Some(b"2".to_vec()));
        assert_eq!(store.scan(b"a", b"b")?, [(b"a".to_vec(), b"2".to_vec())]);

        Ok(())
    }

    #[test]
    fn reopening_reloads_flushed_sstables() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("wal.log");

        let store = Store::open(&path)?;
        store.put(b"a".to_vec(), b"1".to_vec())?;
        store.flush()?;
        store.put(b"b".to_vec(), b"2".to_vec())?;
        store.flush()?;
        drop(store);

        let reopened = Store::open(&path)?;
        assert_eq!(reopened.get(b"a")?, Some(b"1".to_vec()));
        assert_eq!(reopened.get(b"b")?, Some(b"2".to_vec()));
        assert_eq!(reopened.inner.read().map_err(poisoned)?.sstables.len(), 2);

        Ok(())
    }

    #[test]
    fn flushing_after_reopen_uses_a_fresh_sstable_id_instead_of_overwriting() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("wal.log");

        // First run leaves one flushed table behind
        let store = Store::open(&path)?;
        store.put(b"a".to_vec(), b"1".to_vec())?;
        store.flush()?;
        drop(store);

        // Second run reopens, then flushes again. If the ID counter reset to 0 instead of
        // continuing from the reloaded table, this flush would overwrite the first run's table
        // file on disk rather than creating a second one.
        let reopened = Store::open(&path)?;
        reopened.put(b"b".to_vec(), b"2".to_vec())?;
        reopened.flush()?;
        drop(reopened);

        let reopened_again = Store::open(&path)?;
        assert_eq!(reopened_again.get(b"a")?, Some(b"1".to_vec()));
        assert_eq!(reopened_again.get(b"b")?, Some(b"2".to_vec()));
        assert_eq!(
            reopened_again
                .inner
                .read()
                .map_err(poisoned)?
                .sstables
                .len(),
            2,
            "Flushing after reopen should add a new table file, not overwrite the old one"
        );

        Ok(())
    }

    #[test]
    fn delete_after_flush_stays_deleted_across_reopen() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("wal.log");

        // The value lands in a flushed table, then gets deleted afterward with nothing to supersede
        // it. Only a tombstone carried into the reopened map can shadow the stale value still
        // sitting in that table.
        let store = Store::open(&path)?;
        store.put(b"a".to_vec(), b"1".to_vec())?;
        store.flush()?;
        store.delete(b"a")?;
        drop(store);

        let reopened = Store::open(&path)?;
        assert_eq!(reopened.get(b"a")?, None);

        Ok(())
    }

    #[test]
    fn flush_truncates_the_wal() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("wal.log");

        let store = Store::open(&path)?;
        store.put(b"a".to_vec(), b"1".to_vec())?;
        store.flush()?;

        assert_eq!(fs::metadata(&path)?.len(), 0);

        Ok(())
    }

    #[test]
    fn reopening_after_flush_reads_the_value_from_the_reloaded_table() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("wal.log");

        // With the WAL truncated by the flush, the only durable copy of `a` is in the reloaded
        // table, so this exercises the SSTable read path rather than being shadowed by a
        // WAL-replayed map
        let store = Store::open(&path)?;
        store.put(b"a".to_vec(), b"1".to_vec())?;
        store.flush()?;
        drop(store);

        let reopened = Store::open(&path)?;
        assert_eq!(reopened.get(b"a")?, Some(b"1".to_vec()));

        Ok(())
    }

    #[test]
    fn a_flushed_tombstone_shadows_an_older_flushed_value_across_reopen() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("wal.log");

        // Both the value and the delete that shadows it get flushed (and their WAL records
        // truncated), so this relies entirely on newest entries shadowing older ones for reloaded
        // tables, not on any tombstone surviving in the WAL
        let store = Store::open(&path)?;
        store.put(b"a".to_vec(), b"1".to_vec())?;
        store.flush()?;
        store.delete(b"a")?;
        store.flush()?;
        drop(store);

        let reopened = Store::open(&path)?;
        assert_eq!(reopened.get(b"a")?, None);

        Ok(())
    }

    #[test]
    fn compact_of_no_tables_is_a_no_op() -> io::Result<()> {
        let (_dir, store) = open_temp()?;
        store.compact()?;
        assert_eq!(store.get(b"a")?, None);
        Ok(())
    }

    #[test]
    fn compact_merges_tables_into_one_with_correct_values() -> io::Result<()> {
        let (_dir, store) = open_temp()?;

        store.put(b"a".to_vec(), b"1".to_vec())?;
        store.flush()?;
        store.put(b"a".to_vec(), b"2".to_vec())?;
        store.put(b"b".to_vec(), b"3".to_vec())?;
        store.flush()?;

        let old_paths = {
            let inner = store.inner.read().map_err(poisoned)?;
            inner
                .sstables
                .iter()
                .map(|table| table.path().to_path_buf())
                .collect::<Vec<_>>()
        };
        assert_eq!(old_paths.len(), 2);

        store.compact()?;

        assert_eq!(store.get(b"a")?, Some(b"2".to_vec()));
        assert_eq!(store.get(b"b")?, Some(b"3".to_vec()));
        assert_eq!(store.inner.read().map_err(poisoned)?.sstables.len(), 1);

        for path in old_paths {
            assert_matches!(
                fs::metadata(&path),
                Err(e) if e.kind() == io::ErrorKind::NotFound,
                "Old table file should have been removed"
            );
        }

        Ok(())
    }

    #[test]
    fn compact_drops_tombstones_for_fully_shadowed_keys() -> io::Result<()> {
        let (_dir, store) = open_temp()?;

        store.put(b"a".to_vec(), b"1".to_vec())?;
        store.flush()?;
        store.delete(b"a")?;
        store.flush()?;
        store.compact()?;

        assert_eq!(store.get(b"a")?, None);
        assert!(
            store.inner.read().map_err(poisoned)?.sstables.is_empty(),
            "Fully deleted key should leave no tables after compaction"
        );

        Ok(())
    }

    #[test]
    fn compact_lets_a_newer_value_survive_an_older_tombstone() -> io::Result<()> {
        let (_dir, store) = open_temp()?;

        // The tombstone lands in the older table, the real value in the newer one, confirming that
        // a live value isn't dropped just because an older table holds a delete for the same key
        store.delete(b"a")?;
        store.flush()?;
        store.put(b"a".to_vec(), b"2".to_vec())?;
        store.flush()?;
        store.compact()?;

        assert_eq!(store.get(b"a")?, Some(b"2".to_vec()));
        assert_eq!(
            store.inner.read().map_err(poisoned)?.sstables.len(),
            1,
            "A live value should survive compaction as one table"
        );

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
