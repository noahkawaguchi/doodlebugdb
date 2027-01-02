use {
    crate::{
        framing::{Entry, Op},
        infallible::UsizeToU64 as _,
        mutate::Mutate as _,
        path_ext::ParentDir as _,
        sstable::SsTable,
        wal::Wal,
    },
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
    /// Writes not yet flushed to an SSTable, holding only the latest entry (value or tombstone)
    /// per key.
    map: BTreeMap<Vec<u8>, Entry>,
    /// The durable record of every write in `map`, truncated once `map` is flushed.
    wal: Wal,
    /// Flushed SSTables, oldest first.
    sstables: Vec<SsTable>,
    /// The path the store was opened at (also the WAL's path), which every SSTable's file name is
    /// derived from.
    base_path: PathBuf,
    /// The ID to give the next flushed SSTable's file, one past the highest ID already used.
    next_sstable_id: usize,
    /// The sequence number to assign to the next written op. Every op already in the store has a
    /// lower one.
    next_seq: u64,
}

impl Inner {
    /// Resolves `key` against the in-memory map first, then each flushed table newest to oldest,
    /// stopping at the first entry found (value or tombstone) or the first table that fails to be
    /// read.
    fn look_up(&self, key: &[u8]) -> io::Result<Option<Vec<u8>>> {
        self.map
            .get(key)
            .cloned()
            .map(Ok)
            .or_else(|| {
                self.sstables
                    .iter()
                    .rev()
                    .find_map(|sstable| sstable.get(key).transpose())
            })
            .transpose()
            .map(|maybe_entry| maybe_entry.and_then(|entry| entry.op.into_value()))
    }

    /// Assigns each of `ops` the next sequence number in order, appends them to the WAL as a single
    /// record, then applies them to the in-memory map.
    fn apply(&mut self, ops: Vec<Op>) -> io::Result<()> {
        let start_seq = self.next_seq;

        let end_seq = start_seq
            .checked_add(ops.len().to_u64())
            .ok_or_else(|| io::Error::other("sequence number overflowed"))?;

        let entries = (start_seq..end_seq)
            .zip(ops)
            .map(|(seq, op)| Entry { seq, op })
            .collect_vec();

        // Advance before appending, so if the append fails partway through, these sequence numbers
        // are never reused by a later write
        self.next_seq = end_seq;

        self.wal.append(&entries)?;
        self.map.extend(
            entries
                .into_iter()
                .map(|entry| (entry.key().to_vec(), entry)),
        );

        Ok(())
    }

    /// Creates a path to use for the next flushed SSTable, then advances the ID counter.
    fn next_sstable_path(&mut self) -> io::Result<PathBuf> {
        let path = self
            .base_path
            .as_os_str()
            .to_owned()
            .mutate(|p| p.push(format!(".sst.{}", self.next_sstable_id)));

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

    #[must_use = "consumes `self` and returns updated batch"]
    pub fn put(mut self, key: impl Into<Vec<u8>>, value: impl Into<Vec<u8>>) -> Self {
        self.ops.push(Op::Put(key.into(), value.into()));
        self
    }

    #[must_use = "consumes `self` and returns updated batch"]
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

        let sstable_paths = Self::find_sstable_paths(path.as_ref())?;

        let next_sstable_id = sstable_paths
            .last()
            .map(|(id, _)| {
                id.checked_add(1)
                    .ok_or_else(|| io::Error::other("SSTable ID counter overflowed"))
            })
            .transpose()?
            .unwrap_or_default();

        let sstables: Vec<_> = sstable_paths
            .into_iter()
            .map(|(_, sstable_path)| SsTable::open(sstable_path))
            .try_collect()?;

        // The WAL is truncated after every flush, so the highest sequence number issued so far may
        // only survive in a table
        let next_seq = map
            .values()
            .map(|entry| entry.seq)
            .chain(sstables.iter().map(SsTable::max_seq))
            .max()
            .map(|max| {
                max.checked_add(1)
                    .ok_or_else(|| io::Error::other("sequence number overflowed"))
            })
            .transpose()?
            .unwrap_or_default();

        Ok(Self {
            inner: RwLock::new(Inner {
                map,
                wal,
                sstables,
                base_path: path.as_ref().to_path_buf(),
                next_sstable_id,
                next_seq,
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
    /// Returns `Err` if an SSTable can't be read or is corrupted, or if the internal lock is
    /// poisoned by a prior panic.
    pub fn get(&self, key: &[u8]) -> io::Result<Option<Vec<u8>>> {
        self.inner
            .read()
            .map_err(poisoned)
            .and_then(|inner| inner.look_up(key))
    }

    /// Deletes `key`, returning its previous value if it had one. Appended to the write-ahead log
    /// and `fsync`'d before applied to the in-memory map, so it's durable once this returns.
    ///
    /// # Errors
    ///
    /// Returns `Err` if an SSTable can't be read or is corrupted while looking up the previous
    /// value, if the write-ahead log append or its `fsync` fails, or if the internal lock is
    /// poisoned by a prior panic.
    pub fn delete(&self, key: &[u8]) -> io::Result<Option<Vec<u8>>> {
        let mut inner = self.inner.write().map_err(poisoned)?;
        let previous = inner.look_up(key)?;

        inner.apply(vec![Op::Delete(key.to_vec())])?;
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
            Ok(())
        } else {
            self.inner.write().map_err(poisoned)?.apply(batch.ops)
        }
    }

    /// Returns every live entry in `[start, end)` in key order, merged across the in-memory map
    /// and every flushed table, with the newest entries taking priority.
    ///
    /// # Errors
    ///
    /// Returns `Err` if an SSTable can't be read or is corrupted, or if the internal lock is
    /// poisoned by a prior panic.
    pub fn scan(&self, start: &[u8], end: &[u8]) -> io::Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let inner = self.inner.read().map_err(poisoned)?;

        // Iterate through tables oldest to newest, followed by the in-memory map last, so each
        // newer source's entries (including tombstones) overwrite any older source's entries for
        // the same keys
        let merged: BTreeMap<_, _> = inner
            .sstables
            .iter()
            .flat_map(|sstable| sstable.scan(start, end))
            .map_ok(|entry| (entry.key().to_vec(), entry.op))
            .chain(
                inner
                    .map
                    .range((Bound::Included(start.to_vec()), Bound::Excluded(end.to_vec())))
                    .map(|(key, entry)| Ok((key.clone(), entry.op.clone()))),
            )
            .try_collect()?;

        drop(inner);

        Ok(merged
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
        SsTable::write(&path, &inner.map.values().cloned().collect_vec())?;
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
    /// Returns `Err` if an old table can't be read or is corrupted, if the merged table can't be
    /// written, if an old table's file can't be removed, if the store's directory can't be synced,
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
            // Merge all old SSTables
            .flat_map(SsTable::entries)
            .map_ok(|entry| (entry.key().to_vec(), entry))
            // Older ops with the same key are shadowed by newer ops
            .try_collect::<_, BTreeMap<_, _>, _>()?
            .into_values()
            // No need to keep tombstone-only entries
            .filter(|entry| matches!(entry.op, Op::Put(..)))
            .collect_vec();

        let compacted = (!merged.is_empty())
            .then(|| {
                let path = inner.next_sstable_path()?;
                SsTable::write(&path, &merged)?;
                SsTable::open(&path)
            })
            .transpose()?;

        // Remove old tables oldest first, making each removal durable before the next, so a crash
        // partway through only ever leaves the newest old tables, whose tombstones still shadow
        // correctly. This costs one directory `fsync` per table, which a manifest recording the
        // change to the table set as a single atomic record would make unnecessary.
        for old in &inner.sstables {
            fs::remove_file(old.path())?;
            old.path().sync_parent_dir()?;
        }

        inner.sstables = compacted.into_iter().collect();
        drop(inner);

        Ok(())
    }

    /// Finds every SSTable left over from a prior run for the store at `base_path`, i.e. every
    /// sibling file named `<base_path>.sst.<id>`, sorted oldest (lowest ID) first.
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
                        format!("store path has no file name: {}", base_path.display()),
                    )
                })?
                .to_str()
                .ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidInput,
                        format!(
                            "store path's file name is not valid UTF-8: {}",
                            base_path.display()
                        ),
                    )
                })?
        );

        fs::read_dir(base_path.parent_dir())?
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
}

fn poisoned<T>(_: PoisonError<T>) -> io::Error { io::Error::other("lock poisoned") }

#[cfg(test)]
mod tests {
    use {
        super::*,
        std::{assert_matches, sync::Arc, thread},
    };

    /// Guarantees at compile time that `Store` is `Send` and `Sync`.
    const _: () = {
        const fn is_send_and_sync<T: Send + Sync>() {}
        is_send_and_sync::<Store>();
    };

    /// Creates a temporary directory and opens a `Store` at path `wal.log` relative to that
    /// directory, returning the directory, the path used for the `Store`, and the `Store` itself.
    /// The directory is deleted when dropped, so it should be bound and held as long as it is
    /// needed even if not used directly.
    fn open_temp() -> io::Result<(tempfile::TempDir, PathBuf, Store)> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("wal.log");
        let store = Store::open(&path)?;
        Ok((dir, path, store))
    }

    #[test]
    fn get_returns_none_for_missing_key() -> io::Result<()> {
        let (_dir, _, store) = open_temp()?;
        assert_eq!(store.get(b"a")?, None);
        Ok(())
    }

    #[test]
    fn put_then_get_returns_value() -> io::Result<()> {
        let (_dir, _, store) = open_temp()?;
        store.put(b"a".to_vec(), b"1".to_vec())?;
        assert_eq!(store.get(b"a")?, Some(b"1".to_vec()));
        Ok(())
    }

    #[test]
    fn put_overwrites_existing_value() -> io::Result<()> {
        let (_dir, _, store) = open_temp()?;
        store.put(b"a".to_vec(), b"1".to_vec())?;
        store.put(b"a".to_vec(), b"2".to_vec())?;
        assert_eq!(store.get(b"a")?, Some(b"2".to_vec()));
        Ok(())
    }

    #[test]
    fn delete_removes_key_and_returns_old_value() -> io::Result<()> {
        let (_dir, _, store) = open_temp()?;
        store.put(b"a".to_vec(), b"1".to_vec())?;
        assert_eq!(store.delete(b"a")?, Some(b"1".to_vec()));
        assert_eq!(store.get(b"a")?, None);
        Ok(())
    }

    #[test]
    fn delete_of_missing_key_returns_none() -> io::Result<()> {
        let (_dir, _, store) = open_temp()?;
        assert_eq!(store.delete(b"a")?, None);
        Ok(())
    }

    #[test]
    fn write_applies_mixed_ops_in_one_batch() -> io::Result<()> {
        let (_dir, _, store) = open_temp()?;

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
        let (_dir, _, store) = open_temp()?;
        store.put(b"c".to_vec(), b"3".to_vec())?;
        store.put(b"a".to_vec(), b"1".to_vec())?;
        store.put(b"b".to_vec(), b"2".to_vec())?;
        store.put(b"d".to_vec(), b"4".to_vec())?;

        assert_eq!(
            store.scan(b"a", b"d")?,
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
        let (_dir, _, store) = open_temp()?;
        store.put(b"a".to_vec(), b"1".to_vec())?;
        assert_eq!(store.scan(b"x", b"y")?, [] as [(Vec<u8>, Vec<u8>); 0]);
        Ok(())
    }

    #[test]
    fn reopening_replays_prior_writes() -> io::Result<()> {
        let (_dir, path, store) = open_temp()?;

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
        let (_dir, _, store) = open_temp()?;
        store.flush()?;
        assert_eq!(store.get(b"a")?, None);
        Ok(())
    }

    #[test]
    fn get_still_finds_a_value_after_flush() -> io::Result<()> {
        let (_dir, _, store) = open_temp()?;
        store.put(b"a".to_vec(), b"1".to_vec())?;
        store.flush()?;
        assert_eq!(store.get(b"a")?, Some(b"1".to_vec()));
        Ok(())
    }

    #[test]
    fn delete_after_flush_shadows_the_flushed_value() -> io::Result<()> {
        let (_dir, _, store) = open_temp()?;
        store.put(b"a".to_vec(), b"1".to_vec())?;
        store.flush()?;
        assert_eq!(store.delete(b"a")?, Some(b"1".to_vec()));
        assert_eq!(store.get(b"a")?, None);
        Ok(())
    }

    #[test]
    fn put_after_flush_shadows_the_flushed_value() -> io::Result<()> {
        let (_dir, _, store) = open_temp()?;
        store.put(b"a".to_vec(), b"1".to_vec())?;
        store.flush()?;
        store.put(b"a".to_vec(), b"2".to_vec())?;
        assert_eq!(store.get(b"a")?, Some(b"2".to_vec()));
        Ok(())
    }

    #[test]
    fn scan_merges_flushed_and_live_data() -> io::Result<()> {
        let (_dir, _, store) = open_temp()?;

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
        let (_dir, _, store) = open_temp()?;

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
        let (_dir, path, store) = open_temp()?;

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
        let (_dir, path, store) = open_temp()?;

        // First run leaves one flushed table behind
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
            "flushing after reopen should add a new table file, not overwrite the old one"
        );

        Ok(())
    }

    #[test]
    fn delete_after_flush_stays_deleted_across_reopen() -> io::Result<()> {
        let (_dir, path, store) = open_temp()?;

        // The value lands in a flushed table, then gets deleted afterward with nothing to supersede
        // it. Only a tombstone carried into the reopened map can shadow the stale value still
        // sitting in that table.
        store.put(b"a".to_vec(), b"1".to_vec())?;
        store.flush()?;
        store.delete(b"a")?;
        drop(store);

        let reopened = Store::open(&path)?;
        assert_eq!(reopened.get(b"a")?, None);

        Ok(())
    }

    #[test]
    fn torn_temp_table_left_by_crash_is_ignored_then_replaced() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("wal.log");

        // Simulates a crash partway through writing the first table, before it was renamed into
        // place
        let torn = dir.path().join("wal.log.sst.0.tmp");
        fs::write(&torn, b"torn")?;

        let store = Store::open(&path)?;
        assert!(store.inner.read().map_err(poisoned)?.sstables.is_empty());

        // The next flush reuses ID 0, so it writes over the torn temp file and renames it away
        store.put(b"a".to_vec(), b"1".to_vec())?;
        store.flush()?;
        drop(store);

        assert_eq!(Store::open(&path)?.get(b"a")?, Some(b"1".to_vec()));
        assert_matches!(fs::metadata(&torn), Err(e) if e.kind() == io::ErrorKind::NotFound);

        Ok(())
    }

    #[test]
    fn flush_truncates_the_wal() -> io::Result<()> {
        let (_dir, path, store) = open_temp()?;

        store.put(b"a".to_vec(), b"1".to_vec())?;
        store.flush()?;

        assert_eq!(fs::metadata(&path)?.len(), 0);

        Ok(())
    }

    #[test]
    fn reopening_after_flush_reads_the_value_from_the_reloaded_table() -> io::Result<()> {
        let (_dir, path, store) = open_temp()?;

        // With the WAL truncated by the flush, the only durable copy of `a` is in the reloaded
        // table, so this exercises the SSTable read path rather than being shadowed by a
        // WAL-replayed map
        store.put(b"a".to_vec(), b"1".to_vec())?;
        store.flush()?;
        drop(store);

        let reopened = Store::open(&path)?;
        assert_eq!(reopened.get(b"a")?, Some(b"1".to_vec()));

        Ok(())
    }

    #[test]
    fn a_flushed_tombstone_shadows_an_older_flushed_value_across_reopen() -> io::Result<()> {
        let (_dir, path, store) = open_temp()?;

        // Both the value and the delete that shadows it get flushed (and their WAL records
        // truncated), so this relies entirely on newest entries shadowing older ones for reloaded
        // tables, not on any tombstone surviving in the WAL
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
        let (_dir, _, store) = open_temp()?;
        store.compact()?;
        assert_eq!(store.get(b"a")?, None);
        Ok(())
    }

    #[test]
    fn compact_merges_tables_into_one_with_correct_values() -> io::Result<()> {
        let (_dir, _, store) = open_temp()?;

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
                .collect_vec()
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
                "old table file should have been removed"
            );
        }

        Ok(())
    }

    #[test]
    fn compact_drops_tombstones_for_fully_shadowed_keys() -> io::Result<()> {
        let (_dir, _, store) = open_temp()?;

        store.put(b"a".to_vec(), b"1".to_vec())?;
        store.flush()?;
        store.delete(b"a")?;
        store.flush()?;
        store.compact()?;

        assert_eq!(store.get(b"a")?, None);
        assert!(
            store.inner.read().map_err(poisoned)?.sstables.is_empty(),
            "fully deleted key should leave no tables after compaction"
        );

        Ok(())
    }

    #[test]
    fn compact_lets_a_newer_value_survive_an_older_tombstone() -> io::Result<()> {
        let (_dir, _, store) = open_temp()?;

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
            "a live value should survive compaction as one table"
        );

        Ok(())
    }

    #[test]
    fn batch_ops_get_consecutive_seqs_in_batch_order() -> io::Result<()> {
        let (_dir, _, store) = open_temp()?;

        store.put(b"a".to_vec(), b"1".to_vec())?;
        store.write(
            WriteBatch::new()
                .put(b"b", b"2")
                .delete(b"a")
                .put(b"c", b"3"),
        )?;

        let inner = store.inner.read().map_err(poisoned)?;

        // The map iterates in key order (a, b, c), not write order
        assert_eq!(inner.map.values().map(|entry| entry.seq).collect_array(), Some([2, 1, 3]));
        assert_eq!(inner.next_seq, 4);

        Ok(())
    }

    #[test]
    fn next_seq_is_recovered_from_the_wal() -> io::Result<()> {
        let (_dir, path, store) = open_temp()?;

        store.put(b"a".to_vec(), b"1".to_vec())?;
        store.put(b"b".to_vec(), b"2".to_vec())?;
        drop(store);

        assert_eq!(Store::open(&path)?.inner.read().map_err(poisoned)?.next_seq, 2);

        Ok(())
    }

    #[test]
    fn next_seq_is_recovered_from_sstables_after_the_wal_is_truncated() -> io::Result<()> {
        let (_dir, path, store) = open_temp()?;

        store.put(b"a".to_vec(), b"1".to_vec())?;
        store.put(b"b".to_vec(), b"2".to_vec())?;
        store.flush()?;
        drop(store);

        assert_eq!(Store::open(&path)?.inner.read().map_err(poisoned)?.next_seq, 2);

        Ok(())
    }

    #[test]
    fn next_seq_is_recovered_from_the_wal_and_sstables_together() -> io::Result<()> {
        let (_dir, path, store) = open_temp()?;

        store.put(b"a".to_vec(), b"1".to_vec())?;
        store.flush()?;
        store.put(b"b".to_vec(), b"2".to_vec())?;
        store.put(b"c".to_vec(), b"3".to_vec())?;
        drop(store);

        assert_eq!(Store::open(&path)?.inner.read().map_err(poisoned)?.next_seq, 3);

        Ok(())
    }

    #[test]
    fn concurrent_reader_never_observes_a_partially_applied_batch() -> io::Result<()> {
        const ITERATIONS: u32 = 200;

        let (_dir, _, store) = open_temp()?;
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
                        "reader observed a partially applied batch (saw {} of 3 keys)",
                        entries.len()
                    );

                    assert!(
                        entries.iter().map(|(_, v)| v).all_equal(),
                        "reader observed a partially applied batch: {entries:?}",
                    );
                }

                Ok(())
            })
        };

        writer
            .join()
            .map_err(|_| io::Error::other("writer thread panicked"))??;

        reader
            .join()
            .map_err(|_| io::Error::other("reader thread panicked"))??;

        Ok(())
    }
}
