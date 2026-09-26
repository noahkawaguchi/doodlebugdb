use {
    crate::{
        Mutate as _, WithChecksum as _, compare_checksums,
        framing::{self, Entry},
        read_u32_le,
    },
    itertools::Itertools as _,
    std::{
        fs::{self, File},
        io::{self, Cursor, Write as _},
        iter,
        path::{Path, PathBuf},
        slice,
    },
};

const CHECKSUM_LEN: usize = size_of::<u32>();

/// An immutable, sorted, on-disk table of key-value entries, checksummed as a whole and verified
/// once at `open`, then held in memory for the table's lifetime.
///
/// - File framing: `[entry]*[checksum: u32 LE]`
/// - Entry framing: `[seq: u64 LE][tag: u8][key_len: u32 LE][key][value_len: u32 LE][value]`
/// - `DELETE` entries (tombstones) omit the value fields
/// - `checksum` is the CRC-32C of every entry byte in the file
#[cfg_attr(test, derive(Debug))]
pub(crate) struct SsTable {
    path: PathBuf,
    entries: Vec<Entry>,
}

impl SsTable {
    /// Writes `entries` (must already be sorted by key) to a new file at `path`, `fsync`ing before
    /// returning.
    ///
    /// # Errors
    ///
    /// Returns `Err` if the file can't be created or the write/`fsync` fails.
    pub(crate) fn write(path: impl AsRef<Path>, entries: &[Entry]) -> io::Result<()> {
        let payload = entries
            .iter()
            .try_fold(Vec::new(), |acc, entry| {
                acc.try_mutate(|a| entry.framed_bytes().map(|framed| a.extend(framed)))
            })?
            .with_checksum();

        File::create(path)?
            .try_mutate(|f| f.write_all(&payload))?
            .try_mutate(|f| f.sync_data())
            .map(|_| ())
    }

    /// Opens the table at `path`, verifying its checksum and parsing every entry into memory.
    ///
    /// # Errors
    ///
    /// Returns `Err` if the file can't be read, is too short to contain a checksum, or its
    /// checksum doesn't match its contents.
    pub(crate) fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        let bytes = fs::read(&path)?;

        let payload_len = bytes
            .len()
            .checked_sub(CHECKSUM_LEN)
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "SSTable is too short to contain a checksum",
                )
            })?
            .try_into()
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;

        let mut cursor = Cursor::new(bytes);
        let mut checksum = 0u32;

        let entries = iter::from_fn(|| {
            (cursor.position() < payload_len)
                .then(|| framing::read_entry(&mut cursor, &mut checksum))
        })
        .try_collect()?;

        compare_checksums(read_u32_le(&mut cursor)?, checksum, "SSTable")?;

        Ok(Self { path: path.as_ref().to_path_buf(), entries })
    }

    /// The path this table was opened from, e.g. so a compaction can remove the file once its
    /// entries have been folded into a new table.
    pub(crate) fn path(&self) -> &Path { &self.path }

    /// Returns the entry for `key`, either a value or a tombstone, if this table contains one.
    #[must_use]
    pub(crate) fn get(&self, key: &[u8]) -> Option<&Entry> {
        self.entries.iter().find(|entry| entry.key() == key)
    }

    /// Returns the highest sequence number of any entry in this table, or `None` if it's empty.
    pub(crate) fn max_seq(&self) -> Option<u64> { self.entries.iter().map(|entry| entry.seq).max() }

    /// Returns every entry (both values and tombstones) in `[start, end)` in key order (by
    /// convention of having been written in key order).
    pub(crate) fn scan(&self, start: &[u8], end: &[u8]) -> impl Iterator<Item = &Entry> {
        self.entries
            .iter()
            .skip_while(|entry| entry.key() < start)
            .take_while(|entry| entry.key() < end)
    }
}

impl<'a> IntoIterator for &'a SsTable {
    type Item = &'a Entry;
    type IntoIter = slice::Iter<'a, Entry>;

    /// Creates an iterator over every entry (both values and tombstones) in key order (by
    /// convention of having been written in key order).
    fn into_iter(self) -> Self::IntoIter { self.entries.iter() }
}

#[cfg(test)]
mod tests {
    use {super::*, std::assert_matches};

    fn temp_path() -> io::Result<(tempfile::TempDir, PathBuf)> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("table.sst");
        Ok((dir, path))
    }

    #[test]
    fn get_returns_none_for_missing_key() -> io::Result<()> {
        let (_dir, path) = temp_path()?;
        SsTable::write(&path, &[Entry::put(0, b"a", b"1")])?;

        let table = SsTable::open(&path)?;
        assert_eq!(table.get(b"z"), None);

        Ok(())
    }

    #[test]
    fn get_returns_the_matching_entry() -> io::Result<()> {
        let (_dir, path) = temp_path()?;

        SsTable::write(
            &path,
            &[Entry::put(5, b"a", b"1"), Entry::delete(3, b"b"), Entry::put(7, b"c", b"3")],
        )?;

        let table = SsTable::open(&path)?;
        assert_eq!(table.get(b"a"), Some(&Entry::put(5, b"a", b"1")));
        assert_eq!(table.get(b"b"), Some(&Entry::delete(3, b"b")));
        assert_eq!(table.get(b"c"), Some(&Entry::put(7, b"c", b"3")));

        Ok(())
    }

    #[test]
    fn max_seq_is_the_highest_seq_regardless_of_key_order() -> io::Result<()> {
        let (_dir, path) = temp_path()?;

        SsTable::write(
            &path,
            &[Entry::put(4, b"a", b"1"), Entry::delete(9, b"b"), Entry::put(2, b"c", b"3")],
        )?;

        assert_eq!(SsTable::open(&path)?.max_seq(), Some(9));

        Ok(())
    }

    #[test]
    fn max_seq_of_an_empty_table_is_none() -> io::Result<()> {
        let (_dir, path) = temp_path()?;
        SsTable::write(&path, &[])?;
        assert_eq!(SsTable::open(&path)?.max_seq(), None);
        Ok(())
    }

    #[test]
    fn scan_is_ordered_and_half_open() -> io::Result<()> {
        let (_dir, path) = temp_path()?;

        SsTable::write(
            &path,
            &[
                Entry::put(0, b"a", b"1"),
                Entry::put(1, b"b", b"2"),
                Entry::put(2, b"c", b"3"),
                Entry::put(3, b"d", b"4"),
            ],
        )?;

        let table = SsTable::open(&path)?;
        let results = table.scan(b"a", b"d").collect::<Vec<_>>();

        assert_eq!(
            results,
            [&Entry::put(0, b"a", b"1"), &Entry::put(1, b"b", b"2"), &Entry::put(2, b"c", b"3")]
        );

        Ok(())
    }

    #[test]
    fn scan_over_empty_range_yields_nothing() -> io::Result<()> {
        let (_dir, path) = temp_path()?;
        SsTable::write(&path, &[Entry::put(0, b"a", b"1")])?;

        let table = SsTable::open(&path)?;
        assert_eq!(table.scan(b"x", b"y").next(), None);

        Ok(())
    }

    #[test]
    fn scan_includes_tombstones() -> io::Result<()> {
        let (_dir, path) = temp_path()?;
        SsTable::write(&path, &[Entry::put(0, b"a", b"1"), Entry::delete(1, b"b")])?;

        let table = SsTable::open(&path)?;
        let results = table.scan(b"a", b"c").collect::<Vec<_>>();
        assert_eq!(results, [&Entry::put(0, b"a", b"1"), &Entry::delete(1, b"b")]);

        Ok(())
    }

    #[test]
    fn open_rejects_a_corrupted_table() -> io::Result<()> {
        let (_dir, path) = temp_path()?;
        SsTable::write(&path, &[Entry::put(0, b"a", b"1")])?;

        fs::write(
            &path,
            fs::read(&path)?.mutate(|bytes| {
                if let Some(byte) = bytes.first_mut() {
                    *byte ^= 0xFF;
                }
            }),
        )?;

        assert_matches!(SsTable::open(&path), Err(e) if e.kind() == io::ErrorKind::InvalidData);

        Ok(())
    }
}
