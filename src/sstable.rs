use {
    crate::{
        LeNum as _, Mutate as _, WithChecksum as _, compare_checksums,
        framing::{self, Entry},
        sync_parent_dir,
    },
    itertools::Itertools as _,
    std::{
        error::Error,
        fs::{self, File},
        io::{self, Cursor, Read, Write as _},
        iter, mem,
        os::unix::fs::FileExt as _,
        path::{Path, PathBuf},
    },
};

const CHECKSUM_LEN: usize = size_of::<u32>();

/// A data block is closed once it holds at least this many bytes of entries, so a block can exceed
/// it by up to one entry.
const BLOCK_TARGET_LEN: usize = 4096;

/// Identifies a file as an SSTable. Written last, so a table torn before its footer was fully
/// written is rejected before any other field is trusted.
const MAGIC: u64 = 0xD00D_1EB0_6DB5_57AB;

/// Bumped whenever the file format changes, so a table in an older format is rejected clearly
/// rather than misparsed.
const FORMAT_VERSION: u16 = 1;

/// The length of the footer's trailer: `version`, `checksum`, and `magic`. The trailer is laid out
/// the same in every format version, so it can always be found at the end of the file and read
/// before relying on anything else about the footer's layout.
const FOOTER_TRAILER_LEN: usize = size_of::<u16>() + CHECKSUM_LEN + size_of::<u64>();

const _: () = assert!(FOOTER_TRAILER_LEN == 14, "Trailer length must not change between versions");

/// The length of the footer's fields specific to this format version: `index_offset`,
/// `index_len`, and `max_seq`.
const FOOTER_FIELDS_LEN: usize = size_of::<u64>() + size_of::<u32>() + size_of::<u64>();

/// The length of the part of the footer covered by its checksum: its fields and `version`.
const FOOTER_CHECKSUMMED_LEN: usize = FOOTER_FIELDS_LEN + size_of::<u16>();

/// The length of the whole footer: its fields and its trailer.
const FOOTER_LEN: usize = FOOTER_FIELDS_LEN + FOOTER_TRAILER_LEN;

/// The same as `FOOTER_LEN`, but cast to a `u64` at compile time.
const FOOTER_LEN_U64: u64 = FOOTER_LEN as _;

/// An immutable, sorted, on-disk table of key-value entries, split into checksummed blocks. Only
/// the footer and index are read and verified at `open` and held in memory. Each data block is read
/// from disk and verified whenever a lookup or scan reaches it.
///
/// - File framing: `[data block]*[index block][footer]`
///   - Data block framing: `[entry]*[checksum: u32]`
///     - Entry framing: `[seq: u64][tag: u8][key_len: u32][key][value_len: u32][value]`
///       - Delete entries omit the value fields
///   - Index block framing: `[block handle]*[checksum: u32]`, with one handle per data block, in
///     order
///     - Block handle framing: `[last_key_len: u32][last_key][offset: u64][len: u32]`, where
///       `offset` and `len` span the whole data block, including its checksum
///   - Footer framing: `[index_offset: u64][index_len: u32][max_seq: u64][version: u16][checksum:
///     u32][magic: u64]`
/// - Each `checksum` is the CRC-32C of every preceding byte in its block or footer
/// - All scalars are little endian
#[cfg_attr(test, derive(Debug))]
pub(crate) struct SsTable {
    /// Where the table lives on disk, kept so compaction can remove the file.
    path: PathBuf,
    /// Held open for the table's lifetime so data blocks can be read on demand.
    file: File,
    /// One handle per data block, in key order.
    index: Vec<BlockHandle>,
    /// The highest sequence number of any entry in the table, read from the footer.
    max_seq: u64,
}

impl SsTable {
    /// Writes `entries` (must be nonempty and already sorted by key) to a new file at `path`. The
    /// file appears at `path` either complete or not at all, and is durable once this returns.
    ///
    /// # Errors
    ///
    /// Returns `Err` if `entries` is empty, if the table is too large for its offsets and lengths
    /// to fit their fields, or if the file can't be created, written, renamed, or fsync'd.
    pub(crate) fn write(path: impl AsRef<Path>, entries: &[Entry]) -> io::Result<()> {
        let max_seq = entries
            .iter()
            .map(|entry| entry.seq)
            .max()
            .ok_or_else(|| invalid_input("Can't write an empty SSTable"))?;

        let mut file_bytes = Vec::new();
        let mut index = Vec::new();
        let mut block = Vec::new();

        for (position, entry) in entries.iter().with_position() {
            block.extend(entry.framed_bytes()?);

            // Close the block once it's full, or once there are no entries left to fill it
            if block.len() >= BLOCK_TARGET_LEN || position.is_last() {
                let block_bytes = mem::take(&mut block).with_checksum();

                let handle = BlockHandle {
                    last_key: entry.key().to_vec(),
                    offset: u64::try_from(file_bytes.len()).map_err(invalid_input)?,
                    len: u32::try_from(block_bytes.len()).map_err(invalid_input)?,
                };

                index.extend(handle.framed_bytes()?);
                file_bytes.extend(block_bytes);
            }
        }

        let index_bytes = index.with_checksum();

        let footer = Footer {
            index_offset: u64::try_from(file_bytes.len()).map_err(invalid_input)?,
            index_len: u32::try_from(index_bytes.len()).map_err(invalid_input)?,
            max_seq,
        };

        file_bytes.extend(index_bytes);
        file_bytes.extend(footer.to_bytes());

        // Create and fsync a temp file at `path` + `".tmp"` before renaming it to `path`, so any
        // partial write is confined to the temp file, and a crash at any point leaves either no
        // file at `path` or a complete one, never a torn one

        let tmp_path = path.as_ref().with_added_extension("tmp");

        // Overwrite the existing `.tmp` file if the operation previously crashed here
        File::create(&tmp_path)?
            .try_mutate(|f| f.write_all(&file_bytes))?
            .try_mutate(|f| f.sync_data())?;

        // The rename is atomic, but only durable once the parent directory is fsync'd
        fs::rename(&tmp_path, path.as_ref())?;
        sync_parent_dir(path.as_ref())
    }

    /// Opens the table at `path`, reading and verifying its footer and index. Data blocks are left
    /// on disk until a lookup or scan reaches them.
    ///
    /// # Errors
    ///
    /// Returns `Err` if the file can't be opened or read, if its footer is missing, torn, or from
    /// an unsupported format version, or if the footer's or index's checksum doesn't match.
    pub(crate) fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        let file = File::open(&path)?;

        let footer_offset = file
            .metadata()?
            .len()
            .checked_sub(FOOTER_LEN_U64)
            .ok_or_else(|| invalid_data("SSTable is too short to contain a footer"))?;

        let footer = Footer::parse(&read_at(&file, footer_offset, FOOTER_LEN, "SSTable footer")?)?;
        let index = footer.read_index(&file)?;

        Ok(Self { path: path.as_ref().to_path_buf(), file, index, max_seq: footer.max_seq })
    }

    /// The path this table was opened from, e.g. so a compaction can remove the file once its
    /// entries have been folded into a new table.
    pub(crate) fn path(&self) -> &Path { &self.path }

    /// Returns the entry for `key`, either a value or a tombstone, if this table contains one.
    /// Reads at most one data block.
    ///
    /// # Errors
    ///
    /// Returns `Err` if the block that could hold `key` can't be read, its checksum doesn't match,
    /// or it doesn't match its index handle.
    pub(crate) fn get(&self, key: &[u8]) -> io::Result<Option<Entry>> {
        // The first block whose last key is at or after `key` is the only one that could hold it
        self.index
            .get(
                self.index
                    .partition_point(|handle| handle.last_key.as_slice() < key),
            )
            .map(|handle| handle.read_block(&self.file))
            .transpose()
            .map(|maybe_entries| {
                maybe_entries
                    .and_then(|entries| entries.into_iter().find(|entry| entry.key() == key))
            })
    }

    /// Returns the highest sequence number of any entry in this table.
    pub(crate) const fn max_seq(&self) -> u64 { self.max_seq }

    /// Returns every entry (both values and tombstones) in `[start, end)` in key order (by
    /// convention of having been written in key order). Starts at the first block that could hold
    /// `start`, and reads each block only once iteration reaches it.
    ///
    /// Yields `Err` if a block can't be read, its checksum doesn't match, or it doesn't match its
    /// index handle.
    pub(crate) fn scan(&self, start: &[u8], end: &[u8]) -> impl Iterator<Item = io::Result<Entry>> {
        self.index
            .get(
                self.index
                    .partition_point(|handle| handle.last_key.as_slice() < start)..,
            )
            .unwrap_or_default()
            .iter()
            .map(|handle| handle.read_block(&self.file))
            .flatten_ok()
            .skip_while(|entry_res| entry_res.as_ref().is_ok_and(|entry| entry.key() < start))
            .take_while(|entry_res| entry_res.as_ref().map_or(true, |entry| entry.key() < end))
    }

    /// Returns every entry (both values and tombstones) in key order (by convention of having been
    /// written in key order), reading each block only once iteration reaches it.
    ///
    /// Yields `Err` if a block can't be read, its checksum doesn't match, or it doesn't match its
    /// index handle.
    pub(crate) fn entries(&self) -> impl Iterator<Item = io::Result<Entry>> {
        self.index
            .iter()
            .map(|handle| handle.read_block(&self.file))
            .flatten_ok()
    }
}

/// Locates a single data block within the file, along with the last key it holds.
#[cfg_attr(test, derive(Debug))]
struct BlockHandle {
    /// The greatest key in the block, so a lookup can tell which block could hold a key without
    /// reading any of them.
    last_key: Vec<u8>,
    /// Where the block starts, in bytes from the start of the file.
    offset: u64,
    /// The length of the block in bytes, including its trailing checksum.
    len: u32,
}

impl BlockHandle {
    /// Creates an iterator over the bytes of the length-prefixed last key, the offset, and the
    /// length.
    fn framed_bytes(&self) -> io::Result<impl Iterator<Item = u8>> {
        framing::len_prefixed(&self.last_key).map(|key_bytes| {
            key_bytes
                .chain(self.offset.to_le_bytes())
                .chain(self.len.to_le_bytes())
        })
    }

    /// Reads a single handle, folding its bytes into `checksum`.
    fn read(reader: &mut impl Read, checksum: &mut u32) -> io::Result<Self> {
        let last_key = framing::read_frame(reader, checksum)?;

        let offset = u64::read_from(reader)?;
        *checksum = crc32c::crc32c_append(*checksum, &offset.to_le_bytes());

        let len = u32::read_from(reader)?;
        *checksum = crc32c::crc32c_append(*checksum, &len.to_le_bytes());

        Ok(Self { last_key, offset, len })
    }

    /// Reads, verifies, and parses the block this handle points to within `file`, checking that its
    /// last entry's key matches the handle's.
    fn read_block(&self, file: &File) -> io::Result<Vec<Entry>> {
        let entries =
            read_checksummed(file, self.offset, self.len, "SSTable block", framing::read_entry)?;

        // Lookups will rely on the index to decide which block could hold a key, so the index must
        // agree with what each block actually holds
        (entries.last().map(Entry::key) == Some(self.last_key.as_slice()))
            .then_some(entries)
            .ok_or_else(|| invalid_data("SSTable index doesn't match the block it points to"))
    }
}

/// The fixed-length trailer of the file, locating the index block and recording table-wide
/// metadata.
struct Footer {
    /// Where the index block starts, in bytes from the start of the file.
    index_offset: u64,
    /// The length of the index block in bytes, including its trailing checksum.
    index_len: u32,
    /// The highest sequence number of any entry in the table, stored here so it can be recovered
    /// at `open` without reading any data blocks.
    max_seq: u64,
}

impl Footer {
    fn to_bytes(&self) -> Vec<u8> {
        self.index_offset
            .to_le_bytes()
            .into_iter()
            .chain(self.index_len.to_le_bytes())
            .chain(self.max_seq.to_le_bytes())
            .chain(FORMAT_VERSION.to_le_bytes())
            .collect::<Vec<_>>()
            .with_checksum()
            .mutate(|bytes| bytes.extend(MAGIC.to_le_bytes()))
    }

    /// Parses the footer at the end of `bytes`. Reads the trailer first, checking the magic number
    /// and the format version, then verifies the checksum and parses the fields.
    fn parse(bytes: &[u8]) -> io::Result<Self> {
        fn too_short() -> io::Error { invalid_data("SSTable is too short to contain a footer") }

        let mut trailer = bytes
            .len()
            .checked_sub(FOOTER_TRAILER_LEN)
            .and_then(|start| bytes.get(start..))
            .ok_or_else(too_short)?;

        let version = u16::read_from(&mut trailer)?;
        let checksum = u32::read_from(&mut trailer)?;

        if u64::read_from(&mut trailer)? != MAGIC {
            return Err(invalid_data("SSTable footer is missing or torn (wrong magic number)"));
        }

        // The rest of the footer's layout can differ between format versions, so it can't be
        // relied on until the version is known to be this one
        if version != FORMAT_VERSION {
            return Err(invalid_data(format!(
                "Unsupported SSTable format version: expected {FORMAT_VERSION}, got {version}"
            )));
        }

        let mut checksummed = bytes
            .len()
            .checked_sub(FOOTER_LEN)
            .and_then(|start| bytes.get(start..))
            .and_then(|footer| footer.get(..FOOTER_CHECKSUMMED_LEN))
            .ok_or_else(too_short)?;

        compare_checksums(checksum, crc32c::crc32c(checksummed), "SSTable footer")?;

        let index_offset = u64::read_from(&mut checksummed)?;
        let index_len = u32::read_from(&mut checksummed)?;
        let max_seq = u64::read_from(&mut checksummed)?;

        Ok(Self { index_offset, index_len, max_seq })
    }

    /// Reads, verifies, and parses the index block this footer points to within `file`.
    fn read_index(&self, file: &File) -> io::Result<Vec<BlockHandle>> {
        read_checksummed(
            file,
            self.index_offset,
            self.index_len,
            "SSTable index",
            BlockHandle::read,
        )
    }
}

/// Reads items with `read_item` from the `len` bytes of `file` starting at `offset` until only
/// their trailing checksum is left, then verifies that checksum against every byte read. Since the
/// items to read should be complete, running out of bytes partway through an item means a length
/// field is corrupted, so that is reported as `InvalidData` rather than an `UnexpectedEof`.
fn read_checksummed<T>(
    file: &File,
    offset: u64,
    len: u32,
    location: &str,
    mut read_item: impl FnMut(&mut Cursor<Vec<u8>>, &mut u32) -> io::Result<T>,
) -> io::Result<Vec<T>> {
    let bytes = read_at(file, offset, usize::try_from(len).map_err(invalid_data)?, location)?;

    let payload_len = bytes
        .len()
        .checked_sub(CHECKSUM_LEN)
        .ok_or_else(|| invalid_data(format!("{location} is too short to contain a checksum")))
        .and_then(|len_usize| u64::try_from(len_usize).map_err(invalid_data))?;

    let mut cursor = Cursor::new(bytes);
    let mut checksum = 0u32;

    iter::from_fn(|| {
        (cursor.position() < payload_len).then(|| read_item(&mut cursor, &mut checksum))
    })
    .try_collect()
    .and_then(|items| {
        compare_checksums(u32::read_from(&mut cursor)?, checksum, location).map(|()| items)
    })
    .map_err(|e| {
        if e.kind() == io::ErrorKind::UnexpectedEof {
            invalid_data(format!("{location} has a corrupted length field"))
        } else {
            e
        }
    })
}

/// Reads the `len` bytes of `file` starting at `offset`, without moving any shared file cursor, so
/// concurrent reads of the same table don't interfere with each other.
///
/// # Errors
///
/// Returns error if the read fails. This includes reaching EOF before reading `len` bytes, which is
/// returned as `InvalidData` rather than `UnexpectedEof` because that means the length is
/// incorrect.
fn read_at(file: &File, offset: u64, len: usize, location: &str) -> io::Result<Vec<u8>> {
    vec![0u8; len]
        .try_mutate(|buf| file.read_exact_at(buf, offset))
        .map_err(|e| {
            if e.kind() == io::ErrorKind::UnexpectedEof {
                invalid_data(format!("{location} extends past the end of the file"))
            } else {
                e
            }
        })
}

fn invalid_data(error: impl Into<Box<dyn Error + Send + Sync>>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, error)
}

fn invalid_input(error: impl Into<Box<dyn Error + Send + Sync>>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, error)
}

#[cfg(test)]
mod tests {
    use {super::*, std::assert_matches};

    fn temp_path() -> io::Result<(tempfile::TempDir, PathBuf)> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("table.sst");
        Ok((dir, path))
    }

    /// Enough entries to span several data blocks.
    fn many_entries() -> Vec<Entry> {
        (0..1000u64)
            .map(|i| Entry::put(i, format!("key{i:04}"), format!("value{i:04}")))
            .collect()
    }

    fn flip_byte_at(path: &Path, position: usize) -> io::Result<()> {
        fs::write(
            path,
            fs::read(path)?.mutate(|bytes| {
                if let Some(byte) = bytes.get_mut(position) {
                    *byte ^= 0xFF;
                }
            }),
        )
    }

    #[test]
    fn get_returns_none_for_missing_key() -> io::Result<()> {
        let (_dir, path) = temp_path()?;
        SsTable::write(&path, &[Entry::put(0, b"a", b"1")])?;

        let table = SsTable::open(&path)?;
        assert_eq!(table.get(b"z")?, None);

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
        assert_eq!(table.get(b"a")?, Some(Entry::put(5, b"a", b"1")));
        assert_eq!(table.get(b"b")?, Some(Entry::delete(3, b"b")));
        assert_eq!(table.get(b"c")?, Some(Entry::put(7, b"c", b"3")));

        Ok(())
    }

    #[test]
    fn max_seq_is_the_highest_seq_regardless_of_key_order() -> io::Result<()> {
        let (_dir, path) = temp_path()?;

        SsTable::write(
            &path,
            &[Entry::put(4, b"a", b"1"), Entry::delete(9, b"b"), Entry::put(2, b"c", b"3")],
        )?;

        assert_eq!(SsTable::open(&path)?.max_seq(), 9);

        Ok(())
    }

    #[test]
    fn write_leaves_only_the_final_file_behind() -> io::Result<()> {
        // A successful write should rename the temp file to the final one instead of leaving both
        // behind

        let (dir, path) = temp_path()?;
        SsTable::write(&path, &[Entry::put(0, b"a", b"1")])?;

        assert_eq!(
            fs::read_dir(dir.path())?
                .map(|entry_res| entry_res.map(|entry| entry.path()))
                .try_collect::<_, Vec<_>, _>()?,
            [path]
        );

        Ok(())
    }

    #[test]
    fn write_rejects_an_empty_table() -> io::Result<()> {
        let (_dir, path) = temp_path()?;

        assert_matches!(
            SsTable::write(&path, &[]),
            Err(e) if e.kind() == io::ErrorKind::InvalidInput
        );

        Ok(())
    }

    #[test]
    fn entries_round_trip_across_many_blocks() -> io::Result<()> {
        let (_dir, path) = temp_path()?;
        let entries = many_entries();
        SsTable::write(&path, &entries)?;

        let table = SsTable::open(&path)?;
        let block_count = table.index.len();
        assert!(block_count > 1, "Expected multiple blocks, got {block_count}");

        assert_eq!(table.entries().try_collect::<_, Vec<_>, _>()?, entries);

        Ok(())
    }

    #[test]
    fn get_finds_every_key_across_many_blocks() -> io::Result<()> {
        let (_dir, path) = temp_path()?;
        let entries = many_entries();
        SsTable::write(&path, &entries)?;

        let table = SsTable::open(&path)?;

        for entry in &entries {
            assert_eq!(table.get(entry.key())?.as_ref(), Some(entry));

            // Sorts right after this key, so it falls in the same block or before the next one
            let missing = entry.key().to_vec().mutate(|key| key.push(b'x'));
            assert_eq!(table.get(&missing)?, None);
        }

        Ok(())
    }

    #[test]
    fn get_of_a_key_past_the_last_block_is_none() -> io::Result<()> {
        let (_dir, path) = temp_path()?;
        SsTable::write(&path, &many_entries())?;
        assert_eq!(SsTable::open(&path)?.get(b"zzz")?, None);
        Ok(())
    }

    #[test]
    fn scan_spans_block_boundaries() -> io::Result<()> {
        let (_dir, path) = temp_path()?;
        let entries = many_entries();
        SsTable::write(&path, &entries)?;

        let table = SsTable::open(&path)?;

        assert_eq!(
            table
                .scan(b"key0100", b"key0900")
                .try_collect::<_, Vec<_>, _>()?,
            entries
                .iter()
                .skip(100)
                .take(800)
                .cloned()
                .collect::<Vec<_>>()
        );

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
        let results = table.scan(b"a", b"d").try_collect::<_, Vec<_>, _>()?;

        assert_eq!(
            results,
            [Entry::put(0, b"a", b"1"), Entry::put(1, b"b", b"2"), Entry::put(2, b"c", b"3")]
        );

        Ok(())
    }

    #[test]
    fn scan_over_empty_range_yields_nothing() -> io::Result<()> {
        let (_dir, path) = temp_path()?;
        SsTable::write(&path, &[Entry::put(0, b"a", b"1")])?;

        let table = SsTable::open(&path)?;
        assert_eq!(table.scan(b"x", b"y").next().transpose()?, None);

        Ok(())
    }

    #[test]
    fn scan_includes_tombstones() -> io::Result<()> {
        let (_dir, path) = temp_path()?;
        SsTable::write(&path, &[Entry::put(0, b"a", b"1"), Entry::delete(1, b"b")])?;

        let table = SsTable::open(&path)?;
        let results = table.scan(b"a", b"c").try_collect::<_, Vec<_>, _>()?;
        assert_eq!(results, [Entry::put(0, b"a", b"1"), Entry::delete(1, b"b")]);

        Ok(())
    }

    #[test]
    fn a_corrupted_block_only_fails_reads_that_reach_it() -> io::Result<()> {
        let (_dir, path) = temp_path()?;
        let entries = many_entries();
        SsTable::write(&path, &entries)?;

        // The first byte of the file is part of the first data block's first entry
        flip_byte_at(&path, 0)?;

        // Opening only reads the footer and index, so it doesn't notice
        let table = SsTable::open(&path)?;

        let (first, last) = entries
            .first()
            .zip(entries.last())
            .ok_or_else(|| io::Error::other("Expected nonempty entries"))?;

        assert_matches!(table.get(first.key()), Err(e) if e.kind() == io::ErrorKind::InvalidData);
        assert_eq!(table.get(last.key())?.as_ref(), Some(last));

        assert_matches!(
            table.entries().try_collect::<_, Vec<_>, _>(),
            Err(e) if e.kind() == io::ErrorKind::InvalidData
        );

        Ok(())
    }

    #[test]
    fn open_rejects_a_corrupted_index() -> io::Result<()> {
        let (_dir, path) = temp_path()?;
        SsTable::write(&path, &many_entries())?;

        let bytes = fs::read(&path)?;
        let index_offset =
            usize::try_from(Footer::parse(&bytes)?.index_offset).map_err(invalid_data)?;

        // Skip past the first handle's key length, so the flip lands in its key and must be caught
        // by the checksum rather than by a length running past the end of the index
        flip_byte_at(
            &path,
            index_offset
                .checked_add(size_of::<u32>())
                .ok_or_else(|| io::Error::other("Index offset overflowed"))?,
        )?;

        assert_matches!(SsTable::open(&path), Err(e) if e.kind() == io::ErrorKind::InvalidData);

        Ok(())
    }

    #[test]
    fn open_rejects_future_version_by_version_even_if_footer_layout_changed() -> io::Result<()> {
        let (_dir, path) = temp_path()?;
        SsTable::write(&path, &[Entry::put(0, b"a", b"1")])?;

        let bytes = fs::read(&path)?;

        let (before_trailer, trailer) = bytes
            .len()
            .checked_sub(FOOTER_TRAILER_LEN)
            .and_then(|start| bytes.split_at_checked(start))
            .ok_or_else(|| io::Error::other("Table shorter than a footer trailer"))?;

        // Simulate a future version that added a field to the footer. The checksum stays in the
        // trailer, but it would cover a longer range than this version knows about (and in this
        // case is also stale), so checking it first would report a mismatch. With the version
        // checked first, this is reported as an unsupported version instead.
        fs::write(
            &path,
            before_trailer
                .iter()
                .copied()
                .chain([0xAB; 8]) // Unknown extra field
                .chain(u16::MAX.to_le_bytes()) // v65535
                .chain(trailer.iter().skip(size_of::<u16>()).copied()) // Checksum and magic number
                .collect::<Vec<_>>(),
        )?;

        assert_matches!(SsTable::open(&path), Err(e) if e.to_string().contains("version"));

        Ok(())
    }

    #[test]
    fn open_rejects_a_truncated_footer() -> io::Result<()> {
        let (_dir, path) = temp_path()?;
        SsTable::write(&path, &[Entry::put(0, b"a", b"1")])?;

        let bytes = fs::read(&path)?;
        fs::write(
            &path,
            bytes
                .get(..bytes.len().saturating_sub(1))
                .unwrap_or_default(),
        )?;

        assert_matches!(SsTable::open(&path), Err(e) if e.kind() == io::ErrorKind::InvalidData);

        Ok(())
    }
}
