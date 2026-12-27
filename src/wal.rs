use {
    crate::{
        LeNum as _, WithChecksum as _, compare_checksums,
        framing::{self, Entry},
    },
    itertools::Itertools as _,
    std::{
        collections::BTreeMap,
        fs::{File, OpenOptions},
        io::{self, Read as _, Write as _},
        iter,
        path::Path,
    },
};

/// Written at the start of every record. Bumped whenever the record or entry format changes, so a
/// log in another format is rejected clearly rather than misparsed.
const FORMAT_VERSION: u8 = 2;

/// An append-only, `fsync`'d log of atomic groups of `put`/`delete` operations.
///
/// Every record is a group of one or more operations written and synced to disk as a unit before
/// applying it in memory. On replay, if the tail of the log is torn, the incomplete trailing record
/// is discarded, not partially applied. If a record has an unsupported format version, or if a
/// complete record's checksum doesn't match its contents, replay fails with an error.
///
/// - Record framing: `[version: u8][num_ops: u64][entry]*num_ops[checksum: u32]`
///   - Entry framing: `[seq: u64][tag: u8][key_len: u64][key][value_len: u64][value]`
///     - Delete entries omit the value fields
/// - `checksum` is the CRC-32C of every byte of the record from `version` through the last op
/// - All scalars are little endian
pub(crate) struct Wal {
    file: File,
}

impl Wal {
    /// Opens the log file at `path`, creating it if it doesn't exist.
    pub(crate) fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        OpenOptions::new()
            .create(true)
            .read(true)
            .append(true)
            .open(path)
            .map(|file| Self { file })
    }

    /// Replays every record in the log, in order, producing the final entry (value or tombstone)
    /// per key it represents. A tombstone is kept so a caller merging this against an older data
    /// source (e.g. a flushed SSTable) can tell "deleted" apart from "never touched" and shadow
    /// the older source correctly. Meant to be called once, right after `open`.
    pub(crate) fn replay(&mut self) -> io::Result<BTreeMap<Vec<u8>, Entry>> {
        iter::from_fn(|| {
            let mut version = [0u8; 1];

            match self.file.read(&mut version) {
                Err(e) => return Some(Err(e)),
                Ok(0) => return None,
                Ok(_) => {}
            }

            if version[0] != FORMAT_VERSION {
                return Some(Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "unsupported WAL format version: expected {FORMAT_VERSION}, got {}",
                        version[0]
                    ),
                )));
            }

            match self.read_record_body(version[0]) {
                Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => None,
                Err(e) => Some(Err(e)),
                Ok(ops) => Some(Ok(ops)),
            }
        })
        .try_collect()
        .map(|op_vecs: Vec<_>| {
            op_vecs
                .into_iter()
                .flatten()
                .map(|entry| (entry.key().to_vec(), entry))
                .collect()
        })
    }

    /// Appends `entries` as a single record and `fsync`s it before returning, so the whole group is
    /// durable together or not at all.
    pub(crate) fn append(&mut self, entries: &[Entry]) -> io::Result<()> {
        let num_ops = u64::try_from(entries.len())
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;

        let framed_ops = entries
            .iter()
            .map(Entry::framed_bytes)
            .try_collect::<_, Vec<_>, _>()?
            .into_iter()
            .flatten();

        let record = iter::once(FORMAT_VERSION)
            .chain(num_ops.to_le_bytes())
            .chain(framed_ops)
            .collect_vec()
            .with_checksum();

        self.file.write_all(&record)?;
        self.file.sync_data()
    }

    /// Discards every record in the log, `fsync`ing before returning. Meant to be called once the
    /// state the log represents has been durably written elsewhere (e.g. to a flushed SSTable).
    ///
    /// # Errors
    ///
    /// Returns `Err` if the truncation or `fsync` fails.
    pub(crate) fn truncate(&self) -> io::Result<()> {
        self.file.set_len(0)?;
        self.file.sync_data()
    }

    /// Reads the rest of a record after its leading format version, including the op count, that
    /// many entries, and the trailing checksum. Verifies the checksum against everything read
    /// (including `version`) before the entries are returned.
    fn read_record_body(&mut self, version: u8) -> io::Result<Vec<Entry>> {
        let num_ops = u64::read_from(&mut self.file)?;
        let mut checksum =
            crc32c::crc32c_append(crc32c::crc32c(&[version]), &num_ops.to_le_bytes());

        let entries = iter::repeat_with(|| framing::read_entry(&mut self.file, &mut checksum))
            .take(
                num_ops
                    .try_into()
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?,
            )
            .try_collect()?;

        compare_checksums(u32::read_from(&mut self.file)?, checksum, "WAL")?;

        Ok(entries)
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::Mutate as _,
        std::{assert_matches, fs, path::PathBuf},
    };

    const CHECKSUM_LEN: usize = size_of::<u32>();

    fn open_temp() -> io::Result<(tempfile::TempDir, PathBuf)> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("wal.log");
        Ok((dir, path))
    }

    #[test]
    fn replay_of_fresh_log_is_empty() -> io::Result<()> {
        let (_dir, path) = open_temp()?;
        assert!(Wal::open(&path)?.replay()?.is_empty());
        Ok(())
    }

    #[test]
    fn replay_reconstructs_puts_and_deletes_in_order() -> io::Result<()> {
        let (_dir, path) = open_temp()?;

        let mut wal = Wal::open(&path)?;
        wal.append(&[Entry::put(0, b"a", b"1")])?;
        wal.append(&[Entry::put(1, b"b", b"2"), Entry::delete(2, b"a")])?;
        wal.append(&[Entry::put(3, b"b", b"3")])?;
        drop(wal);

        let map = Wal::open(&path)?.replay()?;
        assert_eq!(map.get(b"a".as_slice()), Some(&Entry::delete(2, b"a")));
        assert_eq!(map.get(b"b".as_slice()), Some(&Entry::put(3, b"b", b"3")));

        Ok(())
    }

    #[test]
    fn truncate_clears_the_log() -> io::Result<()> {
        let (_dir, path) = open_temp()?;

        let mut wal = Wal::open(&path)?;
        wal.append(&[Entry::put(0, b"a", b"1")])?;
        wal.truncate()?;
        drop(wal);

        assert_eq!(fs::metadata(&path)?.len(), 0);
        assert!(Wal::open(&path)?.replay()?.is_empty());

        Ok(())
    }

    #[test]
    fn appending_after_truncate_is_replayed_correctly() -> io::Result<()> {
        let (_dir, path) = open_temp()?;

        let mut wal = Wal::open(&path)?;
        wal.append(&[Entry::put(0, b"a", b"1")])?;
        wal.truncate()?;
        wal.append(&[Entry::put(1, b"b", b"2")])?;
        drop(wal);

        let map = Wal::open(&path)?.replay()?;
        assert_eq!(map.get(b"a".as_slice()), None);
        assert_eq!(map.get(b"b".as_slice()), Some(&Entry::put(1, b"b", b"2")));

        Ok(())
    }

    #[test]
    fn replay_recovers_exact_prefix_of_complete_records_at_every_truncation_length()
    -> io::Result<()> {
        let (_dir, path) = open_temp()?;
        let mut wal = Wal::open(&path)?;

        // The map state durable as of each record boundary, in the order records were appended,
        // starting from an empty log
        let mut boundaries = vec![(0, BTreeMap::new())];
        let mut expected = BTreeMap::new();

        for batch in [
            vec![Entry::put(0, b"a", b"1")],
            vec![Entry::put(1, b"b", b"2"), Entry::delete(2, b"a")],
            vec![Entry::put(3, b"c", b"3")],
        ] {
            for entry in &batch {
                expected.insert(entry.key().to_vec(), entry.clone());
            }

            wal.append(&batch)?;

            let record_end = usize::try_from(fs::metadata(&path)?.len())
                .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;

            boundaries.push((record_end, expected.clone()));
        }

        drop(wal);

        let full = fs::read(&path)?;

        // At every possible truncation length, replay must recover exactly the state as of the
        // last record boundary at or before that length
        for len in 0..=full.len() {
            let truncated = full.iter().take(len).copied().collect_vec();
            fs::write(&path, &truncated)?;

            let expected_at_len = boundaries
                .iter()
                .take_while(|(boundary_len, _)| *boundary_len <= len)
                .last()
                .map_or_default(|(_, map)| map.clone());

            assert_eq!(
                Wal::open(&path)?.replay()?,
                expected_at_len,
                "mismatch at truncation length {len}"
            );
        }

        Ok(())
    }

    #[test]
    fn replay_rejects_a_corrupted_complete_record() -> io::Result<()> {
        let (_dir, path) = open_temp()?;

        let mut wal = Wal::open(&path)?;
        wal.append(&[Entry::put(0, b"a", b"1")])?;
        wal.append(&[Entry::put(1, b"b", b"2")])?;
        drop(wal);

        // Flip a bit inside the second record's value, keeping the file length unchanged. Unlike
        // a truncated record, the length of the record is correct, so this must be caught by the
        // checksum rather than by running out of bytes to read
        fs::write(
            &path,
            fs::read(&path)?.mutate(|bytes| {
                let flip_at = bytes.len().saturating_sub(1 + CHECKSUM_LEN);
                if let Some(byte) = bytes.get_mut(flip_at) {
                    *byte ^= 0xFF;
                }
            }),
        )?;

        assert_matches!(
            Wal::open(&path)?.replay(),
            Err(e) if e.kind() == io::ErrorKind::InvalidData
        );

        Ok(())
    }

    #[test]
    fn replay_rejects_an_unsupported_version() -> io::Result<()> {
        let (_dir, path) = open_temp()?;
        Wal::open(&path)?.append(&[Entry::put(0, b"a", b"1")])?;

        // The checksum is now stale too, so this also ensures that the version is checked first
        fs::write(
            &path,
            fs::read(&path)?.mutate(|bytes| {
                if let Some(version) = bytes.first_mut() {
                    *version = u8::MAX;
                }
            }),
        )?;

        assert_matches!(
            Wal::open(&path)?.replay(),
            Err(e) if e.kind() == io::ErrorKind::InvalidData && e.to_string().contains("version")
        );

        Ok(())
    }

    #[test]
    fn inflated_value_len_running_past_eof_is_silently_treated_as_torn_tail() -> io::Result<()> {
        // The corrupted length claims far more bytes than are left in the file, so reading it
        // runs past the true EOF. That looks the same to the reader as a torn write from a crash,
        // so it is silently treated as one. Both ops were written and fsync'd together as a single
        // atomic, acknowledged batch, yet nothing is recovered and no error is surfaced. This is an
        // inherent limitation of record-oriented WALs. The checksum only catches corruption that
        // leaves a record's length fields intact.

        /// Byte offset of the first op's `value_len` field within the record.
        #[rustfmt::skip]
        const VALUE_LEN_OFFSET: usize
            = size_of::<u8>()  // `version`
            + size_of::<u64>() // `num_ops`
            + size_of::<u64>() // `seq`
            + size_of::<u8>()  // `tag`
            + size_of::<u64>() // `key_len`
            + b"a".len()       // `key`
            ;

        let (_dir, path) = open_temp()?;

        let mut wal = Wal::open(&path)?;
        wal.append(&[Entry::put(0, b"a", b"1"), Entry::put(1, b"b", b"2")])?;
        drop(wal);

        let mut bytes = fs::read(&path)?;

        let field = bytes
            .get_mut(VALUE_LEN_OFFSET..VALUE_LEN_OFFSET + size_of::<u64>())
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "log shorter than expected position of value length",
                )
            })?;

        // The largest possible length is safe to use here because the buffer for a frame only grows
        // as bytes are actually read, regardless of the length claimed
        for (byte, corrupted) in field.iter_mut().zip(u64::MAX.to_le_bytes()) {
            *byte = corrupted;
        }

        fs::write(&path, &bytes)?;

        assert!(Wal::open(&path)?.replay()?.is_empty());

        Ok(())
    }
}
