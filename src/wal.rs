use std::{
    collections::BTreeMap,
    fs::{File, OpenOptions},
    io::{self, Read as _, Write as _},
    iter,
    path::Path,
};

const RECORD: u8 = 1;
const PUT: u8 = 2;
const DELETE: u8 = 3;
const CHECKSUM_LEN: usize = size_of::<u32>();

/// A single mutation within a WAL record.
pub(crate) enum Op {
    Put(Vec<u8>, Vec<u8>),
    Delete(Vec<u8>),
}

/// An append-only, `fsync`'d log of atomic groups of `put`/`delete` operations.
///
/// Every record is a group of one or more operations written and synced to disk as a unit before
/// applying it in memory. On replay, if the tail of the log is torn, the incomplete trailing record
/// is discarded, not partially applied. If a complete record's checksum doesn't match its contents,
/// replay fails with an error.
///
/// - Record framing: `[tag: u8][num_ops: u32 LE][op]*num_ops][checksum: u32 LE]`
/// - Op framing: `[tag: u8][key_len: u32 LE][key][value_len: u32 LE][value]`
/// - `DELETE` ops omit the value fields
/// - `checksum` is the CRC-32C of every byte of the record from `tag` through the last op
pub(crate) struct Wal {
    file: File,
}

impl Wal {
    /// Opens the log file at `path`, creating it if it doesn't exist.
    pub(crate) fn open(path: impl AsRef<Path>) -> io::Result<Self> {
        let file = OpenOptions::new()
            .create(true)
            .read(true)
            .append(true)
            .open(path)?;

        Ok(Self { file })
    }

    /// Replays every record in the log, in order, producing the map state it represents. Meant to
    /// be called once, right after `open`.
    pub(crate) fn replay(&mut self) -> io::Result<BTreeMap<Vec<u8>, Vec<u8>>> {
        let mut map = BTreeMap::new();

        loop {
            let mut tag = [0u8; 1];
            let bytes_read = self.file.read(&mut tag)?;

            if bytes_read == 0 {
                break Ok(map);
            }

            if tag[0] != RECORD {
                break Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("Unknown WAL record tag: {}", tag[0]),
                ));
            }

            match self.read_record_body(tag[0]) {
                Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => break Ok(map),
                Err(e) => break Err(e),
                Ok(ops) => {
                    for op in ops {
                        match op {
                            Op::Put(key, value) => map.insert(key, value),
                            Op::Delete(key) => map.remove(&key),
                        };
                    }
                }
            }
        }
    }

    /// Appends `ops` as a single record and `fsync`s it before returning, so the whole group is
    /// durable together or not at all.
    pub(crate) fn append(&mut self, ops: &[Op]) -> io::Result<()> {
        let num_ops =
            u32::try_from(ops.len()).map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;

        let mut record = vec![RECORD];
        record.extend_from_slice(&num_ops.to_le_bytes());

        for op in ops {
            Self::write_op(&mut record, op)?;
        }

        let checksum = crc32c::crc32c(&record);
        record.extend_from_slice(&checksum.to_le_bytes());

        self.file.write_all(&record)?;
        self.file.sync_data()
    }

    /// Reads the rest of a record after its leading tag, including the op count, that many ops, and
    /// the trailing checksum. Verifies the checksum against everything read (including `tag`)
    /// before the ops are returned.
    fn read_record_body(&mut self, tag: u8) -> io::Result<Vec<Op>> {
        let mut checksum = crc32c::crc32c(&[tag]);

        let mut len_buf = [0u8; 4];
        self.file.read_exact(&mut len_buf)?;
        checksum = crc32c::crc32c_append(checksum, &len_buf);
        let num_ops = u32::from_le_bytes(len_buf);

        let ops = iter::repeat_with(|| self.read_op(&mut checksum))
            .take(
                num_ops
                    .try_into()
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?,
            )
            .collect::<io::Result<_>>()?;

        let mut checksum_buf = [0u8; CHECKSUM_LEN];
        self.file.read_exact(&mut checksum_buf)?;
        let expected = u32::from_le_bytes(checksum_buf);

        (checksum == expected).then_some(ops).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("WAL record checksum mismatch: expected {expected}, got {checksum}"),
            )
        })
    }

    /// Reads a single tagged op, folding its bytes into `checksum`.
    fn read_op(&mut self, checksum: &mut u32) -> io::Result<Op> {
        let mut tag = [0u8; 1];
        self.file.read_exact(&mut tag)?;
        *checksum = crc32c::crc32c_append(*checksum, &tag);

        let key = self.read_frame(checksum)?;

        match tag[0] {
            PUT => {
                let value = self.read_frame(checksum)?;
                Ok(Op::Put(key, value))
            }

            DELETE => Ok(Op::Delete(key)),

            other => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("Unknown WAL op tag: {other}"),
            )),
        }
    }

    /// Writes a single tagged op.
    fn write_op(record: &mut Vec<u8>, op: &Op) -> io::Result<()> {
        match op {
            Op::Put(key, value) => {
                record.push(PUT);
                Self::write_frame(record, key)?;
                Self::write_frame(record, value)
            }

            Op::Delete(key) => {
                record.push(DELETE);
                Self::write_frame(record, key)
            }
        }
    }

    /// Writes `bytes` as a length-prefixed frame.
    fn write_frame(record: &mut Vec<u8>, bytes: &[u8]) -> io::Result<()> {
        let len = u32::try_from(bytes.len())
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;

        record.extend_from_slice(&len.to_le_bytes());
        record.extend_from_slice(bytes);

        Ok(())
    }

    /// Reads a length-prefixed frame, folding its bytes into `checksum`.
    fn read_frame(&mut self, checksum: &mut u32) -> io::Result<Vec<u8>> {
        let mut len_buf = [0u8; 4];
        self.file.read_exact(&mut len_buf)?;
        *checksum = crc32c::crc32c_append(*checksum, &len_buf);

        let len = usize::try_from(u32::from_le_bytes(len_buf))
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;

        let mut buf = vec![0u8; len];
        self.file.read_exact(&mut buf)?;
        *checksum = crc32c::crc32c_append(*checksum, &buf);

        Ok(buf)
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        std::{assert_matches, fs, path::PathBuf},
    };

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
        wal.append(&[Op::Put(b"a".to_vec(), b"1".to_vec())])?;
        wal.append(&[Op::Put(b"b".to_vec(), b"2".to_vec()), Op::Delete(b"a".to_vec())])?;
        wal.append(&[Op::Put(b"b".to_vec(), b"3".to_vec())])?;
        drop(wal);

        let map = Wal::open(&path)?.replay()?;
        assert_eq!(map.get(b"a".as_slice()), None);
        assert_eq!(map.get(b"b".as_slice()), Some(&b"3".to_vec()));

        Ok(())
    }

    #[test]
    fn replay_discards_entire_torn_trailing_record() -> io::Result<()> {
        let (_dir, path) = open_temp()?;

        let mut wal = Wal::open(&path)?;
        wal.append(&[Op::Put(b"a".to_vec(), b"1".to_vec())])?;
        wal.append(&[
            Op::Put(b"b".to_vec(), b"2".to_vec()),
            Op::Put(b"c".to_vec(), b"3".to_vec()),
        ])?;
        drop(wal);

        // Simulate a crash mid-append by chopping the last byte off the file, landing inside the
        // second record (no record is 1 byte long)
        let file_len = fs::metadata(&path)?.len();
        let file = OpenOptions::new().write(true).open(&path)?;
        file.set_len(file_len.saturating_sub(1))?;
        drop(file);

        let map = Wal::open(&path)?.replay()?;
        assert_eq!(map.get(b"a".as_slice()), Some(&b"1".to_vec()));
        assert_eq!(map.get(b"b".as_slice()), None);
        assert_eq!(map.get(b"c".as_slice()), None);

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
            vec![Op::Put(b"a".to_vec(), b"1".to_vec())],
            vec![Op::Put(b"b".to_vec(), b"2".to_vec()), Op::Delete(b"a".to_vec())],
            vec![Op::Put(b"c".to_vec(), b"3".to_vec())],
        ] {
            for op in &batch {
                match op {
                    Op::Put(key, value) => expected.insert(key.clone(), value.clone()),
                    Op::Delete(key) => expected.remove(key),
                };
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
            let truncated = full.iter().take(len).copied().collect::<Vec<_>>();
            fs::write(&path, &truncated)?;

            let expected_at_len = boundaries
                .iter()
                .take_while(|(boundary_len, _)| *boundary_len <= len)
                .last()
                .map(|(_, map)| map.clone())
                .unwrap_or_default();

            assert_eq!(
                Wal::open(&path)?.replay()?,
                expected_at_len,
                "Mismatch at truncation length {len}"
            );
        }

        Ok(())
    }

    #[test]
    fn replay_rejects_a_corrupted_complete_record() -> io::Result<()> {
        let (_dir, path) = open_temp()?;

        let mut wal = Wal::open(&path)?;
        wal.append(&[Op::Put(b"a".to_vec(), b"1".to_vec())])?;
        wal.append(&[Op::Put(b"b".to_vec(), b"2".to_vec())])?;
        drop(wal);

        // Flip a bit inside the second record's value, keeping the file length unchanged. Unlike
        // a truncated record, the length of the record is correct, so this must be caught by the
        // checksum rather than by running out of bytes to read
        let mut bytes = fs::read(&path)?;
        let flip_at = bytes.len().saturating_sub(1 + CHECKSUM_LEN);
        if let Some(byte) = bytes.get_mut(flip_at) {
            *byte ^= 0xFF;
        }
        fs::write(&path, &bytes)?;

        assert_matches!(
            Wal::open(&path)?.replay(),
            Err(e) if e.kind() == io::ErrorKind::InvalidData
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

        /// Byte offset of the first op's `value_len` field within the record:
        /// tag (1) + `num_ops` (4) + op tag (1) + `key_len` (4) + key (b"a", 1 byte) = 11
        const VALUE_LEN_OFFSET: usize = 1 + 4 + 1 + 4 + 1;

        let (_dir, path) = open_temp()?;

        let mut wal = Wal::open(&path)?;
        wal.append(&[
            Op::Put(b"a".to_vec(), b"1".to_vec()),
            Op::Put(b"b".to_vec(), b"2".to_vec()),
        ])?;
        drop(wal);

        let mut bytes = fs::read(&path)?;

        let field = bytes
            .get_mut(VALUE_LEN_OFFSET..VALUE_LEN_OFFSET + size_of::<u32>())
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    "Log shorter than expected position of value length",
                )
            })?;

        // Comfortably larger than the whole file, but small enough that the resulting read doesn't
        // attempt a roughly 4 GB allocation before reaching EOF like `u32::MAX` would
        for (byte, corrupted) in field.iter_mut().zip(10_000u32.to_le_bytes()) {
            *byte = corrupted;
        }

        fs::write(&path, &bytes)?;

        assert!(Wal::open(&path)?.replay()?.is_empty());

        Ok(())
    }
}
