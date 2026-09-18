use std::{
    collections::BTreeMap,
    fs::{File, OpenOptions},
    io::{self, Read as _, Write as _},
    path::Path,
};

const RECORD: u8 = 1;
const PUT: u8 = 2;
const DELETE: u8 = 3;

/// A single mutation within a WAL record.
pub(crate) enum Op {
    Put(Vec<u8>, Vec<u8>),
    Delete(Vec<u8>),
}

/// An append-only, `fsync`'d log of atomic groups of `put`/`delete` operations.
///
/// Every record is a group of one or more operations written and synced to disk as a unit before
/// applying it in memory. On replay, if the tail of the log is torn, the incomplete trailing record
/// is discarded, not partially applied.
///
/// - Record framing: `[tag: u8][num_ops: u32 LE][op]*num_ops`
/// - Op framing: `[tag: u8][key_len: u32 LE][key][value_len: u32 LE][value]`
/// - `DELETE` ops omit the value fields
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

            match self.read_ops() {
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

        self.file.write_all(&[RECORD])?;
        self.file.write_all(&num_ops.to_le_bytes())?;

        for op in ops {
            self.write_op(op)?;
        }

        self.file.sync_data()
    }

    /// Reads the number of ops in a record, then reads that many ops.
    fn read_ops(&mut self) -> io::Result<Vec<Op>> {
        let mut len_buf = [0u8; 4];
        self.file.read_exact(&mut len_buf)?;

        let num_ops = u32::from_le_bytes(len_buf);
        let mut ops = Vec::new();

        for _ in 0..num_ops {
            ops.push(self.read_op()?);
        }

        Ok(ops)
    }

    /// Reads a single tagged op.
    fn read_op(&mut self) -> io::Result<Op> {
        let mut tag = [0u8; 1];
        self.file.read_exact(&mut tag)?;

        let key = self.read_frame()?;

        match tag[0] {
            PUT => {
                let value = self.read_frame()?;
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
    fn write_op(&mut self, op: &Op) -> io::Result<()> {
        match op {
            Op::Put(key, value) => {
                self.file.write_all(&[PUT])?;
                self.write_frame(key)?;
                self.write_frame(value)
            }

            Op::Delete(key) => {
                self.file.write_all(&[DELETE])?;
                self.write_frame(key)
            }
        }
    }

    /// Writes `bytes` as a length-prefixed frame.
    fn write_frame(&mut self, bytes: &[u8]) -> io::Result<()> {
        let len = u32::try_from(bytes.len())
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;

        self.file.write_all(&len.to_le_bytes())?;
        self.file.write_all(bytes)
    }

    /// Reads a length-prefixed frame.
    fn read_frame(&mut self) -> io::Result<Vec<u8>> {
        let mut len_buf = [0u8; 4];
        self.file.read_exact(&mut len_buf)?;

        let len = usize::try_from(u32::from_le_bytes(len_buf))
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;

        let mut buf = vec![0u8; len];
        self.file.read_exact(&mut buf)?;

        Ok(buf)
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        std::{fs, path::PathBuf},
    };

    fn open_temp() -> io::Result<(tempfile::TempDir, PathBuf)> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("wal.log");
        Ok((dir, path))
    }

    #[test]
    fn replay_of_fresh_log_is_empty() -> io::Result<()> {
        let (_dir, path) = open_temp()?;
        let mut wal = Wal::open(&path)?;
        let map = wal.replay()?;
        assert!(map.is_empty());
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

        let mut reopened = Wal::open(&path)?;
        let map = reopened.replay()?;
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

        let mut reopened = Wal::open(&path)?;
        let map = reopened.replay()?;
        assert_eq!(map.get(b"a".as_slice()), Some(&b"1".to_vec()));
        assert_eq!(map.get(b"b".as_slice()), None);
        assert_eq!(map.get(b"c".as_slice()), None);

        Ok(())
    }
}
