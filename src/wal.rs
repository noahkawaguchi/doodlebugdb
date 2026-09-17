use std::{
    collections::BTreeMap,
    fs::{File, OpenOptions},
    io::{self, Read as _, Write as _},
    path::Path,
};

const PUT: u8 = 0;
const DELETE: u8 = 1;

/// An append-only, `fsync`'d log of `put`/`delete` operations.
///
/// Every record is written and synced to disk before the caller is allowed to apply it in memory,
/// so replaying the log after a crash reconstructs exactly the set of operations that were durable
/// at the time of the crash.
///
/// Record framing: `[tag: u8][key_len: u32 LE][key][value_len: u32 LE][value]`. `DELETE` records
/// omit the value fields.
pub(crate) struct Wal {
    file: File,
}

impl Wal {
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

            let key = self.read_frame()?;

            match tag[0] {
                PUT => {
                    let value = self.read_frame()?;
                    map.insert(key, value);
                }

                DELETE => {
                    let _ignored = map.remove(&key);
                }

                other => {
                    break Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("Unknown WAL record tag: {other}"),
                    ));
                }
            }
        }
    }

    pub(crate) fn append_put(&mut self, key: &[u8], value: &[u8]) -> io::Result<()> {
        self.file.write_all(&[PUT])?;
        self.write_frame(key)?;
        self.write_frame(value)?;
        self.file.sync_data()
    }

    pub(crate) fn append_delete(&mut self, key: &[u8]) -> io::Result<()> {
        self.file.write_all(&[DELETE])?;
        self.write_frame(key)?;
        self.file.sync_data()
    }

    fn write_frame(&mut self, bytes: &[u8]) -> io::Result<()> {
        let len = u32::try_from(bytes.len())
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;

        self.file.write_all(&len.to_le_bytes())?;
        self.file.write_all(bytes)
    }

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
    use super::*;

    #[test]
    fn replay_of_fresh_log_is_empty() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let mut wal = Wal::open(dir.path().join("wal.log"))?;
        let map = wal.replay()?;
        assert!(map.is_empty());
        Ok(())
    }

    #[test]
    fn replay_reconstructs_puts_and_deletes_in_order() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("wal.log");

        let mut wal = Wal::open(&path)?;
        wal.append_put(b"a", b"1")?;
        wal.append_put(b"b", b"2")?;
        wal.append_delete(b"a")?;
        wal.append_put(b"b", b"3")?;
        drop(wal);

        let mut reopened = Wal::open(&path)?;
        let map = reopened.replay()?;
        assert_eq!(map.get(b"a".as_slice()), None);
        assert_eq!(map.get(b"b".as_slice()), Some(&b"3".to_vec()));

        Ok(())
    }
}
