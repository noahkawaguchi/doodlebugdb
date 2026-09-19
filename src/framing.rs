use std::io::{self, Read};

const PUT: u8 = 1;
const DELETE: u8 = 2;

/// A single mutation in either a WAL record or an SSTable.
#[derive(Clone)]
#[cfg_attr(test, derive(Debug, PartialEq, Eq))]
pub(crate) enum Op {
    Put(Vec<u8>, Vec<u8>),
    Delete(Vec<u8>),
}

impl Op {
    pub(crate) fn key(&self) -> &[u8] {
        match self {
            Self::Put(key, _) | Self::Delete(key) => key,
        }
    }

    /// Returns the value of `self`, or `None` if it's a tombstone.
    pub(crate) fn value(&self) -> Option<&[u8]> {
        match self {
            Self::Put(_, value) => Some(value),
            Self::Delete(_) => None,
        }
    }
}

/// Reads a single tagged op, folding its bytes into `checksum`.
pub(crate) fn read_op(reader: &mut impl Read, checksum: &mut u32) -> io::Result<Op> {
    let mut tag = [0u8; 1];
    reader.read_exact(&mut tag)?;
    *checksum = crc32c::crc32c_append(*checksum, &tag);

    let key = read_frame(reader, checksum)?;

    match tag[0] {
        PUT => {
            let value = read_frame(reader, checksum)?;
            Ok(Op::Put(key, value))
        }

        DELETE => Ok(Op::Delete(key)),

        other => {
            Err(io::Error::new(io::ErrorKind::InvalidData, format!("Unknown op tag: {other}")))
        }
    }
}

/// Writes a single tagged op.
pub(crate) fn write_op(buf: &mut Vec<u8>, op: &Op) -> io::Result<()> {
    match op {
        Op::Put(key, value) => {
            buf.push(PUT);
            write_frame(buf, key)?;
            write_frame(buf, value)
        }

        Op::Delete(key) => {
            buf.push(DELETE);
            write_frame(buf, key)
        }
    }
}

/// Reads a length-prefixed frame, folding its bytes into `checksum`.
fn read_frame(reader: &mut impl Read, checksum: &mut u32) -> io::Result<Vec<u8>> {
    let mut len_buf = [0u8; 4];
    reader.read_exact(&mut len_buf)?;
    *checksum = crc32c::crc32c_append(*checksum, &len_buf);

    let len = usize::try_from(u32::from_le_bytes(len_buf))
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;

    let mut buf = vec![0u8; len];
    reader.read_exact(&mut buf)?;
    *checksum = crc32c::crc32c_append(*checksum, &buf);

    Ok(buf)
}

/// Writes `bytes` as a length-prefixed frame.
fn write_frame(buf: &mut Vec<u8>, bytes: &[u8]) -> io::Result<()> {
    let len =
        u32::try_from(bytes.len()).map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;

    buf.extend_from_slice(&len.to_le_bytes());
    buf.extend_from_slice(bytes);

    Ok(())
}
