use {
    crate::{Mutate as _, read_u32_le, read_u64_le},
    std::{
        io::{self, Read},
        iter,
    },
};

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

    /// Consumes and returns the value of `self`, or `None` if it's a tombstone.
    pub(crate) fn into_value(self) -> Option<Vec<u8>> {
        match self {
            Self::Put(_, value) => Some(value),
            Self::Delete(_) => None,
        }
    }

    /// Creates an iterator over the bytes of the tag, the length-prefixed key, and if `Put`, the
    /// length-prefixed value.
    fn framed_bytes(&self) -> io::Result<impl Iterator<Item = u8>> {
        let (tag, key, maybe_value_bytes) = match self {
            Self::Put(key, value) => (PUT, key, Some(len_prefixed(value)?)),
            Self::Delete(key) => (DELETE, key, None),
        };

        Ok(iter::once(tag)
            .chain(len_prefixed(key)?)
            .chain(maybe_value_bytes.into_iter().flatten()))
    }
}

/// An op along with the sequence number assigned to it when it was written, which orders it against
/// every other op ever written to the store.
#[derive(Clone)]
#[cfg_attr(test, derive(Debug, PartialEq, Eq))]
pub(crate) struct Entry {
    pub(crate) seq: u64,
    pub(crate) op: Op,
}

impl Entry {
    pub(crate) fn key(&self) -> &[u8] { self.op.key() }

    /// Creates an iterator over the bytes of the sequence number followed by the framed op.
    pub(crate) fn framed_bytes(&self) -> io::Result<impl Iterator<Item = u8>> {
        self.op
            .framed_bytes()
            .map(|op_bytes| self.seq.to_le_bytes().into_iter().chain(op_bytes))
    }
}

#[cfg(test)]
impl Entry {
    pub(crate) fn put(seq: u64, key: impl Into<Vec<u8>>, value: impl Into<Vec<u8>>) -> Self {
        Self { seq, op: Op::Put(key.into(), value.into()) }
    }

    pub(crate) fn delete(seq: u64, key: impl Into<Vec<u8>>) -> Self {
        Self { seq, op: Op::Delete(key.into()) }
    }
}

/// Reads a single entry (sequence number followed by a tagged op), folding its bytes into
/// `checksum`.
pub(crate) fn read_entry(reader: &mut impl Read, checksum: &mut u32) -> io::Result<Entry> {
    let seq = read_u64_le(reader)?;
    *checksum = crc32c::crc32c_append(*checksum, &seq.to_le_bytes());

    let tag = [0u8; 1].try_mutate(|t| reader.read_exact(t))?;
    *checksum = crc32c::crc32c_append(*checksum, &tag);

    let key = read_frame(reader, checksum)?;

    let op = match tag[0] {
        PUT => {
            let value = read_frame(reader, checksum)?;
            Op::Put(key, value)
        }

        DELETE => Op::Delete(key),

        other => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("Unknown op tag: {other}"),
            ));
        }
    };

    Ok(Entry { seq, op })
}

/// Reads a length-prefixed frame, folding its bytes into `checksum`.
pub(crate) fn read_frame(reader: &mut impl Read, checksum: &mut u32) -> io::Result<Vec<u8>> {
    let len = read_u32_le(reader)?;
    *checksum = crc32c::crc32c_append(*checksum, &len.to_le_bytes());

    let len_usize = len
        .try_into()
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;

    let buf = vec![0u8; len_usize].try_mutate(|b| reader.read_exact(b))?;
    *checksum = crc32c::crc32c_append(*checksum, &buf);

    Ok(buf)
}

/// Creates an iterator over the length of `bytes` followed by `bytes` itself.
pub(crate) fn len_prefixed(bytes: &[u8]) -> io::Result<impl Iterator<Item = u8>> {
    u32::try_from(bytes.len())
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))
        .map(|len| len.to_le_bytes().into_iter().chain(bytes.iter().copied()))
}
