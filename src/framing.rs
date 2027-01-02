use {
    crate::{error::ensure, infallible::UsizeToU64 as _, mutate::Mutate as _, num_ext::LeNum as _},
    easy_ext::ext,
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

    /// Consumes and returns the value of `self`, or `None` if it's a tombstone.
    pub(crate) fn into_value(self) -> Option<Vec<u8>> {
        match self {
            Self::Put(_, value) => Some(value),
            Self::Delete(_) => None,
        }
    }

    /// Creates an iterator over the bytes of the tag, the length-prefixed key, and if `Put`, the
    /// length-prefixed value.
    fn framed_bytes(&self) -> impl Iterator<Item = u8> {
        let (tag, key, maybe_value_bytes) = match self {
            Self::Put(key, value) => (PUT, key, Some(len_prefixed(value))),
            Self::Delete(key) => (DELETE, key, None),
        };

        iter::once(tag)
            .chain(len_prefixed(key))
            .chain(maybe_value_bytes.into_iter().flatten())
    }
}

/// An op along with the sequence number assigned to it when it was written, which orders it against
/// every other op ever written to the store.
#[derive(Clone)]
#[cfg_attr(test, derive(Debug, PartialEq, Eq))]
pub(crate) struct Entry {
    /// Orders this op against every other op ever written to the store, with higher being newer.
    pub(crate) seq: u64,
    /// The mutation itself.
    pub(crate) op: Op,
}

impl Entry {
    pub(crate) fn key(&self) -> &[u8] { self.op.key() }

    /// Creates an iterator over the bytes of the sequence number followed by the framed op.
    pub(crate) fn framed_bytes(&self) -> impl Iterator<Item = u8> {
        self.seq
            .to_le_bytes()
            .into_iter()
            .chain(self.op.framed_bytes())
    }

    /// Reads a single entry (sequence number followed by a tagged op), folding its bytes into
    /// `checksum`.
    pub(crate) fn read_from(reader: &mut impl Read, checksum: &mut u32) -> io::Result<Self> {
        let seq = u64::read_from(reader)?;
        *checksum = crc32c::crc32c_append(*checksum, &seq.to_le_bytes());

        let tag = [0u8; 1].try_mutate(|t| reader.read_exact(t))?;
        *checksum = crc32c::crc32c_append(*checksum, &tag);

        let key = reader.read_frame(checksum)?;

        let op = match tag[0] {
            PUT => {
                let value = reader.read_frame(checksum)?;
                Op::Put(key, value)
            }

            DELETE => Op::Delete(key),

            other => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("unknown op tag: {other}"),
                ));
            }
        };

        Ok(Self { seq, op })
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

#[ext(ReadFrame)]
pub(crate) impl<R: Read> R {
    /// Reads a length-prefixed frame, folding its bytes into `checksum`.
    fn read_frame(&mut self, checksum: &mut u32) -> io::Result<Vec<u8>> {
        let len = u64::read_from(self)?;
        *checksum = crc32c::crc32c_append(*checksum, &len.to_le_bytes());

        // The length hasn't been verified against a checksum yet, so it could be corrupted. Grow
        // the buffer as bytes are read instead of allocating the claimed length up front.
        let mut frame = self.take(len);
        let buf = Vec::new().try_mutate(|b| frame.read_to_end(b).map(|_| ()))?;

        // Reading to the end stops at EOF without an error, so check for any bytes still missing
        ensure(frame.limit() == 0, || {
            io::Error::new(io::ErrorKind::UnexpectedEof, "data shorter than claimed length")
        })?;

        *checksum = crc32c::crc32c_append(*checksum, &buf);

        Ok(buf)
    }
}

/// Creates an iterator over the length of `bytes` followed by `bytes` itself.
pub(crate) fn len_prefixed(bytes: &[u8]) -> impl Iterator<Item = u8> {
    bytes
        .len()
        .to_u64()
        .to_le_bytes()
        .into_iter()
        .chain(bytes.iter().copied())
}

#[cfg(test)]
mod tests {
    use {super::*, std::assert_matches};

    /// Wraps a reader, recording the size of the largest buffer it was asked to fill.
    struct RequestRecorder<R> {
        inner: R,
        largest_request: usize,
    }

    impl<R: Read> Read for RequestRecorder<R> {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            self.largest_request = self.largest_request.max(buf.len());
            self.inner.read(buf)
        }
    }

    #[test]
    fn reading_a_frame_with_an_inflated_len_does_not_request_the_claimed_len() {
        /// Far more than the bytes that follow it, but small enough to be harmless if allocated.
        const CLAIMED_LEN: u64 = 64 * 1024 * 1024;
        const CLAIMED_LEN_BYTES: [u8; size_of::<u64>()] = CLAIMED_LEN.to_le_bytes();

        /// Generous enough to not depend on exactly how the buffer grows.
        const REQUEST_LIMIT: usize = 64 * 1024;

        let mut reader = RequestRecorder {
            // Only 5 bytes after the length
            inner: CLAIMED_LEN_BYTES.as_slice().chain(b"short".as_slice()),
            largest_request: 0,
        };

        assert_matches!(
            reader.read_frame(&mut 0),
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof && e.to_string().contains("shorter")
        );

        assert!(
            reader.largest_request <= REQUEST_LIMIT,
            "requested {} bytes at once",
            reader.largest_request
        );
    }
}
