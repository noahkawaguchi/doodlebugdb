pub use store::{Store, WriteBatch};

mod framing;
mod sstable;
mod store;
mod wal;

use std::io;

fn read_u16_le(reader: &mut impl io::Read) -> io::Result<u16> {
    [0u8; size_of::<u16>()]
        .try_mutate(|buf| reader.read_exact(buf))
        .map(u16::from_le_bytes)
}

fn read_u32_le(reader: &mut impl io::Read) -> io::Result<u32> {
    [0u8; size_of::<u32>()]
        .try_mutate(|buf| reader.read_exact(buf))
        .map(u32::from_le_bytes)
}

fn read_u64_le(reader: &mut impl io::Read) -> io::Result<u64> {
    [0u8; size_of::<u64>()]
        .try_mutate(|buf| reader.read_exact(buf))
        .map(u64::from_le_bytes)
}

/// Verifies that `expected == actual`.
///
/// # Errors
///
/// Returns `Err` if `expected != actual`, including `location` in the error message.
fn compare_checksums(expected: u32, actual: u32, location: &str) -> io::Result<()> {
    (expected == actual).then_some(()).ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("Checksum mismatch ({location}): expected {expected}, got {actual}"),
        )
    })
}

trait WithChecksum {
    /// Returns `self` with its CRC appended.
    fn with_checksum(self) -> Self;
}

impl WithChecksum for Vec<u8> {
    fn with_checksum(mut self) -> Self {
        self.extend_from_slice(&crc32c::crc32c(&self).to_le_bytes());
        self
    }
}

/// Facilitates isolated mutability during setup or in pipelines, then immutability in the
/// surrounding scope, without using any intermediate bindings or scopes.
trait Mutate: Sized {
    /// Applies `f` to `self` and returns the mutated `self`, allowing the binding to be immutable
    /// in the surrounding scope.
    fn mutate(mut self, f: impl FnOnce(&mut Self)) -> Self {
        f(&mut self);
        self
    }

    /// Attempts to apply `f` to `self` and return the mutated `self`, allowing the binding to be
    /// immutable in the surrounding scope.
    fn try_mutate<E>(mut self, f: impl FnOnce(&mut Self) -> Result<(), E>) -> Result<Self, E> {
        f(&mut self).map(|()| self)
    }
}

impl<T> Mutate for T {}
