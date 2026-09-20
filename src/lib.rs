pub use store::{Store, WriteBatch};

mod framing;
mod sstable;
mod store;
mod wal;

use std::io;

fn read_u32_le(reader: &mut impl io::Read) -> io::Result<u32> {
    let mut buf = [0u8; size_of::<u32>()];
    reader.read_exact(&mut buf)?;
    Ok(u32::from_le_bytes(buf))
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
