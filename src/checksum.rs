use {crate::error::ensure, easy_ext::ext, std::io};

/// The length of a checksum in bytes.
pub(crate) const LEN: usize = size_of::<u32>();

/// Verifies that `expected == actual`.
///
/// # Errors
///
/// Returns `Err` if `expected != actual`, including `location` in the error message.
pub(crate) fn compare(expected: u32, actual: u32, location: &str) -> io::Result<()> {
    ensure(expected == actual, || {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("checksum mismatch ({location}): expected {expected}, got {actual}"),
        )
    })
}

#[ext(VecU8WithChecksum)]
pub(crate) impl Vec<u8> {
    /// Returns `self` with its CRC appended.
    fn with_checksum(mut self) -> Self {
        self.extend_from_slice(&crc32c::crc32c(&self).to_le_bytes());
        self
    }
}
