#[cfg(not(unix))]
compile_error!("this crate only supports Unix, as its durability relies on directory fsync");

pub use store::{Store, WriteBatch};

mod framing;
mod infallible;
mod sstable;
mod store;
mod wal;

use {
    easy_ext::ext,
    std::{fs::File, io, path::Path},
};

/// Runs the README's code blocks as doctests so its examples can't drift from the API.
#[doc = include_str!("../README.md")]
#[cfg(doctest)]
struct ReadmeDoctests;

/// # Errors
///
/// Returns `Err` by evaluating `f` if `cond` is `false`.
fn ensure<E>(cond: bool, f: impl FnOnce() -> E) -> Result<(), E> { cond.ok_or_else(f) }

#[ext(ParentDir)]
impl Path {
    /// Returns the directory containing `self`, treating a bare filename as being in the current
    /// directory (unlike `std::path::Path::parent()`, which returns an empty path).
    fn parent_dir(&self) -> &Self {
        match self.parent() {
            Some(dir) if !dir.as_os_str().is_empty() => dir,
            _ => Self::new("."),
        }
    }

    /// `fsync`s the directory containing `self`, so that creating, renaming, or removing the file
    /// at `self` is durable once this returns.
    fn sync_parent_dir(&self) -> io::Result<()> { File::open(self.parent_dir())?.sync_all() }
}

/// Numeric types that can be decoded from little-endian bytes.
trait LeNum: Sized {
    /// Reads a little-endian `Self` from `reader`.
    fn read_from(reader: &mut impl io::Read) -> io::Result<Self>;
}

/// Generates `impl LeNum for T` for all types `T` passed as comma-separated arguments. Limited to
/// types that have `<T>::from_le_bytes` methods.
macro_rules! impl_le_num {
    ($($t:ty),+ $(,)?) => {
        $(
            impl LeNum for $t {
                fn read_from(reader: &mut impl io::Read) -> io::Result<Self> {
                    [0u8; size_of::<$t>()]
                        .try_mutate(|buf| reader.read_exact(buf))
                        .map(<$t>::from_le_bytes)
                }
            }
        )+
    };
}

impl_le_num!(u16, u32, u64);

/// Verifies that `expected == actual`.
///
/// # Errors
///
/// Returns `Err` if `expected != actual`, including `location` in the error message.
fn compare_checksums(expected: u32, actual: u32, location: &str) -> io::Result<()> {
    ensure(expected == actual, || {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("checksum mismatch ({location}): expected {expected}, got {actual}"),
        )
    })
}

#[ext(VecU8WithChecksum)]
impl Vec<u8> {
    /// Returns `self` with its CRC appended.
    fn with_checksum(mut self) -> Self {
        self.extend_from_slice(&crc32c::crc32c(&self).to_le_bytes());
        self
    }
}

/// Facilitates isolated mutability during setup or in pipelines, then immutability in the
/// surrounding scope, without using any intermediate bindings or scopes.
#[ext(Mutate)]
impl<T: Sized> T {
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
