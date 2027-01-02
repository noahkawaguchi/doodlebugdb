use {crate::mutate::Mutate as _, std::io};

/// Numeric types that can be decoded from little-endian bytes.
pub(crate) trait LeNum: Sized {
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
