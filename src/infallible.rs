use easy_ext::ext;

/// Enforces at compile time that `usize` and `u64` have the same number of bits.
///
/// This is essentially the same as checking `target_pointer_width = "64"` on any mainstream target,
/// but there are some edge cases where they might differ. The check against `u64` is the most
/// direct because that is what the infallible conversions rely on.
const _: () = assert!(usize::BITS == u64::BITS, "only 64-bit targets supported");

#[ext(UsizeToU64)]
pub(crate) impl usize {
    /// Converts `self` to `u64`, guaranteed infallible by a compile error on platforms where the
    /// conversion would be fallible. (It would only be fallible on targets where `usize` is more
    /// than 64 bits, which don't currently exist, but a theoretical future 128-bit target would get
    /// a compile error instead of silent truncation.)
    fn to_u64(self) -> u64 { self as u64 }
}

#[ext(U64ToUsize)]
pub(crate) impl u64 {
    /// Converts `self` to `usize`, guaranteed infallible by a compile error on platforms where the
    /// conversion would be fallible.
    fn to_usize(self) -> usize {
        #[expect(
            clippy::cast_possible_truncation,
            reason = "assertion above ensures 64-bit `usize`"
        )]
        (self as usize)
    }
}
