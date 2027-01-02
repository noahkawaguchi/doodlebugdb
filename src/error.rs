/// # Errors
///
/// Returns `Err` by evaluating `f` if `cond` is `false`.
pub(crate) fn ensure<E>(cond: bool, f: impl FnOnce() -> E) -> Result<(), E> { cond.ok_or_else(f) }
