use easy_ext::ext;

/// Facilitates isolated mutability during setup or in pipelines, then immutability in the
/// surrounding scope, without using any intermediate bindings or scopes.
#[ext(Mutate)]
pub(crate) impl<T: Sized> T {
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
