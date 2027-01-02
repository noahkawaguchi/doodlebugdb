use {
    easy_ext::ext,
    std::{fs::File, io, path::Path},
};

#[ext(ParentDir)]
pub(crate) impl Path {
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
