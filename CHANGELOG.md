# Changelog

All notable (user-facing) changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html)
as interpreted by [Cargo](https://doc.rust-lang.org/cargo/reference/semver.html).

## [Unreleased]

### Changed

- **Breaking:** Lengths and counts in the WAL and SSTable formats are now 64-bit. Stores written by 0.1.0 can no longer be opened and will return a format version error.

### Removed

- **Breaking:** Support for non-64-bit platforms. Attempting to compile for one now results in a compile error.

## [0.1.0] - 2026-12-24

Initial release.

[Unreleased]: https://github.com/noahkawaguchi/doodlebugdb/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/noahkawaguchi/doodlebugdb/releases/tag/v0.1.0
