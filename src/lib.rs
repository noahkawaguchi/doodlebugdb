#[cfg(not(unix))]
compile_error!("this crate only supports Unix, as its durability relies on directory fsync");

pub use store::{Store, WriteBatch};

mod checksum;
mod error;
mod framing;
mod infallible;
mod mutate;
mod num_ext;
mod path_ext;
mod sstable;
mod store;
mod wal;

/// Runs the README's code blocks as doctests so its examples can't drift from the API.
#[doc = include_str!("../README.md")]
#[cfg(doctest)]
struct ReadmeDoctests;
