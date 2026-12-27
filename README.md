# DoodlebugDB

[![CI](https://github.com/noahkawaguchi/doodlebugdb/actions/workflows/ci.yml/badge.svg)](https://github.com/noahkawaguchi/doodlebugdb/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/noahkawaguchi/doodlebugdb)](https://github.com/noahkawaguchi/doodlebugdb/releases)

DoodlebugDB is an embedded, persistent, ordered key-value store, built as a log-structured merge (LSM) tree. The project focuses on correctness guarantees (below) backed by tests and strict code style.

## Table of Contents

1. [Usage](#usage)
2. [Guarantees](#guarantees)
3. [Architecture](#architecture)
4. [Current Limitations](#current-limitations)
5. [Platform Support](#platform-support)
6. [Development and CI](#development-and-ci)

## Usage

```rust
use doodlebugdb::{Store, WriteBatch};

fn main() -> std::io::Result<()> {
    let dir = tempfile::tempdir()?;

    // The write-ahead log lives at this path, with SSTables alongside it as `db.log.sst.<id>`
    let store = Store::open(dir.path().join("db.log"))?;

    store.put("apple", "red")?;
    assert_eq!(store.get(b"apple")?, Some(b"red".to_vec()));

    // Applied atomically
    store.write(WriteBatch::new().put("banana", "yellow").delete("apple"))?;

    // Half-open range in byte-lexicographic order
    assert_eq!(store.scan(b"a", b"c")?, [(b"banana".to_vec(), b"yellow".to_vec())]);

    store.flush()?; // Write the in-memory state to a new SSTable and truncate the log
    store.compact()?; // Merge every SSTable into one

    Ok(())
}
```

## Guarantees

- `put`, `delete`, and `write` return only after their write-ahead log (WAL) record has been `fsync`'d, so every acknowledged write survives a crash.
- Each call to `write` is a single log record, so after a crash, a batch is either entirely applied or not at all.
- Log records and sorted string table (SSTable) data blocks, indexes, and footers are all protected by CRC-32C checksums, so corrupted data is reported as an error rather than applied.
  - One known gap is that corrupting a length field in the final log record can make it look like a torn write, in which case it's discarded silently.
- Flushes are crash-safe because each SSTable is written to a temporary file and renamed into place, with the directory `fsync`'d, before the log is truncated.
- Compactions are crash-safe because old tables are removed oldest first with the directory `fsync`'d after each removal, so an interrupted compaction never brings back a deleted key.
- `Store` is `Send` and `Sync`, so it can be shared across threads. Reads run concurrently, writes are exclusive, and a reader never observes a partially applied batch.

Each guarantee is covered by unit tests, such as replaying the log truncated at every possible byte offset and corrupting individual bytes of SSTables.

## Architecture

### Why an LSM Tree

The store is made up of a WAL, a memtable, and SSTables. Unlike a B-tree, which updates pages in place and must guard against pages torn mid-write, an LSM tree writes each SSTable once and never modifies it, so crash safety comes down to ordering writes, `fsync`s, and renames. That keeps the crash surface for the guarantees above small enough to test thoroughly. The cost is read amplification when a lookup checks several tables and write amplification from compaction.

### Operations

- Each write operation is assigned a sequence number, appended to the WAL, and `fsync`'d, then applied to the memtable, an in-memory sorted map holding the latest entry per key. Deletes are kept as tombstones so they can shadow older values on disk.
- A flush writes the memtable to an immutable, sorted SSTable made of checksummed blocks of about 4 KiB, followed by an index and footer, then truncates the log.
- `get` checks the memtable, then each SSTable from newest to oldest, stopping at the first value or tombstone. Only each table's footer and index stay in memory, and data blocks are read on demand. `scan` merges every source, with newer entries taking priority.
- Compaction merges every SSTable into one, dropping shadowed entries and tombstones.
- On `open`, the store recovers by replaying the log and reloading the SSTables next to it, continuing sequence numbers from the highest one found.

### On-Disk Formats

The on-disk formats are documented on the [`Wal`](src/wal.rs) and [`SsTable`](src/sstable.rs) structs.

## Current Limitations

- Flushing and compaction only happen when called explicitly.
- A single lock covers the whole store, so flushes and compactions block all reads and writes.
- Compaction always merges every table into one, holding all of their entries in memory while it does.
- `scan` collects its results in memory rather than streaming them.
- No snapshots or transactions yet.

## Platform Support

DoodlebugDB supports only 64-bit Unix and will fail to compile for other targets.

- The Unix requirement is because durability relies on POSIX directory `fsync` for durable renames and removals, and table reads use positional reads (`pread`) so they can share a file handle without a lock.
- The 64-bit requirement is because lengths and counts are stored on disk as `u64`, so a 64-bit `usize` (pointer size) guarantees that converting them for in-memory use never fails or truncates.

## Development and CI

### Prerequisites

- A 64-bit Unix system (see [Platform Support](#platform-support) for reasoning)
- If using [Nix](https://github.com/NixOS/nix), the flake provides the toolchain.
- If not using Nix, install:
  - The [Rust toolchain](https://rust-lang.org/tools/install/)
    - If formatting, also install nightly: `rustup toolchain install nightly`
  - The command runner [Just](https://github.com/casey/just)
  - [ast-grep](https://github.com/ast-grep/ast-grep) (if linting)
  - [Tombi](https://github.com/tombi-toml/tombi) (if linting/formatting)
  - [Codebook](https://github.com/blopker/codebook) (if spell checking)

### Tests and Static Checks

The [`justfile`](justfile) includes the following recipes for development. Lints forbid `unsafe` code, explicit and implicit panics, and various other constructs as defined in [`Cargo.toml`](Cargo.toml). All checks must pass in CI (defined in [`.github/workflows/ci.yml`](.github/workflows/ci.yml)) before changes can be merged into `main`.

```sh
just test         # Run tests
just lint         # Run lints
just fmt-check    # Check formatting
just fmt          # Apply formatting
just spell-check  # Check spelling
just ci-checks    # Run tests, lints, format checking, and spell checking
```

### Changelog and Releases

User-facing changes are documented in the `[Unreleased]` section of [`CHANGELOG.md`](CHANGELOG.md) during development. Cutting a release involves bumping `package.version` in [`Cargo.toml`](Cargo.toml), running any command that propagates the change to `Cargo.lock` (e.g. `cargo update --workspace`), and creating a matching release section in `CHANGELOG.md` from the previously unreleased changes. CI automatically creates a new Git tag and GitHub release when a PR with these changes is merged into `main`.
