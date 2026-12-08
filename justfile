everything-flags := '--workspace --all-targets'

# Run tests, lints, format checking, and spell checking
all-checks: (test '--quiet') lint fmt-check spell-check

# Run tests (including doctests)
test *ARGS:
    cargo test {{ everything-flags }} {{ ARGS }}
    cargo test --workspace --doc {{ ARGS }}

# Lint with Clippy (denying warnings) and ast-grep (all rules set to error severity)
lint:
    CARGO_BUILD_WARNINGS=deny cargo clippy {{ everything-flags }}
    ast-grep test && ast-grep scan --error

# Check formatting
fmt-check:
    RUSTUP_TOOLCHAIN=nightly cargo fmt --all --check && echo 'Formatting check passed'

# Apply formatting changes
fmt:
    RUSTUP_TOOLCHAIN=nightly cargo fmt --all

# Check spelling with Codebook
spell-check:
    git ls-files -z | xargs -0 codebook-lsp lint
