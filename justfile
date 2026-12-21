everything-flags := '--workspace --all-targets'

# Run tests, lints, format checking, and spell checking to match CI
ci-checks: (test '--quiet') lint fmt-check spell-check

# Run tests (including doctests)
test *ARGS:
    cargo test {{ everything-flags }} {{ ARGS }}
    cargo test --workspace --doc {{ ARGS }}

# Lint with Clippy, ast-grep, and Tombi (warnings as errors)
lint:
    CARGO_BUILD_WARNINGS=deny cargo clippy {{ everything-flags }}
    ast-grep test && ast-grep scan --error
    tombi lint --error-on-warnings

# Check formatting with rustfmt and Tombi
fmt-check:
    RUSTUP_TOOLCHAIN=nightly cargo fmt --all --check && echo 'Formatting check passed'
    tombi format --error-on-warnings --check --diff

# Apply formatting changes with rustfmt and Tombi
fmt:
    RUSTUP_TOOLCHAIN=nightly cargo fmt --all
    tombi format --diff

# Check spelling with Codebook
spell-check:
    git ls-files -z | xargs -0 codebook-lsp lint
