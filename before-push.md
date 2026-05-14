### *Applies fixes*, then runs pipeline locally

Mirrors `.gitlab-ci.yml` jobs: `rustfmt_check`, `clippy_check`, `cargo_test`, `black_check`, `pylint_check`.

```shell
# 1. Rust format
cargo +nightly fmt --all

# 2. Clippy autofix (safe lints only)
cargo clippy --workspace --all-targets --fix --allow-dirty --allow-staged
# then verify
RUSTFLAGS="-Dwarnings" cargo clippy --workspace --all-targets --locked

# 3. Python format
python -m black bench

# 4. Python lint (no autofix — manual fixes if errors)
python -m pylint bench

# 5. Test
cargo test --workspace --locked

# 6. Full green check
cargo +nightly fmt --all -- --check && \
RUSTFLAGS="-Dwarnings" cargo clippy --workspace --all-targets --locked -- -Dwarnings && \
python -m black --check bench && \
python -m pylint bench && \
cargo test --workspace --locked && \
echo "ALL GREEN"
```