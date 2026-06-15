#!/usr/bin/env bash
# Applies fixes, then runs the CI pipeline locally.
# Mirrors .gitlab-ci.yml jobs: rustfmt_check, clippy_check, cargo_test, black_check, pylint_check.
#
# Usage:
#   ./before-push.sh        # apply fixes, then verify everything is green
#   ./before-push.sh --check  # verify only, no mutations (use in CI / pre-push hook)
set -euo pipefail

CHECK_ONLY=0
[[ "${1:-}" == "--check" ]] && CHECK_ONLY=1

# Tracked Python files only — avoids vendored sources under target/.
mapfile -t PY_FILES < <(git ls-files '*.py')

if [[ "$CHECK_ONLY" -eq 0 ]]; then
  echo "==> Applying fixes"
  # 1. Rust format
  cargo +nightly fmt --all
  # 2. Clippy autofix (safe lints only)
  cargo clippy --workspace --all-targets --fix --allow-dirty --allow-staged
  # 3. Python format
  [[ "${#PY_FILES[@]}" -gt 0 ]] && python -m black "${PY_FILES[@]}"
fi

echo "==> Verifying (full green check)"
cargo +nightly fmt --all -- --check
RUSTFLAGS="-Dwarnings" cargo clippy --workspace --all-targets --locked -- -Dwarnings
if [[ "${#PY_FILES[@]}" -gt 0 ]]; then
  python -m black --check "${PY_FILES[@]}"
  python -m pylint "${PY_FILES[@]}"
fi
cargo test --workspace --locked

echo "ALL GREEN"
