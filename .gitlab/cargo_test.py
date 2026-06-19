#!/usr/bin/env python3
"""Run cargo tests with llvm-cov and produce a Cobertura XML report.

Behavior:
- Ensures `clang` is installed (uses apt-get)
- Installs `cargo-llvm-cov` if missing
- Runs `cargo llvm-cov --workspace --cobertura --output-path coverage.xml`
- Reads `coverage.xml` and prints a single line matching for GitLab to parse

Exit codes: non-zero on any failure.
"""

import os
import shutil
import subprocess
import sys
from xml.etree import ElementTree as ET

ROOT = os.path.abspath(os.path.dirname(__file__) + "/..")
COVERAGE_XML = os.path.join(ROOT, "coverage.xml")


def run(cmd, check=True, **kwargs):
    print(f"+ {' '.join(cmd)}")
    return subprocess.run(cmd, check=check, **kwargs)


def ensure_clang():
    # apt-get install clang
    try:
        run(["apt-get", "update"])
        run(["apt-get", "-y", "install", "clang"])
    except subprocess.CalledProcessError as e:
        print(f"error: failed to install clang: {e}", file=sys.stderr)
        sys.exit(1)


def ensure_cargo_llvm_cov():
    if shutil.which("cargo-llvm-cov"):
        return
    try:
        run(["cargo", "install", "cargo-llvm-cov"])
    except subprocess.CalledProcessError as e:
        print(f"error: failed to install cargo-llvm-cov: {e}", file=sys.stderr)
        sys.exit(1)


def run_coverage():
    try:
        env = os.environ.copy()
        env["RUSTFLAGS"] = env.get("RUSTFLAGS", "") + " --cfg coverage"
        run(
            [
                "cargo",
                "llvm-cov",
                "--workspace",
                "--cobertura",
                "--output-path",
                COVERAGE_XML,
            ],
            cwd=ROOT,
            env=env,
        )
    except subprocess.CalledProcessError as e:
        print(f"error: cargo llvm-cov failed: {e}", file=sys.stderr)
        sys.exit(1)


def extract_coverage_percent():
    if not os.path.exists(COVERAGE_XML):
        print("error: coverage.xml not produced", file=sys.stderr)
        sys.exit(1)
    try:
        tree = ET.parse(COVERAGE_XML)
        root = tree.getroot()
        lr = root.attrib.get("line-rate") or root.attrib.get("line_rate")
        if lr is None:
            # fallback: try to compute from totals (not standard), but default to 0.0
            return 0.0
        return float(lr) * 100.0
    except Exception as e:
        print(f"error: failed to parse coverage.xml: {e}", file=sys.stderr)
        sys.exit(1)


def main():
    # Run installation steps and coverage
    ensure_clang()
    ensure_cargo_llvm_cov()
    run_coverage()
    percent = extract_coverage_percent()
    # Print the expected line for GitLab to parse
    print(f"Code Coverage: {percent:.2f}%")


if __name__ == "__main__":
    main()
