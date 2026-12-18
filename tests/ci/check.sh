#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."

export WORKERD_BIN="$PWD/.bin/workerd"
"$WORKERD_BIN" --version
export CARGO_NET_OFFLINE=true AWS_EC2_METADATA_DISABLED=true
export NO_PROXY=127.0.0.1,localhost
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
export TMPDIR="$scratch"

cargo fmt --all --check
cargo build --offline --locked --bins
cargo run --offline --locked -- --help >/dev/null
cargo run --offline --locked --bin tinyflare-provision -- --help >/dev/null
cargo test --offline --locked --no-fail-fast -- --test-threads=2
python3 -B tests/agent_harness.py
python3 tests/conformance/coverage.py > "$scratch/coverage.csv"

if [[ ${1:-no} == yes ]]; then
    export PYICEBERG_PYTHON="$2/iceberg/bin/python"
    "$PYICEBERG_PYTHON" tests/iceberg_reader.py
    # Do not enable the ignored recording and import utilities.
    test_name=catalog::catalog_pyiceberg_reads_pipeline_files_and_commits_partitioned_snapshots
    cargo test --offline --locked --test contracts -- --ignored --list | grep -Fx "$test_name: test"
    cargo test --offline --locked --test contracts -- --ignored --exact "$test_name"
    "$PYICEBERG_PYTHON" tests/workers-rs/exercise.py "$2/wasm"
fi

cargo clippy --offline --locked --all-targets -- -D warnings
