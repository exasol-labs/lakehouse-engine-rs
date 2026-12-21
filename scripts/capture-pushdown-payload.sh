#!/usr/bin/env bash
# Captures EXPLAIN VIRTUAL output and the real execution result for one SQL
# statement against the local Docker stack (see docs/debugging-pushdown.md).
# {table} is substituted with the seeded typed_distinct_probe VS table name:
#   scripts/capture-pushdown-payload.sh 'SELECT COUNT(*) FROM {table} WHERE c_date LIKE '"'"'2024%'"'"''
# Leaves the stack running; tear down with `make e2e-down`.
set -euo pipefail
cd "$(dirname "$0")/.."

if [ $# -ne 1 ]; then
  echo "usage: $0 '<SQL statement, use {table} for the VS table name>'" >&2
  exit 1
fi

make cross-udf-build
# Compose and the test harness need this checkout's stack slot, which only make knows.
eval "$(make -s print-stack-env)"

# Selects Exasol Nano on arm64, where the default docker-db image does not run.
./scripts/e2e-stack.sh capture up

CAPTURE_SQL="$1" cargo test --workspace --features lakehouse-e2e/exasol-e2e --test e2e_capture_pushdown \
  -- --nocapture --test-threads=1 capture_pushdown_payload
