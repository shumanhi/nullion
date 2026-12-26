#!/usr/bin/env bash
set -euo pipefail
# Run only the tests that the current checkout's changes can affect.
# Pass --all for every test, --list to see the selection, or test paths to narrow it.
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export NULLION_TEST_LANES=1
export NULLION_TEST_COVERAGE=0
export NULLION_E2E_BATCH_FILES=0
# Lane options are never pytest arguments, so an empty list must stay empty.
export NULLION_E2E_PYTEST_ARGS="$*"
export NULLION_E2E_PYTEST_ARGS_JSON="$(python3 -c 'import json, sys; print(json.dumps(sys.argv[1:]))' "$@")"
exec python3 "$ROOT_DIR/scripts/full_run_receipt.py" run "$@"
