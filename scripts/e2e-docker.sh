#!/usr/bin/env bash
set -euo pipefail
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"
if [[ $# -gt 0 ]]; then
  export NULLION_E2E_PYTEST_ARGS="$*"
  export NULLION_E2E_PYTEST_ARGS_JSON="$(python3 -c 'import json, sys; print(json.dumps(sys.argv[1:]))' "$@")"
fi
export NULLION_E2E_PYTEST_ARGS="${NULLION_E2E_PYTEST_ARGS:-tests/e2e}"
export NULLION_RUN_E2E="${NULLION_RUN_E2E:-1}"
if [[ "$NULLION_E2E_PYTEST_ARGS" == tests/e2e ]]; then
  export NULLION_E2E_BATCH_FILES="${NULLION_E2E_BATCH_FILES:-12}"
fi
export NULLION_APP_REPO_HOST="$(cd "${NULLION_APP_REPO:-$ROOT_DIR}" && pwd)"
export NULLION_TEST_REVISION="${NULLION_TEST_REVISION:-$(git -C "$ROOT_DIR" rev-parse HEAD 2>/dev/null || true)}"
export NULLION_TEST_CANDIDATE_REVISION="${NULLION_TEST_CANDIDATE_REVISION:-$(git -C "$NULLION_APP_REPO_HOST" rev-parse HEAD 2>/dev/null || true)}"
if [[ -z "${NULLION_TEST_DIRTY+x}" ]]; then
  export NULLION_TEST_DIRTY=0
  [[ -z "$(git -C "$ROOT_DIR" status --porcelain 2>/dev/null)" ]] || export NULLION_TEST_DIRTY=1
fi
mkdir -p .e2e-artifacts
export NULLION_E2E_OUTPUT_UID="$(id -u)"
export NULLION_E2E_OUTPUT_GID="$(id -g)"
if [[ -n "${NULLION_E2E_WARM_CONTAINER:-}" ]]; then
  # Release hooks can reuse the prepared dependency environment. Take the
  # candidate from Git and preserve the same unit coverage and E2E entrypoints.
  head_revision="$(git rev-parse HEAD)"
  if [[ "$NULLION_APP_REPO_HOST" != "$ROOT_DIR" || "$NULLION_TEST_DIRTY" != 0 ||
        -n "$(git status --porcelain)" || "$NULLION_TEST_REVISION" != "$head_revision" ||
        "$NULLION_TEST_CANDIDATE_REVISION" != "$head_revision" ]]; then
    echo 'The warm release runner requires one clean candidate checkout.' >&2
    exit 2
  fi
  git archive "$head_revision" | docker exec -i \
    -e NULLION_RUN_E2E -e NULLION_E2E_CONTAINER=1 \
    -e NULLION_TEST_COVERAGE="${NULLION_TEST_COVERAGE:-0}" \
    -e NULLION_E2E_BATCH_FILES="${NULLION_E2E_BATCH_FILES:-0}" \
    -e NULLION_E2E_PYTEST_ARGS -e NULLION_E2E_PYTEST_ARGS_JSON \
    -e NULLION_TEST_REVISION -e NULLION_TEST_CANDIDATE_REVISION -e NULLION_TEST_DIRTY \
    -e NULLION_E2E_OUTPUT_UID -e NULLION_E2E_OUTPUT_GID \
    -e NULLION_TEST_PROVIDER -e NULLION_TEST_MODEL -e NULLION_UPDATE_REHEARSAL_INPUTS \
    "$NULLION_E2E_WARM_CONTAINER" bash -euo pipefail -c '
      test -w /outputs
      candidate="$(mktemp -d /tmp/nullion-warm-test.XXXXXX)"
      trap '\''python -c "import shutil, sys; shutil.rmtree(sys.argv[1])" "$candidate"'\'' EXIT
      mkdir -p "$candidate/src-tree" "$candidate/home"
      tar -xf - -C "$candidate/src-tree"
      cd "$candidate/src-tree"
      cmp pyproject.toml /tmp/warm-install/pyproject.toml
      python -m pip check
      export NULLION_WARM_TEST_SOURCE="$PWD" PYTHONPATH="$PWD/src:$PWD"
      export HOME="$candidate/home" NULLION_HOME="$candidate/home/.nullion"
      export NULLION_ENV_FILE="$NULLION_HOME/.env"
      export XDG_CACHE_HOME="$candidate/cache" XDG_CONFIG_HOME="$candidate/config" XDG_DATA_HOME="$candidate/data"
      export NULLION_E2E_COVERAGE_REPORT="$PWD/.e2e-artifacts/nullion-e2e-coverage.json"
      export NULLION_TEST_PERFORMANCE_DIR=/outputs/test-performance
      bash scripts/run-container-tests.sh
    '
  exit
fi
if docker compose version >/dev/null 2>&1; then
  compose=(docker compose)
else
  compose=(docker-compose)
fi
if [[ "${NULLION_E2E_SKIP_BUILD:-0}" != 1 ]]; then
  "${compose[@]}" -f docker-compose.e2e.yml build nullion-e2e
fi
"${compose[@]}" -f docker-compose.e2e.yml run --rm nullion-e2e
