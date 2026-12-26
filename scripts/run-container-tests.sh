#!/usr/bin/env bash
set -euo pipefail
# Both source mounts are read-only. All installs, runtime data and test output
# live in the container; the contributor checkout and host services stay intact.
if [[ -n "${NULLION_WARM_TEST_SOURCE:-}" ]]; then
  cd "$NULLION_WARM_TEST_SOURCE"
else
  mkdir -p /tmp/nullion-src
  # Saved evidence is not source. This runner creates fresh writable outputs
  # below and timing history has its own mount; do not copy history first.
  tar -C /inputs/app --exclude='./.e2e-artifacts' -cf - . | tar -C /tmp/nullion-src -xf -
  rm -rf /tmp/nullion-src/.git
  # The suite owns collection. An older candidate must not resurrect retired tests.
  rm -rf /tmp/nullion-src/tests
  mkdir -p /tmp/nullion-src/{tests,scripts,docker}
  cp -a /inputs/suite/tests/. /tmp/nullion-src/tests/
  cp -a /inputs/suite/scripts/. /tmp/nullion-src/scripts/
  cp -a /inputs/suite/docker/. /tmp/nullion-src/docker/
  cp /inputs/suite/conftest.py /inputs/suite/docker-compose.e2e.yml /tmp/nullion-src/
  cd /tmp/nullion-src
fi
rm -rf .e2e-artifacts
export_results() {
  if [[ -d /outputs ]]; then
    [[ ! -d .e2e-artifacts ]] || cp -a .e2e-artifacts/. /outputs/
    # In a shared container this path could hold another run's report.
    [[ -n "${NULLION_WARM_TEST_SOURCE:-}" || ! -f /tmp/nullion-e2e-coverage.json ]] || cp /tmp/nullion-e2e-coverage.json /outputs/
    # Keep private evidence private, but owned by the invoking host user so
    # Linux CI can upload it after the root container exits.
    if [[ $(id -u) == 0 && ${NULLION_E2E_OUTPUT_UID:-} =~ ^[0-9]+$ && ${NULLION_E2E_OUTPUT_GID:-} =~ ^[0-9]+$ ]]; then
      local owned=(/outputs)
      # Lane runs repeat often. Walking all saved history takes most of a minute.
      if [[ "${NULLION_TEST_LANES:-0}" == 1 ]]; then
        owned=()
        for path in /outputs/lanes /outputs/test-map.json.gz /outputs/test-performance; do
          [[ ! -e "$path" ]] || owned+=("$path")
        done
      fi
      [[ ${#owned[@]} -eq 0 ]] || chown -hR "$NULLION_E2E_OUTPUT_UID:$NULLION_E2E_OUTPUT_GID" "${owned[@]}"
    fi
  fi
}
trap export_results EXIT
export NULLION_APP_REPO="$PWD"
if [[ -z "${NULLION_WARM_TEST_SOURCE:-}" ]]; then
  python -m pip install --disable-pip-version-check --no-build-isolation '.[test]'
fi
if [[ "${NULLION_TEST_LANES:-0}" == 1 ]]; then
  export NULLION_TEST_MAP=/outputs/test-map.json.gz NULLION_TEST_LANE_EVIDENCE=/outputs/lanes
  mapfile -d '' -t lane_args < <(python -c 'import json, os, sys
for value in json.loads(os.environ.get("NULLION_E2E_PYTEST_ARGS_JSON") or "[]"): sys.stdout.write(value + "\0")')
  python scripts/run_test_lanes.py ${lane_args[@]+"${lane_args[@]}"}
  exit
fi
# Legacy environment selectors remain whitespace-separated. CLI selectors use
# the JSON array decoded by pytest_target_order so option values stay intact.
read -r -a pytest_args <<< "${NULLION_E2E_PYTEST_ARGS:-tests/e2e}"
# Group explicit parent/child paths so pytest reuses the same fixture collectors.
pytest_args_file="$(mktemp)"
python scripts/pytest_target_order.py "${pytest_args[@]}" > "$pytest_args_file"
mapfile -d '' -t pytest_args < "$pytest_args_file"
rm -f "$pytest_args_file"
if [[ ${#pytest_args[@]} -eq 0 ]]; then
  echo "No test selectors remained after argument normalization." >&2
  exit 2
fi
if [[ "${NULLION_TEST_COVERAGE:-0}" == 1 ]]; then
  bash scripts/run-unit-coverage.sh "${pytest_args[@]}"
else
  if [[ "${NULLION_E2E_BATCH_FILES:-0}" -gt 0 ]]; then
    export NULLION_E2E_BATCH_EVIDENCE=/outputs/batches
    python scripts/run_e2e_batches.py --batch-files "$NULLION_E2E_BATCH_FILES" --shard "${NULLION_E2E_SHARD:-1/1}" -- "${pytest_args[@]}"
  else
    python -m pytest -q "${pytest_args[@]}"
  fi
fi
