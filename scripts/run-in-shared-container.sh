#!/usr/bin/env bash
# Runs inside the shared test container. The source arrives as a tar on stdin.
# Everything the run writes stays in one folder that is deleted when it ends.
set -euo pipefail
run="${1:?run folder}"
installed="${NULLION_WARM_INSTALL:-/tmp/warm-install}"
test -w "${NULLION_TEST_OUTPUTS:-/outputs}"
# Lock first, so another run never mistakes this folder for an abandoned one.
exec 9>"$run.lock"
flock -n 9
echo $$ >&9
finish() {
  status=$?
  trap - EXIT
  trap '' INT TERM HUP
  cd /tmp
  if [[ -f "$run/src-tree/scripts/container_run_folder.py" ]]; then
    python "$run/src-tree/scripts/container_run_folder.py" close "$run" || status=1
  else
    rm -rf -- "${run:?}" "${run:?}.lock"
  fi
  exit "$status"
}
trap finish EXIT
trap 'exit 130' INT TERM HUP
mkdir -m 700 "$run"
mkdir "$run/src-tree" "$run/home" "$run/t"
tar --warning=no-unknown-keyword -xf - -C "$run/src-tree"
cd "$run/src-tree"
python scripts/container_run_folder.py sweep "$(dirname "$run")" 9>&-
cmp pyproject.toml "$installed/pyproject.toml"
python -m pip check
export NULLION_WARM_TEST_SOURCE="$PWD" PYTHONPATH="$PWD/src:$PWD" TMPDIR="$run/t"
export HOME="$run/home" NULLION_HOME="$run/home/.nullion" NULLION_ENV_FILE="$run/home/.nullion/.env"
export XDG_CACHE_HOME="$run/cache" XDG_CONFIG_HOME="$run/config" XDG_DATA_HOME="$run/data"
export NULLION_E2E_COVERAGE_REPORT="$PWD/.e2e-artifacts/nullion-e2e-coverage.json"
export NULLION_TEST_PERFORMANCE_DIR="${NULLION_TEST_OUTPUTS:-/outputs}/test-performance"
# In the background, so a stop request is handled at once and not after the tests.
bash scripts/run-container-tests.sh 9>&- &
wait $!
