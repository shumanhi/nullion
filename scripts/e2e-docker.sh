#!/usr/bin/env bash
set -euo pipefail
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"
if [[ $# -gt 0 ]]; then
  export NULLION_E2E_PYTEST_ARGS="$*"
  export NULLION_E2E_PYTEST_ARGS_JSON="$(python3 -c 'import json, sys; print(json.dumps(sys.argv[1:]))' "$@")"
fi
if [[ "${NULLION_TEST_LANES:-0}" != 1 ]]; then
  export NULLION_E2E_PYTEST_ARGS="${NULLION_E2E_PYTEST_ARGS:-tests/e2e}"
fi
export NULLION_RUN_E2E="${NULLION_RUN_E2E:-1}"
if [[ "${NULLION_TEST_LANES:-0}" != 1 && "$NULLION_E2E_PYTEST_ARGS" == tests/e2e ]]; then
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
# Reuse the prepared container of this checkout when its installed packages match
# the code. Docker still builds a disposable one when nothing matches.
matching_container() {
  [[ "${NULLION_E2E_FRESH_CONTAINER:-0}" != 1 && -z "${NULLION_E2E_IMAGE:-}" &&
     "$NULLION_APP_REPO_HOST" == "$ROOT_DIR" ]] || return 1
  git rev-parse --verify HEAD >/dev/null 2>&1 || return 1
  local name file outputs
  outputs="$(cd .e2e-artifacts && pwd -P)"
  while IFS= read -r name; do
    [[ -n "$name" ]] || continue
    [[ "$(docker inspect --format '{{range .Mounts}}{{if eq .Destination "/outputs"}}{{.Source}}{{end}}{{end}}' "$name" 2>/dev/null)" == "$outputs" ]] || continue
    for file in pyproject.toml docker/e2e.Dockerfile; do
      docker cp "$name:/tmp/warm-install/$file" - 2>/dev/null | tar -xOf - 2>/dev/null | cmp -s - "$file" || continue 2
    done
    docker start "$name" >/dev/null || continue
    echo "$name"
    return 0
  done < <(docker ps -a --filter label=com.docker.compose.service=nullion-e2e --format '{{.Names}}' 2>/dev/null)
  return 1
}
container="${NULLION_E2E_WARM_CONTAINER:-}"
working_files="${NULLION_TEST_LANES:-0}"
if [[ -n "$container" ]]; then
  # Release hooks name the container. They test exactly one clean commit.
  head_revision="$(git rev-parse HEAD)"
  # Affected runs compare source hashes, so they also accept uncommitted work.
  if [[ "$working_files" != 1 ]] &&
     [[ "$NULLION_APP_REPO_HOST" != "$ROOT_DIR" || "$NULLION_TEST_DIRTY" != 0 ||
        -n "$(git status --porcelain)" || "$NULLION_TEST_REVISION" != "$head_revision" ||
        "$NULLION_TEST_CANDIDATE_REVISION" != "$head_revision" ]]; then
    echo 'The warm release runner requires one clean candidate checkout.' >&2
    exit 2
  fi
elif container="$(matching_container)"; then
  working_files=1
fi
if [[ -n "$container" ]]; then
  echo "Reusing test container $container."
  candidate_source() {
    if [[ "$working_files" == 1 ]]; then
      git ls-files -z --cached --others --exclude-standard | python3 -c '
import os, sys
for name in sys.stdin.buffer.read().split(b"\0"):
    if name and os.path.isfile(name): sys.stdout.buffer.write(name + b"\0")' |
        COPYFILE_DISABLE=1 tar --null -T - -cf -
    else
      git archive "$head_revision"
    fi
  }
  run="/tmp/nr.$(python3 -c 'from uuid import uuid4; print(uuid4().hex[:10])')"
  # Docker does not pass a stop on to the container, so tell the run itself.
  # An early stop repeats until the run has started and can hear it.
  job=""
  stop_run() {
    trap '' INT TERM HUP
    while [[ -n "$job" ]] && kill -0 "$job" 2>/dev/null; do
      if docker exec "$container" bash -c 'kill -TERM "$(cat "$1.lock")"' stop "$run" 2>/dev/null; then break; fi
      sleep 0.3
    done
    wait || true
    exit 130
  }
  trap stop_run INT TERM HUP
  # One group, so a failure to read the source also fails the run.
  (candidate_source | docker exec -i -w /tmp \
    -e NULLION_TEST_LANES="${NULLION_TEST_LANES:-0}" \
    -e NULLION_RUN_E2E -e NULLION_E2E_CONTAINER=1 \
    -e NULLION_TEST_COVERAGE="${NULLION_TEST_COVERAGE:-0}" \
    -e NULLION_E2E_BATCH_FILES="${NULLION_E2E_BATCH_FILES:-0}" \
    -e NULLION_E2E_SHARD="${NULLION_E2E_SHARD:-1/1}" \
    -e NULLION_E2E_PYTEST_ARGS -e NULLION_E2E_PYTEST_ARGS_JSON \
    -e NULLION_TEST_REVISION -e NULLION_TEST_CANDIDATE_REVISION -e NULLION_TEST_DIRTY \
    -e NULLION_E2E_OUTPUT_UID -e NULLION_E2E_OUTPUT_GID \
    -e NULLION_TEST_PROVIDER -e NULLION_TEST_MODEL -e NULLION_UPDATE_REHEARSAL_INPUTS \
    "$container" bash -c "$(cat scripts/run-in-shared-container.sh)" run-in-shared-container "$run") &
  job=$!
  wait "$job"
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
