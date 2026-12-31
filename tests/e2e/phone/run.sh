#!/bin/sh
# Runs the phone app's end-to-end tests in their container, at most four processor cores. Extra arguments go to pytest.
cd "$(dirname "$0")" || exit 1
COPYFILE_DISABLE=1 tar --format ustar -cf - Dockerfile -C ../../.. pyproject.toml | docker build -q -t nullion-phone-test - >/dev/null || exit 1
[ $# -gt 0 ] || set -- tests/e2e/phone
exec docker run --rm --cpus 4 --memory 4g -v "$(cd ../../.. && pwd)":/repo:ro --entrypoint sh nullion-phone-test -c '
    mkdir /tmp/repo && cd /repo && tar cf - --exclude=.git --exclude=.e2e-artifacts . | tar xf - -C /tmp/repo && cd /tmp/repo \
        && NULLION_RUN_E2E=1 NULLION_E2E_CONTAINER=1 NULLION_APP_REPO=/tmp/repo PYTHONPATH=src:. exec timeout 600 python -m pytest -q --tb=short -p no:cacheprovider "$@"' sh "$@"
