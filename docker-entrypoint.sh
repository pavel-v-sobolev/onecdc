#!/bin/bash
set -e

# Аргументы docker run имеют приоритет: `docker run image python -c ...` должен работать.
if [ "$#" -gt 0 ]; then
    exec "$@"
fi

RUNNER="${ONECDC_RUNNER:-/config/runner.py}"

if [ ! -f "$RUNNER" ]; then
    exec onecdc
fi

exec python "$(dirname "$0")/docker-supervisor.py"
