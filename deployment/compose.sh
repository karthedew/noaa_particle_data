#!/usr/bin/env bash
set -euo pipefail
here="$(dirname "$(realpath "${BASH_SOURCE[0]}")")"
runtime="${NOAA_DEPLOYMENT_RUNTIME:-/data1/datalake/runtime}"
exec docker compose --env-file "$runtime/stack.env" -f "$here/compose.yml" "$@"
