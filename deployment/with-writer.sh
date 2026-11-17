#!/usr/bin/env bash
set -euo pipefail
runtime="${NOAA_DEPLOYMENT_RUNTIME:-/data1/datalake/runtime}"
set -a
source "$runtime/writer.env"
set +a
exec "$@"
