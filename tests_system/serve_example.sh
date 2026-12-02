#!/usr/bin/env bash
# Start the native-LSDB HATS TAP service: ./serve.sh [PORT] [BIND]   (default 43214, 0.0.0.0)
set -euo pipefail
HERE=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
source "$HERE/env.sh"
PORT=${1:-43214}; BIND=${2:-0.0.0.0}
export HATS_TAP_BASE_URL=${HATS_TAP_BASE_URL:-http://$(hostname -f):$PORT/}
mkdir -p "$HERE/logs" "$HATS_TAP_JOBS_DIR"
exec gunicorn "hats_tap.irsa_tap:application" --bind "$BIND:$PORT" \
  --worker-class gthread --workers 4 --threads 8 --timeout 900 --chdir "$HERE" \
  --access-logfile "$HERE/logs/access.log" \
  --access-logformat '%(h)s %(t)s "%(r)s" %(s)s %(B)s %(M)sms "%(a)s"'  --error-logfile "$HERE/logs/error.log"
