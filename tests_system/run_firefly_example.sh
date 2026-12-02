#!/usr/bin/env bash
# Run IPAC Firefly in docker with the SPHEREx HATS/LSDB TAP service preconfigured.
#   ./run_firefly.sh [HOST_PORT]   (default 43215)  -> http://$(hostname -f):PORT/firefly/
set -euo pipefail
PORT=${1:-43215}
TAP_URL=${TAP_URL:-http://vmspherexdev3.ipac.caltech.edu:43214}
OPTS=$(cat <<JSON
{"tap":{"additional":{"services":[{"serviceId":"SPHEREX_HATS","label":"SPHEREx HATS (LSDB)","value":"$TAP_URL","centerWP":"314;44.5;EQ_J2000","fovDeg":10,"hipsUrl":"ivo://CDS/P/2MASS/color"}]},"defaultMaxrec":50000}}
JSON
)
docker rm -f firefly-spherex >/dev/null 2>&1 || true
docker run -d --name firefly-spherex -p "$PORT:8080" -m 8g \
  -e "PROPS_FIREFLY_OPTIONS=$OPTS" \
  ipac/firefly:latest
echo "Firefly: http://$(hostname -f):$PORT/firefly/"
