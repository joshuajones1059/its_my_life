#!/usr/bin/env bash
# Development only: local loopback, not a production deployment.
set -euo pipefail
umask 077
cd -- "$(dirname -- "$0")"
export PULSE_EXPORT="${PULSE_EXPORT:-$HOME/national-grid-daily-collector/data/usage_history.csv}"
state="${PULSE_STATE:-$HOME/.local/share/pulse-atlas-private}"
mkdir -p -m 700 "$state"
[[ ! -L "$state" && "$(stat -c %a "$state")" == 700 ]] || { echo 'State directory must be private (0700).' >&2; exit 1; }
python="${PULSE_PYTHON:-.venv/bin/python}"
[[ -x "$python" && -r "$PULSE_EXPORT" && -r dist/index.html ]] || { echo 'Python, export or built frontend unavailable.' >&2; exit 1; }
if [[ ! -e "$state/meter.key" ]]; then
  "$python" -c 'import os, secrets, sys; fd=os.open(sys.argv[1],os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600); os.write(fd,secrets.token_hex(32).encode()); os.close(fd)' "$state/meter.key"
fi
[[ ! -L "$state/meter.key" && "$(stat -c %a "$state/meter.key")" == 600 ]] || { echo 'Meter key must be private (0600).' >&2; exit 1; }
export PULSE_METER_KEY="$(cat "$state/meter.key")"
export PULSE_PIN_DB="$state/pins.sqlite3"
read -rs -p 'Private access password (20+ characters): ' PULSE_PASSWORD
printf '\n'
[[ ${#PULSE_PASSWORD} -ge 20 ]] || { echo 'Password must be at least 20 characters.' >&2; exit 1; }
export PULSE_PASSWORD
exec "$python" -m uvicorn pulse_atlas.private_api:factory --factory --host 127.0.0.1 --port "${PULSE_PORT:-4173}" --no-access-log
