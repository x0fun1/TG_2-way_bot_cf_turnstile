#!/bin/sh
set -eu

if [ "$(id -u)" -eq 0 ] && chown -R bot:bot /app/data 2>/dev/null; then
    exec gosu bot:bot "$@"
fi

# Some host bind mounts do not support chown; Docker Desktop keeps working.
exec "$@"
