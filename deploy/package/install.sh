#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "$0")"
exec /usr/bin/python3 ./manage.py install "${1:-./tibridge.conf}"
