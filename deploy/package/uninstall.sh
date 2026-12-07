#!/usr/bin/env bash
set -euo pipefail
cd -- "$(dirname -- "$0")"
if [[ -f ./current/manage.py ]]; then
    exec /usr/bin/python3 ./current/manage.py uninstall "${1:-./tibridge.conf}"
fi
exec /usr/bin/python3 ./manage.py uninstall "${1:-./tibridge.conf}"
