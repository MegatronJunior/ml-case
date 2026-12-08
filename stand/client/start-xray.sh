#!/usr/bin/env bash
set -euo pipefail
export LC_ALL=C

xray="${XRAY_BIN:-xray}"
config="${1:?Укажите путь к client.json}"
test -r "$config"

"$xray" version | awk '
    NR == 1 { good = ($1 == "Xray" && $2 == "26.11.9") }
    END { exit !good }
'
"$xray" run -test -config "$config"
exec "$xray" run -config "$config"
