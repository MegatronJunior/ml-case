#!/bin/sh
set -eu

IFS= read -r signal </gate/start
test "$signal" = ready

exec /usr/local/bin/xray run -config /config.json
