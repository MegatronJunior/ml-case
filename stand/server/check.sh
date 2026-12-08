#!/usr/bin/env bash
set -euo pipefail
export LC_ALL=C

test "$(uname -s)" = Linux

for command in python3 docker ip tc nsenter ethtool openssl systemctl ss; do
    command -v "$command" >/dev/null || {
        echo "Требуется $command" >&2
        exit 1
    }
done

python3 -c 'import sys; assert sys.version_info >= (3, 11), "Требуется Python ≥ 3.11"'
docker --host unix:///var/run/docker.sock info --format 'Docker server {{.ServerVersion}}, driver {{.Driver}}'
ip -Version
tc -Version
systemctl is-system-running --wait || test "$(systemctl is-system-running)" = degraded

port="${1:-18443}"
test "$port" -ge 1024 && test "$port" -le 65535
if [ -n "$(ss -H -ltn "sport = :$port")" ]; then
    echo "TCP-порт $port уже занят" >&2
    exit 1
fi

echo "Базовая проверка пройдена. TBF, NetEm и flower проверяются при развёртывании."
