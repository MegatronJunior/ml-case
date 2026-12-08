"""Restricted VLESS + XHTTP + REALITY profiles for the stand."""

import ipaddress
import re
from urllib.parse import quote, urlencode

from common import DEST_PORT, SOCKS_PORT, XRAY_PORT

SNI = "probe.netlab.invalid"
REALITY_PORT = 9443
MODES = ("auto", "stream-one", "stream-up", "packet-up")


def address(value):
    if re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9.-]{0,251}", value) is None:
        raise ValueError("Укажите IPv4 или DNS-имя VPS")
    return value


def x25519(output):
    fields = {}
    for line in output.splitlines():
        key, separator, value = line.partition(":")
        if separator:
            normalized_key = re.sub(r"\s+", "", key).lower()
            fields[normalized_key] = value.strip()

    private = fields.get("privatekey")
    public = (
        fields.get("password(publickey)") or fields.get("password") or fields.get("publickey")
    )
    if not all(
        value and re.fullmatch(r"[A-Za-z0-9_-]{43}", value) for value in (private, public)
    ):
        raise ValueError("Не удалось распознать вывод xray x25519")
    return private, public


def rules(ip, outbound):
    ipaddress.IPv4Address(ip)
    return {
        "domainStrategy": "AsIs",
        "rules": [
            {
                "type": "field",
                "ip": [f"{ip}/32"],
                "port": str(DEST_PORT),
                "network": "tcp",
                "outboundTag": outbound,
            }
        ],
    }


def stream(profile, reality):
    settings = {"path": profile["path"]}
    if profile["mode"] != "auto":
        settings["mode"] = profile["mode"]
    return {
        "network": "xhttp",
        "security": "reality",
        "xhttpSettings": settings,
        "realitySettings": reality,
    }


def server_config(profile, private_key):
    target = profile["probe_ip"]
    return {
        "log": {"loglevel": "warning"},
        "inbounds": [
            {
                "tag": "experiment",
                "listen": profile["xray_ip"],
                "port": XRAY_PORT,
                "protocol": "vless",
                "settings": {"decryption": "none", "clients": [{"id": profile["uuid"]}]},
                "streamSettings": stream(
                    profile,
                    {
                        "target": f"{target}:{REALITY_PORT}",
                        "serverNames": [SNI],
                        "privateKey": private_key,
                        "shortIds": [profile["short_id"]],
                    },
                ),
            }
        ],
        "outbounds": [
            {"tag": "deny", "protocol": "blackhole"},
            {
                "tag": "probe",
                "protocol": "freedom",
                "settings": {
                    "finalRules": [
                        {
                            "action": "allow",
                            "ip": [f"{target}/32"],
                            "port": str(DEST_PORT),
                            "network": "tcp",
                        },
                        {"action": "block"},
                    ]
                },
            },
        ],
        "routing": rules(target, "probe"),
    }


def client_config(profile):
    return {
        "log": {"loglevel": "warning"},
        "inbounds": [
            {
                "listen": "127.0.0.1",
                "port": SOCKS_PORT,
                "protocol": "socks",
                "settings": {"auth": "noauth", "udp": False},
            }
        ],
        "outbounds": [
            {"tag": "deny", "protocol": "blackhole"},
            {
                "tag": "vpn",
                "protocol": "vless",
                "settings": {
                    "vnext": [
                        {
                            "address": profile["host"],
                            "port": profile["port"],
                            "users": [{"id": profile["uuid"], "encryption": "none"}],
                        }
                    ]
                },
                "streamSettings": stream(
                    profile,
                    {
                        "serverName": SNI,
                        "fingerprint": "chrome",
                        "password": profile["public_key"],
                        "shortId": profile["short_id"],
                    },
                ),
            },
        ],
        "routing": rules(profile["probe_ip"], "vpn"),
    }


def vless_uri(profile):
    query = urlencode(
        {
            "encryption": "none",
            "type": "xhttp",
            "security": "reality",
            "fp": "chrome",
            "sni": SNI,
            "pbk": profile["public_key"],
            "sid": profile["short_id"],
            "path": profile["path"],
            "mode": profile["mode"],
        },
        quote_via=quote,
    )
    return f'vless://{profile["uuid"]}@{profile["host"]}:{profile["port"]}?{query}#ml-netlab'
