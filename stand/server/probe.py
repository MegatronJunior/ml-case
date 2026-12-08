"""Private HTTP probe, internal REALITY TLS target, and fixed-destination UDP."""

import argparse
import ipaddress
import math
import os
import socket
import socketserver
import ssl
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

MAX_DOWNLOAD = 128 * 1024**2
PAYLOAD_BYTES = 1200
HTTP_CHUNK = os.urandom(64 * 1024)


class ProbeHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def setup(self):
        super().setup()
        self.connection.settimeout(10)

    def log_message(self, *_):
        pass

    def do_GET(self):
        target = urlsplit(self.path)
        if target.path == "/health" and not target.query:
            size, block = len(b"ml-netlab\n"), b"ml-netlab\n"
        elif target.path == "/data":
            try:
                query = parse_qs(target.query, strict_parsing=True)
                values = query.get("bytes", [])
                if set(query) != {"bytes"} or len(values) != 1:
                    raise ValueError
                size = int(values[0])
                if not 1 <= size <= MAX_DOWNLOAD:
                    raise ValueError
            except ValueError:
                self.send_error(400)
                return
            block = HTTP_CHUNK
        else:
            self.send_error(404)
            return
        try:
            self.send_response(200)
            self.send_header("Content-Type", "application/octet-stream")
            self.send_header("Cache-Control", "no-store, no-transform")
            self.send_header("Content-Length", str(size))
            self.send_header("Connection", "close")
            self.end_headers()
            self.close_connection = True
            while size:
                part = block[:size]
                self.wfile.write(part)
                size -= len(part)
        except (BrokenPipeError, ConnectionResetError, TimeoutError):
            self.close_connection = True


class TLSTarget(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True

    def __init__(self, address, cert, key):
        self.context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        self.context.minimum_version = ssl.TLSVersion.TLSv1_3
        self.context.set_alpn_protocols(["h2"])
        self.context.load_cert_chain(cert, key)
        super().__init__(address, TLSHandler)


class TLSHandler(socketserver.BaseRequestHandler):
    def handle(self):
        self.request.settimeout(3)
        try:
            with self.server.context.wrap_socket(self.request, server_side=True) as conn:
                conn.recv(1024)
        except OSError:
            pass


def serve(bind, port, cert, key):
    with TLSTarget((bind, 9443), cert, key) as tls:
        threading.Thread(target=tls.serve_forever, daemon=True).start()
        with ThreadingHTTPServer((bind, port), ProbeHandler) as http:
            http.serve_forever()


def receive(bind, port):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.bind((bind, port))
        while True:
            sock.recvfrom(2048)


def next_slot(scheduled, actual, interval, catch_up):
    if catch_up:
        return max(scheduled, actual - 2 * interval) + interval
    return actual + interval if actual - scheduled >= interval else scheduled + interval


def configure_send_buffer(sock, queue_packets):
    if not 4 <= queue_packets <= 1000:
        raise ValueError("Недопустимый лимит очереди для UDP-генератора")
    budget = (queue_packets + 8) * 4096
    sock.setsockopt(socket.SOL_SOCKET, getattr(socket, "SO_SNDBUFFORCE", 32), budget // 2)
    if sock.getsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF) < budget:
        raise OSError("Буфер UDP-генератора меньше требуемого размера")


def send(bind, dest, port, mbps, lease, token, bounded_catch_up=False, queue_packets=None):
    if not math.isfinite(mbps) or not 0 < mbps <= 24:
        raise ValueError("Некорректная интенсивность UDP")
    ipaddress.IPv4Address(bind)
    ipaddress.IPv4Address(dest)
    payload = bytes(PAYLOAD_BYTES)
    interval = 8 * (len(payload) + 28) / (mbps * 1_000_000)
    next_send = next_check = time.monotonic()
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        if queue_packets is not None:
            configure_send_buffer(sock, queue_packets)
        sock.bind((bind, 0))
        sock.connect((dest, port))
        sock.setblocking(False)
        while True:
            moment = time.monotonic()
            if moment >= next_check:
                try:
                    active_token, deadline = lease.read_text().split()
                    if active_token != token or moment >= float(deadline):
                        return
                except (FileNotFoundError, ValueError):
                    return
                next_check = moment + 0.05
            if moment < next_send:
                time.sleep(min(next_send - moment, 0.025))
                continue
            try:
                sock.send(payload)
            except BlockingIOError:
                pass
            next_send = next_slot(next_send, moment, interval, bounded_catch_up)


def main():
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="action", required=True)
    for action, port in (("serve", 8080), ("receive", 19001), ("send", 19001)):
        command = sub.add_parser(action)
        command.add_argument("--bind", required=True)
        command.add_argument("--port", type=int, default=port)
        if action == "serve":
            command.add_argument("--cert", required=True)
            command.add_argument("--key", required=True)
        if action == "send":
            command.add_argument("--dest", required=True)
            command.add_argument("--mbps", type=float, required=True)
            command.add_argument("--lease", type=Path, required=True)
            command.add_argument("--token", required=True)
            command.add_argument("--bounded-catch-up", action="store_true")
            command.add_argument("--queue-packets", type=int)
    args = vars(parser.parse_args())
    {"serve": serve, "receive": receive, "send": send}[args.pop("action")](**args)


if __name__ == "__main__":
    main()
