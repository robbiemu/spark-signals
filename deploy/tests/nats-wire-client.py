#!/usr/bin/env python3
"""Minimal NATS test client that reads credentials from a protected env file.

Secrets never cross process arguments. This intentionally implements only the
Core NATS operations used by the deployment tests: permission probes and a
reconnecting subscriber.
"""

from __future__ import annotations

import argparse
import json
import socket
import sys
import time
from pathlib import Path
from urllib.parse import urlparse


class NatsError(RuntimeError):
    pass


def load_env(path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        values[key.strip()] = value.strip()
    for key in ("NATS_URL", "NATS_USER", "NATS_PASSWORD"):
        if not values.get(key):
            raise NatsError(f"required key missing from env file: {key}")
    return values


class Client:
    def __init__(self, host: str, port: int, user: str, password: str):
        self.host = host
        self.port = port
        self.user = user
        self.password = password
        self.sock: socket.socket | None = None
        self.buffer = bytearray()

    def close(self) -> None:
        if self.sock is not None:
            try:
                self.sock.close()
            finally:
                self.sock = None
        self.buffer.clear()

    def send(self, payload: bytes) -> None:
        if self.sock is None:
            raise OSError("NATS socket is not connected")
        self.sock.sendall(payload)

    def _read_line(self, deadline: float) -> bytes:
        while True:
            marker = self.buffer.find(b"\r\n")
            if marker >= 0:
                line = bytes(self.buffer[:marker])
                del self.buffer[: marker + 2]
                return line
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("timed out waiting for NATS frame")
            if self.sock is None:
                raise OSError("NATS socket is not connected")
            self.sock.settimeout(min(remaining, 2.0))
            chunk = self.sock.recv(65536)
            if not chunk:
                raise ConnectionError("NATS connection closed")
            self.buffer.extend(chunk)

    def _read_exact(self, size: int, deadline: float) -> bytes:
        while len(self.buffer) < size:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("timed out waiting for NATS payload")
            if self.sock is None:
                raise OSError("NATS socket is not connected")
            self.sock.settimeout(min(remaining, 2.0))
            chunk = self.sock.recv(65536)
            if not chunk:
                raise ConnectionError("NATS connection closed")
            self.buffer.extend(chunk)
        payload = bytes(self.buffer[:size])
        del self.buffer[:size]
        return payload

    def frame(self, deadline: float) -> tuple[str, bytes | None]:
        line = self._read_line(deadline)
        if line.startswith(b"MSG "):
            fields = line.split()
            try:
                size = int(fields[-1])
            except (ValueError, IndexError) as exc:
                raise NatsError("malformed NATS MSG frame") from exc
            payload = self._read_exact(size, deadline)
            if self._read_exact(2, deadline) != b"\r\n":
                raise NatsError("malformed NATS MSG terminator")
            return "MSG", payload
        if line.startswith(b"-ERR"):
            return "ERR", line
        if line == b"PING":
            self.send(b"PONG\r\n")
            return "PING", None
        if line == b"PONG":
            return "PONG", None
        if line.startswith(b"+OK"):
            return "OK", None
        if line.startswith(b"INFO "):
            return "INFO", None
        return "OTHER", line

    def connect(self, timeout: float = 4.0) -> None:
        self.close()
        self.sock = socket.create_connection((self.host, self.port), timeout=timeout)
        deadline = time.monotonic() + timeout
        while True:
            kind, _ = self.frame(deadline)
            if kind == "INFO":
                break
        connect = json.dumps(
            {
                "user": self.user,
                "pass": self.password,
                "verbose": True,
                "pedantic": False,
            },
            separators=(",", ":"),
        ).encode("utf-8")
        self.send(b"CONNECT " + connect + b"\r\nPING\r\n")
        while True:
            kind, payload = self.frame(deadline)
            if kind == "ERR":
                raise NatsError(f"NATS authentication rejected: {payload!r}")
            if kind == "PONG":
                return


def client_from_env(path: Path) -> Client:
    values = load_env(path)
    parsed = urlparse(values["NATS_URL"])
    if parsed.scheme not in ("nats", ""):
        raise NatsError("NATS_URL must use the nats scheme")
    host = parsed.hostname or "127.0.0.1"
    port = parsed.port or 4222
    return Client(host, port, values["NATS_USER"], values["NATS_PASSWORD"])


def permission_probe(client: Client, operation: str, subject: str) -> int:
    try:
        client.connect()
        if operation == "pub":
            client.send(
                b"PUB "
                + subject.encode("utf-8")
                + b" 1\r\nx\r\nPING\r\n"
            )
        else:
            client.send(b"SUB " + subject.encode("utf-8") + b" 1\r\nPING\r\n")
        deadline = time.monotonic() + 4.0
        while True:
            kind, _ = client.frame(deadline)
            if kind == "ERR":
                return 1
            if kind == "PONG":
                return 0
    except (OSError, TimeoutError, NatsError):
        return 1
    finally:
        client.close()


def subscribe_reconnecting(
    client: Client,
    subject: str,
    count: int,
    output: Path,
    timeout: float,
) -> int:
    deadline = time.monotonic() + timeout
    received = 0
    with output.open("wb") as stream:
        while received < count and time.monotonic() < deadline:
            try:
                client.connect()
                client.send(
                    b"SUB " + subject.encode("utf-8") + b" 1\r\nPING\r\n"
                )
                while received < count and time.monotonic() < deadline:
                    kind, payload = client.frame(deadline)
                    if kind == "ERR":
                        raise NatsError("NATS subscription was rejected")
                    if kind == "MSG" and payload is not None:
                        stream.write(payload)
                        if not payload.endswith(b"\n"):
                            stream.write(b"\n")
                        stream.flush()
                        received += 1
            except (OSError, TimeoutError, ConnectionError):
                client.close()
                time.sleep(0.25)
                continue
            except NatsError:
                return 1
            finally:
                client.close()
    return 0 if received == count else 1


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--env-file", required=True, type=Path)
    subparsers = parser.add_subparsers(dest="operation", required=True)

    for name in ("pub", "sub"):
        probe = subparsers.add_parser(name)
        probe.add_argument("--subject", required=True)

    subscriber = subparsers.add_parser("subscribe-reconnect")
    subscriber.add_argument("--subject", required=True)
    subscriber.add_argument("--count", type=int, required=True)
    subscriber.add_argument("--output", required=True, type=Path)
    subscriber.add_argument("--timeout", type=float, default=45.0)

    args = parser.parse_args()
    try:
        client = client_from_env(args.env_file)
        if args.operation in ("pub", "sub"):
            return permission_probe(client, args.operation, args.subject)
        return subscribe_reconnecting(
            client, args.subject, args.count, args.output, args.timeout
        )
    except (OSError, ValueError, NatsError) as exc:
        print(f"nats-wire-client: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
