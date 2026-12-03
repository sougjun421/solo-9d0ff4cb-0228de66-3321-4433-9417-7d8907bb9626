"""Hand-run demonstration of restart reclaim and concurrent handover.

Starts real uvicorn processes against a temp volume, kills the service with
SIGKILL (the harshest restart), and checks the two scenarios by hand:

    python scripts/demo.py      (with dependencies installed)

It prints a readable transcript and exits non-zero on any failed check.
"""

from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


class Server:
    def __init__(self, data_dir: str, port: int, window: float) -> None:
        self.port = port
        self.env = dict(
            os.environ,
            ASSET_DATA_DIR=data_dir,
            ASSET_RECLAIM_WINDOW_SECONDS=str(window),
            ASSET_SWEEP_INTERVAL_SECONDS="0.2",
            PYTHONPATH=str(ROOT) + os.pathsep + os.environ.get("PYTHONPATH", ""),
        )
        self.proc: subprocess.Popen | None = None

    def start(self) -> "Server":
        self.proc = subprocess.Popen(
            [sys.executable, "-m", "uvicorn", "app.main:app", "--host", "127.0.0.1",
             "--port", str(self.port), "--log-level", "warning"],
            cwd=str(ROOT),
            env=self.env,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        deadline = time.time() + 15
        while time.time() < deadline:
            try:
                self.request("GET", "/healthz")
                return self
            except (urllib.error.URLError, ConnectionError):
                time.sleep(0.05)
        raise RuntimeError("server did not start")

    def kill(self) -> None:
        if self.proc is not None:
            self.proc.send_signal(signal.SIGKILL)
            self.proc.wait()
            self.proc = None
            time.sleep(0.1)  # let the OS release the singleton flock

    def request(self, method: str, path: str, body=None, headers=None):
        if body is None:
            data = None
            hdrs = headers or {}
        elif isinstance(body, (bytes, bytearray)):
            data = bytes(body)
            hdrs = headers or {}
        else:
            data = json.dumps(body).encode()
            hdrs = {"content-type": "application/json", **(headers or {})}
        request = urllib.request.Request(
            f"http://127.0.0.1:{self.port}{path}", data=data, method=method, headers=hdrs
        )
        try:
            with urllib.request.urlopen(request, timeout=15) as response:
                return response.status, response.read()
        except urllib.error.HTTPError as exc:
            return exc.code, exc.read()


def check(label: str, condition: bool, detail: str = "") -> None:
    print(f"[{'PASS' if condition else 'FAIL'}] {label}{(' — ' + detail) if detail else ''}")
    if not condition:
        raise SystemExit(1)


def main() -> None:
    data_dir = tempfile.mkdtemp(prefix="asset-demo-")
    port = 8200
    print(f"volume: {data_dir}")

    print("\n== restart reclaim ==")
    server = Server(data_dir, port, window=10).start()
    status, body = server.request("POST", "/assets/tex/lock", {"holder": "ws-01"})
    grant = json.loads(body)
    credential = grant["credential"]
    check("workstation claims lock", status == 200, f"reclaimed={grant['reclaimed']}")
    status, body = server.request(
        "PUT", "/assets/tex/content", b"version-A",
        {"X-Lock-Holder": "ws-01", "X-Lock-Credential": credential},
    )
    check("workstation commits version A", status == 200, body.decode())

    server.kill()
    server = Server(data_dir, port, window=10).start()
    status, body = server.request("GET", "/assets")
    state = json.loads(body)["assets"][0]
    check(
        "lock survives restart, reserved for its holder",
        state["locked"] and state["lock"]["holder"] == "ws-01",
        f"deadline={state['lock']['reclaim_deadline']}",
    )
    status, _ = server.request("POST", "/assets/tex/lock", {"holder": "ws-02"})
    check("other workstation is locked out during the window", status == 409)

    status, body = server.request(
        "POST", "/assets/tex/lock", {"holder": "ws-01", "credential": credential}
    )
    reclaimed = json.loads(body) if status == 200 else {}
    check(
        "original holder reclaims with its old credential",
        status == 200 and reclaimed["reclaimed"] is True,
        "new credential issued",
    )
    fresh = reclaimed["credential"]
    status, body = server.request(
        "PUT", "/assets/tex/content", b"stale-A",
        {"X-Lock-Holder": "ws-01", "X-Lock-Credential": credential},
    )
    check("superseded credential cannot commit", status == 409, body.decode())
    status, body = server.request(
        "PUT", "/assets/tex/content", b"version-B",
        {"X-Lock-Holder": "ws-01", "X-Lock-Credential": fresh},
    )
    check("fresh credential commits version B", status == 200, body.decode())
    status, body = server.request("GET", "/assets/tex/content")
    check("download returns the latest complete commit", body == b"version-B", repr(body))
    server.kill()

    print("\n== reclaim window expiry ==")
    server = Server(data_dir, port, window=1.0).start()
    status, body = server.request("POST", "/assets/tex2/lock", {"holder": "ws-01"})
    grant2 = json.loads(body)
    server.kill()
    server = Server(data_dir, port, window=1.0).start()
    time.sleep(1.4)
    status, _ = server.request(
        "POST", "/assets/tex2/lock", {"holder": "ws-01", "credential": grant2["credential"]}
    )
    check("late reclaim is refused after the window", status == 409)
    status, body = server.request("POST", "/assets/tex2/lock", {"holder": "ws-02"})
    check(
        "unclaimed lock is released to everyone",
        status == 200,
        f"reclaimed={json.loads(body)['reclaimed']}",
    )
    server.kill()

    print("\n== concurrent handover ==")
    server = Server(data_dir, port, window=10).start()
    status, body = server.request("POST", "/assets/race/lock", {"holder": "ws-a"})
    grant_a = json.loads(body)
    server.request(
        "PUT", "/assets/race/content", b"old-version",
        {"X-Lock-Holder": "ws-a", "X-Lock-Credential": grant_a["credential"]},
    )
    started, proceed = threading.Event(), threading.Event()
    outcome: dict[str, object] = {}

    def slow_put() -> None:
        """Send one chunk of a chunked upload, wait, then finish it."""
        import socket

        sock = socket.create_connection(("127.0.0.1", port), timeout=20)
        headers = (
            "PUT /assets/race/content HTTP/1.1\r\n"
            f"Host: 127.0.0.1:{port}\r\n"
            "Transfer-Encoding: chunked\r\n"
            "X-Lock-Holder: ws-a\r\n"
            f"X-Lock-Credential: {grant_a['credential']}\r\n"
            "Content-Type: application/octet-stream\r\n\r\n"
        )
        sock.sendall(headers.encode())

        def chunk(payload: bytes) -> bytes:
            return b"%X\r\n" % len(payload) + payload + b"\r\n"

        sock.sendall(chunk(b"late-half-"))
        started.set()
        proceed.wait(timeout=20)
        sock.sendall(chunk(b"must-not-land") + b"0\r\n\r\n")
        response = sock.recv(4096).decode(errors="replace")
        sock.close()
        outcome["status_line"] = response.splitlines()[0] if response else ""

    thread = threading.Thread(target=slow_put)
    thread.start()
    started.wait(timeout=5)
    # Handover: ws-a releases, ws-b claims and commits while ws-a's upload is
    # still in flight.
    status, _ = server.request(
        "DELETE", "/assets/race/lock",
        {"holder": "ws-a", "credential": grant_a["credential"]},
    )
    status, body = server.request("POST", "/assets/race/lock", {"holder": "ws-b"})
    grant_b = json.loads(body)
    status, _ = server.request(
        "PUT", "/assets/race/content", b"version-from-b",
        {"X-Lock-Holder": "ws-b", "X-Lock-Credential": grant_b["credential"]},
    )
    check("new holder commits after handover", status == 200)
    proceed.set()
    thread.join(timeout=20)
    status_line = outcome.get("status_line", "")
    check(
        "in-flight upload from the previous holder is rejected after handover",
        status_line.startswith("HTTP/1.1 409"),
        status_line,
    )
    status, body = server.request("GET", "/assets/race/content")
    check("previous holder did not overwrite the file", body == b"version-from-b", repr(body))
    server.kill()

    print("\nall checks passed")


if __name__ == "__main__":
    main()
