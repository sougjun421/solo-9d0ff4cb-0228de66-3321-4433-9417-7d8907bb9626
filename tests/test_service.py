"""Tests for the restart-safe lock service.

Run with:  python -m pytest -q

The in-process tests use Starlette's TestClient, which drives the real lifespan
(boot sweep and singleton flock).  ``test_concurrent_handover_live_server``
starts a real uvicorn process so that an upload body can genuinely be in flight
while the lock is handed over.
"""

from __future__ import annotations

import hashlib
import os
import socket
import subprocess
import sys
import threading
import time
from pathlib import Path

import httpx
import pytest
from fastapi.testclient import TestClient

from app.config import Settings
from app.main import create_app


def make_settings(data_dir: Path, *, window: float = 5.0, sweep: float = 0.05, max_bytes: int = 8_000_000) -> Settings:
    return Settings(
        data_dir=data_dir,
        reclaim_window_seconds=window,
        sweep_interval_seconds=sweep,
        max_upload_bytes=max_bytes,
        enforce_singleton=True,
    )


def claim(client: TestClient, asset: str, holder: str, credential: str | None = None):
    body = {"holder": holder}
    if credential is not None:
        body["credential"] = credential
    return client.post(f"/assets/{asset}/lock", json=body)


def put(client: TestClient, asset: str, holder: str, credential: str, data: bytes):
    return client.put(
        f"/assets/{asset}/content",
        headers={"X-Lock-Holder": holder, "X-Lock-Credential": credential},
        content=data,
    )


def release(client: TestClient, asset: str, holder: str, credential: str):
    return client.request(
        "DELETE",
        f"/assets/{asset}/lock",
        json={"holder": holder, "credential": credential},
    )


# ---------------------------------------------------------------- basic flow


def test_claim_upload_download_roundtrip(tmp_path: Path) -> None:
    with TestClient(create_app(make_settings(tmp_path))) as client:
        response = claim(client, "texture", "ws-a")
        assert response.status_code == 200
        grant = response.json()
        assert grant["reclaimed"] is False
        assert grant["committed_generation"] == 0

        payload = b"first texture payload"
        committed = put(client, "texture", "ws-a", grant["credential"], payload)
        assert committed.status_code == 200
        assert committed.json()["sha256"] == hashlib.sha256(payload).hexdigest()
        assert committed.json()["generation"] == 1

        download = client.get("/assets/texture/content")
        assert download.status_code == 200
        assert download.content == payload
        assert download.headers["x-generation"] == "1"
        assert download.headers["etag"] == f'"{hashlib.sha256(payload).hexdigest()}"'


def test_upload_requires_lock(tmp_path: Path) -> None:
    with TestClient(create_app(make_settings(tmp_path))) as client:
        response = put(client, "missing", "ws-a", "no-such-credential", b"data")
        assert response.status_code == 409
        assert response.json()["error"]["code"] == "conflict"
        assert client.get("/assets/missing/content").status_code == 404


def test_wrong_holder_cannot_upload_under_borrowed_credential(tmp_path: Path) -> None:
    with TestClient(create_app(make_settings(tmp_path))) as client:
        grant = claim(client, "a", "ws-a").json()
        response = put(client, "a", "ws-b", grant["credential"], b"evil")
        assert response.status_code == 409


def test_second_holder_waits_while_lock_is_live(tmp_path: Path) -> None:
    with TestClient(create_app(make_settings(tmp_path, window=0.0))) as client:
        grant = claim(client, "a", "ws-a").json()
        assert grant["reclaim_deadline"] is None
        blocked = claim(client, "a", "ws-b")
        assert blocked.status_code == 409

        assert release(client, "a", "ws-a", grant["credential"]).json()["released"] is True
        # A released lock is immediately claimable by anyone.
        assert claim(client, "a", "ws-b").status_code == 200


def test_release_requires_matching_holder_and_credential(tmp_path: Path) -> None:
    with TestClient(create_app(make_settings(tmp_path))) as client:
        grant = claim(client, "a", "ws-a").json()
        bad = release(client, "a", "ws-b", grant["credential"])
        assert bad.status_code == 409
        wrong_secret = release(client, "a", "ws-a", "garbage")
        assert wrong_secret.status_code == 409
        assert wrong_secret.json()["error"]["code"] == "stale_credential"


# ---------------------------------------------------------------- restart


def test_restart_keeps_lock_for_original_holder_and_reclaims(tmp_path: Path) -> None:
    settings = make_settings(tmp_path, window=10.0)
    with TestClient(create_app(settings)) as client:
        grant = claim(client, "tex", "ws-a").json()
        old_credential = grant["credential"]

    # New process, same volume.
    with TestClient(create_app(settings)) as client:
        view = client.get("/assets").json()["assets"][0]
        assert view["locked"] is True
        assert view["lock"]["holder"] == "ws-a"
        assert view["lock"]["reclaim_deadline"] is not None

        # Anyone else is locked out while the original holder's window is open.
        blocked = claim(client, "tex", "ws-b")
        assert blocked.status_code == 409
        assert blocked.json()["error"]["code"] == "conflict"

        # The original holder swaps the old credential for a fresh one.
        reclaimed = claim(client, "tex", "ws-a", old_credential)
        assert reclaimed.status_code == 200
        fresh = reclaimed.json()
        assert fresh["reclaimed"] is True
        assert fresh["credential"] != old_credential
        assert fresh["reclaim_deadline"] is None

        # The superseded credential can never commit.
        stale = put(client, "tex", "ws-a", old_credential, b"stale")
        assert stale.status_code == 409
        assert stale.json()["error"]["code"] == "stale_credential"

        ok = put(client, "tex", "ws-a", fresh["credential"], b"fresh")
        assert ok.status_code == 200
        assert client.get("/assets/tex/content").content == b"fresh"


def test_live_lock_cannot_be_reclaimed_with_its_own_credential(tmp_path: Path) -> None:
    # Reclaim exists for restart orphans only; replaying a live credential
    # must not mint a second grant behind the same lock.
    with TestClient(create_app(make_settings(tmp_path, window=30.0))) as client:
        grant = claim(client, "a", "ws-a").json()
        replay = claim(client, "a", "ws-a", grant["credential"])
        assert replay.status_code == 409
        # The original grant is untouched and still usable.
        assert put(client, "a", "ws-a", grant["credential"], b"ok").status_code == 200


def test_wrong_holder_cannot_reclaim_with_original_credential(tmp_path: Path) -> None:
    settings = make_settings(tmp_path, window=10.0)
    with TestClient(create_app(settings)) as client:
        grant = claim(client, "tex", "ws-a").json()

    with TestClient(create_app(settings)) as client:
        response = claim(client, "tex", "ws-b", grant["credential"])
        assert response.status_code == 409


def test_reclaim_window_expiry_releases_lock(tmp_path: Path) -> None:
    settings = make_settings(tmp_path, window=0.25, sweep=0.05)
    with TestClient(create_app(settings)) as client:
        grant = claim(client, "tex", "ws-a").json()
        put(client, "tex", "ws-a", grant["credential"], b"before restart")

    with TestClient(create_app(settings)) as client:
        # The old credential stops working once the window lapses.
        time.sleep(0.45)
        late = claim(client, "tex", "ws-a", grant["credential"])
        assert late.status_code == 409
        assert late.json()["error"]["code"] == "conflict"

        # The lock has been released and the file is still downloadable: an
        # orphaned lock never hides the last complete commit.
        assert client.get("/assets/tex/content").content == b"before restart"
        view = client.get("/assets").json()["assets"][0]
        assert view["locked"] is False

        # A different workstation can now claim normally.
        new = claim(client, "tex", "ws-b")
        assert new.status_code == 200
        assert new.json()["reclaimed"] is False
        assert new.json()["committed_generation"] == 1


def test_unlocked_file_is_claimable_after_restart(tmp_path: Path) -> None:
    settings = make_settings(tmp_path, window=10.0)
    with TestClient(create_app(settings)) as client:
        grant = claim(client, "free", "ws-a").json()
        put(client, "free", "ws-a", grant["credential"], b"v1")
        release(client, "free", "ws-a", grant["credential"])

    with TestClient(create_app(settings)) as client:
        response = claim(client, "free", "ws-b")
        assert response.status_code == 200
        assert response.json()["reclaimed"] is False
        assert response.json()["committed_generation"] == 1
        assert client.get("/assets/free/content").content == b"v1"


def test_restart_restamps_shorter_existing_deadline(tmp_path: Path) -> None:
    settings = make_settings(tmp_path, window=10.0)
    with TestClient(create_app(settings)) as client:
        claim(client, "tex", "ws-a")

    # First restart stamps boot + 10s.  A second quick restart must not
    # extend the window indefinitely; it keeps the earlier deadline.
    with TestClient(create_app(settings)) as client:
        first = client.get("/assets").json()["assets"][0]["lock"]["reclaim_deadline"]
    time.sleep(0.1)
    with TestClient(create_app(settings)) as client:
        second = client.get("/assets").json()["assets"][0]["lock"]["reclaim_deadline"]
    assert second == first


# ---------------------------------------------------------------- concurrency


def test_concurrent_handover_live_server(tmp_path: Path) -> None:
    """An upload finishing after handover must not overwrite the file.

    A real uvicorn process is used so the PUT body can be in flight while the
    lock is released and re-claimed by another workstation.
    """
    port = _free_port()
    env = dict(os.environ)
    env.update(
        {
            "ASSET_DATA_DIR": str(tmp_path),
            "ASSET_RECLAIM_WINDOW_SECONDS": "30",
            "ASSET_SWEEP_INTERVAL_SECONDS": "1",
            "PYTHONPATH": str(Path(__file__).resolve().parents[1])
            + os.pathsep
            + os.environ.get("PYTHONPATH", ""),
        }
    )
    proc = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "uvicorn",
            "app.main:app",
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
            "--log-level",
            "warning",
        ],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    base = f"http://127.0.0.1:{port}"
    try:
        _wait_for(base)
        with httpx.Client(base_url=base, timeout=30) as client:
            grant_a = client.post("/assets/race/lock", json={"holder": "ws-a"}).json()
            committed = client.put(
                "/assets/race/content",
                headers={"X-Lock-Holder": "ws-a", "X-Lock-Credential": grant_a["credential"]},
                content=b"old-version",
            )
            assert committed.status_code == 200

            # ws-a still holds its lock after the commit (a commit does not
            # implicitly release it) and starts a slow replacement upload.
            old_credential = grant_a["credential"]
            started = threading.Event()
            proceed = threading.Event()

            def slow_body():
                yield b"new-version-from-a-"
                started.set()
                proceed.wait(timeout=20)
                yield b"should-never-land"

            result: dict[str, object] = {}

            def uploader():
                try:
                    response = client.put(
                        "/assets/race/content",
                        headers={
                            "X-Lock-Holder": "ws-a",
                            "X-Lock-Credential": old_credential,
                        },
                        content=slow_body(),
                    )
                    result["status"] = response.status_code
                    result["json"] = response.json()
                except Exception as exc:  # pragma: no cover - diagnostic
                    result["error"] = repr(exc)

            thread = threading.Thread(target=uploader)
            thread.start()
            started.wait(timeout=10)

            # Handover while the body is in flight.
            assert (
                client.request(
                    "DELETE",
                    "/assets/race/lock",
                    json={"holder": "ws-a", "credential": old_credential},
                ).json()["released"]
                is True
            )
            grant_b = client.post("/assets/race/lock", json={"holder": "ws-b"}).json()
            assert grant_b["reclaimed"] is False

            proceed.set()
            thread.join(timeout=20)
            assert result["status"] == 409, result
            assert client.get("/assets/race/content").content == b"old-version"

            # ws-b's own upload under its fresh grant is accepted.
            accepted = client.put(
                "/assets/race/content",
                headers={"X-Lock-Holder": "ws-b", "X-Lock-Credential": grant_b["credential"]},
                content=b"version-from-b",
            )
            assert accepted.status_code == 200
            assert client.get("/assets/race/content").content == b"version-from-b"
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:  # pragma: no cover
            proc.kill()
            proc.wait(timeout=5)


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def _wait_for(base: str, timeout: float = 15.0) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            if httpx.get(f"{base}/healthz", timeout=0.5).status_code == 200:
                return
        except httpx.HTTPError:
            time.sleep(0.05)
    raise RuntimeError("test server did not start")


# ---------------------------------------------------------------- singleton


def test_second_instance_on_same_volume_is_rejected(tmp_path: Path) -> None:
    settings = make_settings(tmp_path)
    with TestClient(create_app(settings)):
        with pytest.raises(RuntimeError):
            with TestClient(create_app(settings)):
                pass
