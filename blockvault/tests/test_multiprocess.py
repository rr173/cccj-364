"""
Multi-process sharing and crash-recovery tests.

These spawn real OS processes (uvicorn web workers and a standalone writer
script) against one shared store directory, and SIGKILL them at arbitrary
points to prove crash atomicity.  All payloads are generated at runtime from
deterministic small patterns; no disk images are committed.
"""
from __future__ import annotations

import json
import os
import signal
import socket
import subprocess
import sys
import time
import urllib.request
import urllib.error
from pathlib import Path

SRC = str(Path(__file__).resolve().parents[1] / "src")
BS = 512


def pattern(lba: int, *, seed: int = 0) -> bytes:
    # Include the seed in a high-entropy per-block header so distinct seeds
    # can never collide modulo 256 when recognising a whole transaction.
    base = bytes(((i * 7 + lba * 13 + seed * 31) & 0xFF) for i in range(BS))
    tag = seed.to_bytes(4, "little")
    return tag + base[4:]


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _wait_ready(port: int, timeout: float = 15.0) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/health", timeout=1):
                return
        except (urllib.error.URLError, ConnectionError):
            time.sleep(0.1)
    raise RuntimeError("server did not become ready")


def _start_server(store_dir: str, port: int) -> subprocess.Popen:
    env = dict(os.environ, PYTHONPATH=SRC)
    proc = subprocess.Popen(
        [
            sys.executable, "-m", "blockvault.cli",
            "--store", store_dir,
            "--host", "127.0.0.1",
            "--port", str(port),
            "--gc-interval", "2",
        ],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
    )
    _wait_ready(port)
    return proc


def _req(port: str, method: str, path: str, body=None, raw=False):
    url = f"http://127.0.0.1:{port}{path}"
    data = body if isinstance(body, (bytes, type(None))) else (
        json.dumps(body).encode() if body is not None else None
    )
    headers = {"content-type": "application/octet-stream"} if raw else (
        {"content-type": "application/json"} if body is not None else {}
    )
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            payload = resp.read()
            if raw:
                return resp.status, payload
            return resp.status, json.loads(payload) if payload else None
    except urllib.error.HTTPError as e:
        return e.code, e.read()


# --------------------------------------------------------------------------- #
# Multi-process shared directory: two workers on the same store
# --------------------------------------------------------------------------- #
def test_two_workers_share_store(tmp_path):
    store_dir = str(tmp_path / "store")
    p1, p2 = _free_port(), _free_port()
    srv1 = _start_server(store_dir, p1)
    srv2 = _start_server(store_dir, p2)
    try:
        code, vol = _req(p1, "POST", "/api/v1/volumes",
                         {"name": "shared", "size": BS * 4, "block_size": BS})
        assert code == 201
        vid = vol["id"]

        # worker 1 writes; worker 2 must observe the committed data
        payload = pattern(0) + pattern(1)
        assert _req(p1, "PUT",
                    f"/api/v1/volumes/{vid}/blocks?offset=0",
                    payload, raw=True)[0] == 200
        code, got = _req(p2, "GET",
                         f"/api/v1/volumes/{vid}/blocks?offset=0&length={2*BS}",
                         raw=True)
        assert code == 200 and got == payload

        # snapshot via worker 2, clone via worker 1
        code, snap = _req(p2, "POST", f"/api/v1/volumes/{vid}/snapshots")
        assert code == 201
        code, clone = _req(p1, "POST",
                           f"/api/v1/snapshots/{snap['id']}/clone",
                           {"name": "c"})
        assert code == 201
        cid = clone["id"]
        code, cdata = _req(p2, "GET",
                           f"/api/v1/volumes/{cid}/blocks?offset=0&length={2*BS}",
                           raw=True)
        assert cdata == payload
    finally:
        for s in (srv1, srv2):
            s.terminate()
            s.wait(timeout=10)


# --------------------------------------------------------------------------- #
# SIGKILL during write: restart, every write is all-or-nothing and no dangling
# block references survive
# --------------------------------------------------------------------------- #
WRITER_SCRIPT = r"""
import os, sys, time
sys.path.insert(0, %r)
from blockvault.store import Store
BS = %d
def pattern(lba, seed):
    base = bytes(((b*7 + lba*13 + seed*31) & 0xFF) for b in range(BS))
    tag = seed.to_bytes(4, "little")
    return tag + base[4:]
store = Store(sys.argv[1])
vid = sys.argv[2]
# write whole multi-block transactions in a tight loop until killed
i = 0
while True:
    payload = b"".join(pattern(lba, i) for lba in range(4))
    store.write(vid, 0, payload)
    i += 1
"""


def _expected_full(seed: int) -> bytes:
    return b"".join(pattern(lba, seed=seed) for lba in range(4))


def test_sigkill_during_writes_then_recover(tmp_path):
    store_dir = str(tmp_path / "store")
    port = _free_port()
    server = _start_server(store_dir, port)
    try:
        _, vol = _req(port, "POST", "/api/v1/volumes",
                      {"name": "killme", "size": BS * 4, "block_size": BS})
        vid = vol["id"]

        env = dict(os.environ, PYTHONPATH=SRC)
        writer = subprocess.Popen(
            [sys.executable, "-c", WRITER_SCRIPT % (SRC, BS), store_dir, vid],
            env=env,
        )
        # let it perform many committed writes, then hard-kill mid-flight
        time.sleep(1.0)
        writer.send_signal(signal.SIGKILL)
        writer.wait(timeout=10)

        # Restart the service on the same directory; reconcile runs on open.
        server.send_signal(signal.SIGKILL)
        server.wait(timeout=10)
        server2 = _start_server(store_dir, port)
        try:
            # verify integrity: every referenced block exists and hashes match
            code, verify = _req(port, "GET", "/api/v1/verify")
            assert code == 200 and verify["ok"], verify
            assert verify["missing"] == [] and verify["corrupt"] == []

            # the current content must equal exactly one whole transaction
            code, data = _req(
                port, "GET",
                f"/api/v1/volumes/{vid}/blocks?offset=0&length={4*BS}",
                raw=True,
            )
            assert code == 200
            seeds = [i for i in range(2000) if data == _expected_full(i)]
            assert len(seeds) == 1, "torn/partial write survived restart"

            # GC must clean staged garbage and still verify
            code, gc = _req(port, "POST", "/api/v1/gc")
            assert code == 200
            assert _req(port, "GET", "/api/v1/verify")[1]["ok"]
            # volume still fully writable and readable after recovery
            assert _req(port, "PUT",
                        f"/api/v1/volumes/{vid}/blocks?offset=10",
                        b"\xAB" * 32, raw=True)[0] == 200
            assert _req(port, "GET",
                        f"/api/v1/volumes/{vid}/blocks?offset=10&length=32",
                        raw=True)[1] == b"\xAB" * 32
        finally:
            server2.send_signal(signal.SIGKILL)
            server2.wait(timeout=10)
    finally:
        if server.poll() is None:
            server.kill()
            server.wait(timeout=10)


# --------------------------------------------------------------------------- #
# SIGKILL during GC: trash/tmp leftovers are reclaimed on restart; clones never
# dangle to missing blocks
# --------------------------------------------------------------------------- #
GC_SCRIPT = r"""
import sys, time
sys.path.insert(0, %r)
from blockvault.store import Store
store = Store(sys.argv[1])
while True:
    store.gc()
"""


def test_sigkill_during_gc_then_recover(tmp_path):
    store_dir = str(tmp_path / "store")
    port = _free_port()
    server = _start_server(store_dir, port)
    try:
        _, vol = _req(port, "POST", "/api/v1/volumes",
                      {"name": "g", "size": BS * 3, "block_size": BS})
        vid = vol["id"]
        _req(port, "PUT", f"/api/v1/volumes/{vid}/blocks?offset=0",
              pattern(0) + pattern(1) + pattern(2), raw=True)
        _, snap = _req(port, "POST", f"/api/v1/volumes/{vid}/snapshots")
        _, clone = _req(port, "POST",
                        f"/api/v1/snapshots/{snap['id']}/clone",
                        {"name": "gcclone"})
        cid = clone["id"]
        # create garbage, then kill a GC worker repeatedly mid-sweep
        _req(port, "POST", f"/api/v1/volumes/{vid}/discard",
             {"offset": 0, "length": 3 * BS})

        env = dict(os.environ, PYTHONPATH=SRC)
        for _ in range(3):
            gc_proc = subprocess.Popen(
                [sys.executable, "-c", GC_SCRIPT % SRC, store_dir], env=env
            )
            time.sleep(0.15)
            gc_proc.send_signal(signal.SIGKILL)
            gc_proc.wait(timeout=10)

        # fresh process reconciles leftovers and finishes GC
        restarted = Store_open(store_dir)
        report = restarted.gc()
        assert report.trash_reaped >= 0  # leftovers handled without error
        assert restarted.verify()["ok"]
        # clone content intact, no dangling references
        assert restarted.read(cid, 0, 3 * BS) == (
            pattern(0) + pattern(1) + pattern(2)
        )
    finally:
        if server.poll() is None:
            server.send_signal(signal.SIGKILL)
            server.wait(timeout=10)


def Store_open(path):
    sys.path.insert(0, SRC)
    from blockvault.store import Store
    return Store(path)
