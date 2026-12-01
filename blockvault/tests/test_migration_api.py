"""
HTTP-level tests for online volume migration.

Two store directories are served by real uvicorn processes (several web
workers per directory where noted), exactly like the production layout in
which each directory keeps its own metadata and block files.  All payloads
are small deterministic byte arrays generated at runtime.
"""
from __future__ import annotations

import json
import os
import signal
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

SRC = str(Path(__file__).resolve().parents[1] / "src")
sys.path.insert(0, SRC)

from blockvault.api import create_app  # noqa: E402

BS = 256


def pat(lba: int, seed: int = 0) -> bytes:
    tag = seed.to_bytes(4, "little")
    base = bytes(((i * 7 + lba * 13 + seed * 31) & 0xFF) for i in range(BS))
    return tag + base[4:]


def full(seed: int, n: int) -> bytes:
    return b"".join(pat(lba, seed) for lba in range(n))


# --------------------------------------------------------------------------- #
# In-process ASGI client tests (two apps, two directories)
# --------------------------------------------------------------------------- #
@pytest.fixture()
def clients(tmp_path):
    src_dir = str(tmp_path / "src")
    tgt_dir = str(tmp_path / "tgt")
    os.makedirs(src_dir)
    os.makedirs(tgt_dir)
    src_app = create_app(src_dir, gc_interval=0, migration_async=False)
    tgt_app = create_app(tgt_dir, gc_interval=0, migration_async=False)
    with TestClient(src_app) as sc, TestClient(tgt_app) as tc:
        yield sc, tc, src_dir, tgt_dir


def _make(client, name, nblocks, block_size=BS):
    r = client.post(
        "/api/v1/volumes",
        json={"name": name, "size": block_size * nblocks,
              "block_size": block_size},
    )
    assert r.status_code == 201, r.text
    return r.json()["id"]


def _write(client, vid, offset, payload):
    return client.put(
        f"/api/v1/volumes/{vid}/blocks",
        params={"offset": offset},
        content=payload,
        headers={"content-type": "application/octet-stream"},
    )


def _read(client, vid, offset, length):
    return client.get(
        f"/api/v1/volumes/{vid}/blocks",
        params={"offset": offset, "length": length},
    )


def test_migration_lifecycle_over_http(clients):
    sc, tc, src_dir, tgt_dir = clients
    n = 6
    vid = _make(sc, "httpvol", n)
    payload = full(0, n)
    assert _write(sc, vid, 0, payload).status_code == 200

    # start
    r = sc.post(
        "/api/v1/migrations",
        json={"volume_id": vid, "target_store": tgt_dir,
              "request_id": "http-1"},
    )
    assert r.status_code == 202, r.text
    job = r.json()
    assert job["request_id"] == "http-1"
    assert job["done"] is False

    # progress query
    r = sc.get("/api/v1/migrations/http-1")
    assert r.status_code == 200
    assert r.json()["state"] == "completed"
    assert r.json()["new_location"] == tgt_dir

    # listing
    jobs = sc.get("/api/v1/migrations").json()
    assert any(j["request_id"] == "http-1" for j in jobs)

    # old address: explicit redirect information, not a silent failure
    r = _read(sc, vid, 0, BS)
    assert r.status_code == 503
    body = r.json()
    assert body["error"] == "MigrationUnavailable"
    assert body["state"] == "completed"
    assert body["new_location"] == tgt_dir
    assert body["volume_id"] == vid
    assert r.headers.get("retry-after") == "1"

    # target serves the exact content and keeps id/name/size
    tv = tc.get(f"/api/v1/volumes/{vid}").json()
    assert tv["name"] == "httpvol"
    assert tv["size"] == BS * n
    assert _read(tc, vid, 0, BS * n).content == payload

    # target is independent of the source directory
    assert _write(tc, vid, 7, b"\xc3" * 9).status_code == 200
    assert _read(tc, vid, 7, 9).content == b"\xc3" * 9


def test_migration_collision_refused_over_http(clients):
    sc, tc, src_dir, tgt_dir = clients
    vid = _make(sc, "nameclash", 3)
    _write(sc, vid, 0, full(0, 3))
    # target already has a volume with the same name
    other = _make(tc, "nameclash", 2)
    sentinel = b"\x06" * BS
    _write(tc, other, 0, sentinel)

    r = sc.post(
        "/api/v1/migrations",
        json={"volume_id": vid, "target_store": tgt_dir,
              "request_id": "http-2"},
    )
    assert r.status_code == 409
    assert "name" in r.json()["detail"]
    # pre-existing target data untouched, source still authoritative
    assert _read(tc, other, 0, BS).content == sentinel
    assert _read(sc, vid, 0, BS).content == pat(0)
    assert sc.get("/api/v1/migrations/http-2").status_code == 404


def test_cancel_over_http_restores_service(clients):
    sc, tc, src_dir, tgt_dir = clients
    vid = _make(sc, "cancelme", 4)
    _write(sc, vid, 0, full(0, 4))
    mgr = sc.app.state.migrations
    # prepare only, so the job is still in flight when we cancel it
    mgr.start(vid, tgt_dir, request_id="http-3")
    assert mgr.get_job("http-3")["state"] == "initializing"
    mgr._copy_pass("http-3")
    assert mgr.get_job("http-3")["state"] == "copying"

    r = sc.post("/api/v1/migrations/http-3/cancel")
    assert r.status_code == 200
    assert r.json()["state"] == "cancelled"

    # source keeps serving; target exposes nothing
    assert _read(sc, vid, 0, BS).content == pat(0)
    assert tc.get(f"/api/v1/volumes/{vid}").status_code == 404
    # GC on the target reclaims the staged blocks
    assert tc.post("/api/v1/gc").status_code == 200
    assert tc.get("/api/v1/verify").json()["ok"]


def test_failed_job_continue_endpoint(clients):
    sc, tc, src_dir, tgt_dir = clients
    vid = _make(sc, "failme", 5)
    _write(sc, vid, 0, full(0, 5))
    store = sc.app.state.store
    mgr = sc.app.state.migrations
    mgr.start(vid, tgt_dir, request_id="http-4")
    mgr._copy_pass("http-4")
    # force the job into failed, then continue via the API
    job = mgr.get_job("http-4")
    job["state"] = "failed"
    job["error"] = "boom"
    from blockvault.migration import Coordinator

    Coordinator(store, tgt_dir).write("http-4", job)

    r = sc.post("/api/v1/migrations/http-4/continue")
    assert r.status_code == 200
    assert r.json()["state"] == "completed"
    assert _read(tc, vid, 0, BS * 5).content == full(0, 5)


def test_same_request_id_retry_is_idempotent_over_http(clients):
    sc, tc, src_dir, tgt_dir = clients
    vid = _make(sc, "idem", 3)
    _write(sc, vid, 0, full(0, 3))
    body = {"volume_id": vid, "target_store": tgt_dir, "request_id": "idem-1"}
    assert sc.post("/api/v1/migrations", json=body).status_code == 202
    # post-takeover write
    _write(tc, vid, 3, b"\xd4" * 5)
    # retry with the same request id: 202, same job, no second volume
    r = sc.post("/api/v1/migrations", json=body)
    assert r.status_code == 202
    assert r.json()["state"] == "completed"
    assert _read(tc, vid, 3, 5).content == b"\xd4" * 5
    assert len(tc.get("/api/v1/volumes").json()) == 1


def test_progress_unknown_id_404(clients):
    sc, *_ = clients
    assert sc.get("/api/v1/migrations/nope").status_code == 404


# --------------------------------------------------------------------------- #
# Real multi-process deployment: uvicorn workers + SIGKILL recovery
# --------------------------------------------------------------------------- #
def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _wait_ready(port: int, timeout: float = 15.0) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with urllib.request.urlopen(
                f"http://127.0.0.1:{port}/health", timeout=1
            ):
                return
        except (urllib.error.URLError, ConnectionError):
            time.sleep(0.1)
    raise RuntimeError("server did not become ready")


def _start_server(store_dir: str, port: int, env_extra: dict | None = None):
    env = dict(os.environ, PYTHONPATH=SRC)
    if env_extra:
        env.update(env_extra)
    proc = subprocess.Popen(
        [
            sys.executable, "-m", "blockvault.cli",
            "--store", store_dir,
            "--host", "127.0.0.1",
            "--port", str(port),
            "--gc-interval", "1",
        ],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
    )
    _wait_ready(port)
    return proc


def _req(port, method, path, body=None, raw=False):
    url = f"http://127.0.0.1:{port}{path}"
    data = body if isinstance(body, (bytes, type(None))) else (
        json.dumps(body).encode() if body is not None else None
    )
    headers = (
        {"content-type": "application/octet-stream"} if raw
        else ({"content-type": "application/json"} if body is not None else {})
    )
    request = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(request, timeout=15) as resp:
            payload = resp.read()
            if raw:
                return resp.status, payload, dict(resp.headers)
            return resp.status, (json.loads(payload) if payload else None), dict(resp.headers)
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read()), dict(e.headers)


def test_real_processes_migration_with_sigkill_and_restart(tmp_path):
    src_dir = str(tmp_path / "src")
    tgt_dir = str(tmp_path / "tgt")
    os.makedirs(src_dir)
    os.makedirs(tgt_dir)
    sp, tp = _free_port(), _free_port()
    src_srv = _start_server(src_dir, sp)
    tgt_srv = _start_server(tgt_dir, tp)
    n = 12
    try:
        _, vol, _ = _req(sp, "POST", "/api/v1/volumes",
                         {"name": "procvol", "size": BS * n, "block_size": BS})
        vid = vol["id"]
        _req(sp, "PUT", f"/api/v1/volumes/{vid}/blocks?offset=0",
             full(0, n), raw=True)

        # start with an ingest delay so a hard kill lands mid-copy
        code, job, _ = _req(
            sp, "POST", "/api/v1/migrations",
            {"volume_id": vid, "target_store": tgt_dir, "request_id": "proc-1"},
        )
        assert code == 202
        rid = job["request_id"]
        time.sleep(0.4)

        # hard-kill the source web process mid-migration
        src_srv.send_signal(signal.SIGKILL)
        src_srv.wait(timeout=10)

        # job is durable and queryable after restart; validated progress kept
        src_srv2 = _start_server(
            src_dir, sp, env_extra={"BLOCKVAULT_INGEST_DELAY": "0"}
        )
        try:
            code, job2, _ = _req(sp, "GET", f"/api/v1/migrations/{rid}")
            assert code == 200
            assert job2["request_id"] == rid
            assert job2["blocks_verified"] >= 1

            # nudge it to completion (background scheduler also retries)
            deadline = time.time() + 20
            while time.time() < deadline:
                code, job3, _ = _req(sp, "GET", f"/api/v1/migrations/{rid}")
                if job3["state"] == "completed":
                    break
                time.sleep(0.2)
            assert job3["state"] == "completed"

            # target took over with full content and serves IO independently
            code, tv, _ = _req(tp, "GET", f"/api/v1/volumes/{vid}")
            assert code == 200 and tv["name"] == "procvol"
            code, data, _ = _req(
                tp, "GET",
                f"/api/v1/volumes/{vid}/blocks?offset=0&length={BS * n}",
                raw=True,
            )
            assert code == 200 and data == full(0, n)

            # old address explicitly advertises the new location
            code, err, headers = _req(
                sp, "GET",
                f"/api/v1/volumes/{vid}/blocks?offset=0&length=1",
            )
            assert code == 503
            assert err["error"] == "MigrationUnavailable"
            assert err["new_location"] == tgt_dir
            assert err["volume_id"] == vid
            assert {k.lower(): v for k, v in headers.items()}.get(
                "retry-after"
            ) == "1"
        finally:
            src_srv2.send_signal(signal.SIGKILL)
            src_srv2.wait(timeout=10)
    finally:
        for srv in (src_srv, tgt_srv):
            if srv.poll() is None:
                srv.send_signal(signal.SIGKILL)
                srv.wait(timeout=10)


def test_two_web_workers_per_store_share_migration_state(tmp_path):
    src_dir = str(tmp_path / "src")
    tgt_dir = str(tmp_path / "tgt")
    os.makedirs(src_dir)
    os.makedirs(tgt_dir)
    sp1, sp2, tp = _free_port(), _free_port(), _free_port()
    w1 = _start_server(src_dir, sp1)
    w2 = _start_server(src_dir, sp2)
    tw = _start_server(tgt_dir, tp)
    try:
        _, vol, _ = _req(sp1, "POST", "/api/v1/volumes",
                         {"name": "multi", "size": BS * 4, "block_size": BS})
        vid = vol["id"]
        _req(sp1, "PUT", f"/api/v1/volumes/{vid}/blocks?offset=0",
             full(0, 4), raw=True)

        # start via worker 1, query/progress via worker 2: shared durable state
        code, _, _ = _req(
            sp1, "POST", "/api/v1/migrations",
            {"volume_id": vid, "target_store": tgt_dir, "request_id": "mw-1"},
        )
        assert code == 202
        deadline = time.time() + 20
        while time.time() < deadline:
            code, job, _ = _req(sp2, "GET", "/api/v1/migrations/mw-1")
            if job["state"] == "completed":
                break
            time.sleep(0.2)
        assert job["state"] == "completed"

        # both source workers now redirect to the same new location
        for port in (sp1, sp2):
            code, body, headers = _req(
                port, "GET",
                f"/api/v1/volumes/{vid}/blocks?offset=0&length=1",
                raw=True,
            )
            assert code == 503
            assert body["new_location"] == tgt_dir

        # target serves the content
        code, data, _ = _req(
            tp, "GET",
            f"/api/v1/volumes/{vid}/blocks?offset=0&length={BS * 4}",
            raw=True,
        )
        assert data == full(0, 4)
    finally:
        for srv in (w1, w2, tw):
            if srv.poll() is None:
                srv.send_signal(signal.SIGKILL)
                srv.wait(timeout=10)


# --------------------------------------------------------------------------- #
# Live migration under concurrent cross-block writes and discards
# --------------------------------------------------------------------------- #
CHURN_SCRIPT = r"""
import sys, time
sys.path.insert(0, %r)
from blockvault.store import Store
from blockvault.migration import MigrationUnavailable, NotFound

BS = %d

def pat(lba, seed):
    tag = seed.to_bytes(4, "little")
    base = bytes(((i * 7 + lba * 13 + seed * 31) & 0xFF) for i in range(BS))
    return tag + base[4:]

store = Store(sys.argv[1])
vid = sys.argv[2]
deadline = time.time() + float(sys.argv[3])
k = 0
# Independent byte model of the source's last committed state.
model = bytearray(store.read(vid, 0, BS * 8))
while time.time() < deadline:
    try:
        off = BS // 4
        payload = b"".join(pat(lba, 100 + k) for lba in range(1, 7))
        store.write(vid, off, payload)
        model[off:off + len(payload)] = payload
        dlba = k %% 8
        store.discard(vid, dlba * BS, BS)
        model[dlba * BS:(dlba + 1) * BS] = b"\x00" * BS
        if k %% 4 == 0:
            store.create_snapshot(vid)
    except (MigrationUnavailable, NotFound):
        break
    k += 1
# Emit the final model for the parent process to compare against the target.
sys.stdout.buffer.write(bytes(model))
sys.stdout.flush()
"""


def test_live_migration_under_concurrent_writes_and_discards(tmp_path):
    src_dir = str(tmp_path / "src")
    tgt_dir = str(tmp_path / "tgt")
    os.makedirs(src_dir)
    os.makedirs(tgt_dir)
    sp, tp = _free_port(), _free_port()
    src_srv = _start_server(src_dir, sp)
    tgt_srv = _start_server(tgt_dir, tp)
    n = 8
    try:
        _, vol, _ = _req(sp, "POST", "/api/v1/volumes",
                         {"name": "churnvol", "size": BS * n, "block_size": BS})
        vid = vol["id"]
        _req(sp, "PUT", f"/api/v1/volumes/{vid}/blocks?offset=0",
             full(0, n), raw=True)

        env = dict(os.environ, PYTHONPATH=SRC)
        churn = subprocess.Popen(
            [sys.executable, "-c", CHURN_SCRIPT % (SRC, BS),
             src_dir, vid, "6"],
            env=env, stdout=subprocess.PIPE,
        )
        # let the churn start, then kick off the migration while it writes
        time.sleep(0.5)
        code, job, _ = _req(
            sp, "POST", "/api/v1/migrations",
            {"volume_id": vid, "target_store": tgt_dir, "request_id": "churn-1"},
        )
        assert code == 202

        deadline = time.time() + 30
        while time.time() < deadline:
            code, job, _ = _req(sp, "GET", "/api/v1/migrations/churn-1")
            if job["state"] == "completed":
                break
            time.sleep(0.2)
        assert job["state"] == "completed", job

        model = churn.wait(timeout=15)
        final_model = churn.stdout.read()
        assert len(final_model) == BS * n

        # target content must match one whole committed source state, and
        # specifically the final model when churn observed the handover.
        code, data, _ = _req(
            tp, "GET",
            f"/api/v1/volumes/{vid}/blocks?offset=0&length={BS * n}",
            raw=True,
        )
        assert code == 200
        # verify target integrity and compare with the final committed model
        code, verify_target, _ = _req(tp, "GET", "/api/v1/verify")
        assert verify_target["ok"]
        assert data == final_model

        # source now redirects; target is independently writable
        code, err, _ = _req(
            sp, "GET",
            f"/api/v1/volumes/{vid}/blocks?offset=0&length=1",
        )
        assert code == 503 and err["new_location"] == tgt_dir
        code, _, _ = _req(
            tp, "PUT", f"/api/v1/volumes/{vid}/blocks?offset=2",
            b"\x7e" * 11, raw=True,
        )
        assert code == 200
        code, got, _ = _req(
            tp, "GET",
            f"/api/v1/volumes/{vid}/blocks?offset=2&length=11", raw=True,
        )
        assert got == b"\x7e" * 11
    finally:
        for srv in (src_srv, tgt_srv):
            if srv.poll() is None:
                srv.send_signal(signal.SIGKILL)
                srv.wait(timeout=10)
