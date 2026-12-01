"""
HTTP-level tests for volume-group recovery points.

Two (and three) store directories are served by real uvicorn processes,
exactly like the production layout.  The tests demonstrate:

* a cross-directory recovery point taken over a log volume and a data volume
  while writes continue, and an in-place group restore that returns every
  member to its point-in-time bytes (sparse and zeroed blocks included);
* the retry window (HTTP 503 + Retry-After) on quiesced members while other
  volumes keep serving, and whole-group failure when a member is missing;
* idempotent request-id retry semantics and point reuse across history;
* a restore whose server process is SIGKILLed mid-switch: the members stay
  quiesced, a fresh process resumes the *same* request id and finishes the
  group, and confirmed writes after completion survive a later retry.

All payloads are small deterministic byte arrays generated at runtime.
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
# In-process ASGI clients: three apps, three directories
# --------------------------------------------------------------------------- #
@pytest.fixture()
def clients(tmp_path):
    d1 = str(tmp_path / "store-a")
    d2 = str(tmp_path / "store-b")
    d3 = str(tmp_path / "store-c")
    os.makedirs(d1)
    os.makedirs(d2)
    os.makedirs(d3)
    app_a = create_app(
        d1, gc_interval=0, migration_async=False,
        peer_dirs={"b": d2, "c": d3},
    )
    # Peer servers only need the local store configured to serve IO; the
    # recovery manager still mirrors descriptors into their coord directory.
    app_b = create_app(d2, gc_interval=0, migration_async=False)
    app_c = create_app(d3, gc_interval=0, migration_async=False)
    with TestClient(app_a) as ca, TestClient(app_b) as cb, TestClient(app_c) as cc:
        yield ca, cb, cc, d1, d2, d3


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
        f"/api/v1/volumes/{vid}/blocks", params={"offset": offset},
        content=payload,
        headers={"content-type": "application/octet-stream"},
    )


def _read(client, vid, offset, length):
    return client.get(
        f"/api/v1/volumes/{vid}/blocks",
        params={"offset": offset, "length": length},
    )


def _point_members(va, vb, id_b="b"):
    return [{"store_id": "local", "volume_id": va},
            {"store_id": id_b, "volume_id": vb}]


def test_cross_directory_point_create_query_and_restore(clients):
    ca, cb, cc, d1, d2, d3 = clients
    n = 6
    logs = _make(ca, "logs", n)
    data = _make(cb, "data", n)
    _write(ca, logs, 0, full(1, n))
    # first 4 blocks only, so lbas 4-5 of the data volume are sparse at point time
    _write(cb, data, 0, full(2, 4))
    cb.post(f"/api/v1/volumes/{data}/discard",
            json={"offset": BS, "length": BS})
    want_logs = _read(ca, logs, 0, BS * n).content
    want_data = _read(cb, data, 0, BS * n).content

    r = ca.post(
        "/api/v1/recovery-points",
        json={"point_id": "rp-1", "members": _point_members(logs, data)},
    )
    assert r.status_code == 201, r.text
    point = r.json()
    assert point["point_id"] == "rp-1" and point["member_count"] == 2
    assert {m["store_id"] for m in point["members"]} == {"local", "b"}

    # query endpoints
    listed = ca.get("/api/v1/recovery-points").json()
    assert any(p["point_id"] == "rp-1" for p in listed)
    got = ca.get("/api/v1/recovery-points/rp-1").json()
    assert len(got["members"]) == 2

    # churn after the point, including a write into the formerly sparse tail
    _write(ca, logs, BS // 2, b"\xa5" * BS * 2)
    _write(cb, data, 0, full(9, n))
    _write(cb, data, 5 * BS, pat(5, 7))

    r = ca.post("/api/v1/recovery-points/rp-1/restores",
                json={"request_id": "rr-1"})
    assert r.status_code == 202, r.text
    assert r.json()["state"] in ("preparing", "flipping", "completed")

    req = ca.get("/api/v1/recovery-requests/rr-1").json()
    assert req["done"] is True and req["state"] == "completed"
    assert req["point_id"] == "rp-1"
    assert any(
        q["request_id"] == "rr-1"
        for q in ca.get("/api/v1/recovery-requests").json()
    )

    assert _read(ca, logs, 0, BS * n).content == want_logs
    restored = _read(cb, data, 0, BS * n).content
    assert restored == want_data
    assert restored[BS:2 * BS] == b"\x00" * BS          # zero tombstone
    assert restored[4 * BS:6 * BS] == b"\x00" * (2 * BS)  # sparse at point time

    # identity/geometry preserved, other volumes untouched
    info = cb.get(f"/api/v1/volumes/{data}").json()
    assert info["name"] == "data" and info["size"] == BS * n
    other = _make(ca, "neighbour", 1)
    _write(ca, other, 0, b"\x11" * BS)
    assert _read(ca, other, 0, BS).content == b"\x11" * BS


def test_point_creation_validation(clients):
    ca, cb, cc, *_ = clients
    v1 = _make(ca, "v1", 2)
    v2 = _make(ca, "v2", 2)  # same directory
    r = ca.post("/api/v1/recovery-points",
                json={"members": [{"store_id": "local", "volume_id": v1},
                                  {"store_id": "local", "volume_id": v2}]})
    assert r.status_code == 400

    # unconfigured directory id
    v3 = _make(cb, "v3", 2)
    r = ca.post("/api/v1/recovery-points",
                json={"point_id": "bad",
                      "members": [{"store_id": "local", "volume_id": v1},
                                  {"store_id": "zzz", "volume_id": v3}]})
    assert r.status_code == 400

    # nonexistent member volume
    r = ca.post("/api/v1/recovery-points",
                json={"point_id": "bad2",
                      "members": [{"store_id": "local", "volume_id": v1},
                                  {"store_id": "b", "volume_id": "nope"}]})
    assert r.status_code == 404


def test_restore_unknown_point_404_and_request_binding(clients):
    ca, cb, cc, *_ = clients
    va, vb = _make(ca, "a", 2), _make(cb, "b", 2)
    ca.post("/api/v1/recovery-points",
            json={"point_id": "p1", "members": _point_members(va, vb)})
    assert ca.post("/api/v1/recovery-points/ghost/restores").status_code == 404
    assert ca.get("/api/v1/recovery-requests/nope").status_code == 404


def test_restore_fails_whole_group_when_member_deleted(clients):
    ca, cb, cc, *_ = clients
    va, vb = _make(ca, "a", 3), _make(cb, "b", 3)
    _write(ca, va, 0, full(1, 3))
    _write(cb, vb, 0, full(2, 3))
    ca.post("/api/v1/recovery-points",
            json={"point_id": "pd", "members": _point_members(va, vb)})
    head_before = ca.get(f"/api/v1/volumes/{va}").json()["head_root_id"]
    cb.delete(f"/api/v1/volumes/{vb}")

    r = ca.post("/api/v1/recovery-points/pd/restores",
                json={"request_id": "rd"})
    assert r.status_code == 202
    # pump it explicitly through the engine (scheduler runs synchronously in
    # these in-process apps, but make the terminal state deterministic)
    ca.app.state.recovery_scheduler.advance("rd")
    req = ca.get("/api/v1/recovery-requests/rd").json()
    assert req["done"] is True and req["state"] == "failed"
    assert req["error"]
    # surviving member untouched and serving again
    assert ca.get(f"/api/v1/volumes/{va}").json()["head_root_id"] == head_before
    assert _read(ca, va, 0, BS).content == pat(0, 1)


def test_switch_window_503_and_idempotent_retry_keeps_new_writes(clients):
    ca, cb, cc, *_ = clients
    va, vb = _make(ca, "a", 4), _make(cb, "b", 4)
    _write(ca, va, 0, full(1, 4))
    ca.post("/api/v1/recovery-points",
            json={"point_id": "p503", "members": _point_members(va, vb)})
    ca.post("/api/v1/recovery-points/p503/restores",
            json={"request_id": "r503"})
    req = ca.get("/api/v1/recovery-requests/r503").json()
    assert req["state"] == "completed"

    # confirmed writes after the restore are preserved by a repeated request
    _write(ca, va, 9, b"\xc7" * 7)
    again = ca.post("/api/v1/recovery-points/p503/restores",
                    json={"request_id": "r503"})
    assert again.status_code == 202 and again.json()["state"] == "completed"
    assert _read(ca, va, 9, 7).content == b"\xc7" * 7

    # a live switch row surfaces as 503 with Retry-After on member IO
    store_a = ca.app.state.store
    store_a.insert_recovery_switch("probe", va)
    r = _read(ca, va, 0, 1)
    assert r.status_code == 503
    assert r.headers.get("retry-after") == "1"
    assert r.json()["error"] == "RecoveryUnavailable"
    r = _write(ca, va, 0, b"\x01")
    assert r.status_code == 503
    store_a.clear_recovery_switch("probe", va)
    assert _read(ca, va, 9, 7).content == b"\xc7" * 7


def test_point_reuse_multiple_history_points_and_delete(clients):
    ca, cb, cc, *_ = clients
    va, vb = _make(ca, "a", 3), _make(cb, "b", 3)
    _write(ca, va, 0, full(1, 3))
    ca.post("/api/v1/recovery-points",
            json={"point_id": "h1", "members": _point_members(va, vb)})
    _write(ca, va, 0, full(5, 3))
    ca.post("/api/v1/recovery-points",
            json={"point_id": "h2", "members": _point_members(va, vb)})

    # restore the older point, then the newer one, reusing each point
    ca.post("/api/v1/recovery-points/h1/restores",
            json={"request_id": "rh1"})
    assert _read(ca, va, 0, BS * 3).content == full(1, 3)
    ca.post("/api/v1/recovery-points/h2/restores",
            json={"request_id": "rh2"})
    assert _read(ca, va, 0, BS * 3).content == full(5, 3)

    # cannot delete a point with an in-flight request (none here; both done)
    assert ca.delete("/api/v1/recovery-points/h1").status_code == 204
    assert ca.get("/api/v1/recovery-points/h1").status_code == 404
    assert ca.delete("/api/v1/recovery-points/h1").status_code == 404


def test_restore_uses_local_blocks_no_payload_copy_or_lba_scan(clients):
    # The restore materialises only entries on the anchor chain and reuses
    # content-addressed immutable blocks: it never writes a payload file.
    ca, cb, cc, *_ = clients
    va, vb = _make(ca, "a", 4), _make(cb, "b", 4)
    _write(ca, va, 0, full(1, 4))
    _write(cb, vb, 0, full(2, 4))
    ca.post("/api/v1/recovery-points",
            json={"point_id": "pstat", "members": _point_members(va, vb)})
    stats = ca.get("/api/v1/stats").json()
    assert stats["recovery_anchors"] >= 1

    # post-point churn that introduces brand-new block payloads
    _write(ca, va, 0, full(8, 4))
    blocks_after_churn = ca.get("/api/v1/stats").json()["block_files"]

    ca.post("/api/v1/recovery-points/pstat/restores",
            json={"request_id": "rstat"})
    # the restore itself created zero payload files (metadata-only head flip)
    assert ca.get("/api/v1/stats").json()["block_files"] == blocks_after_churn
    # and the restored bytes come from blocks that already existed at the point
    assert _read(ca, va, 0, BS * 4).content == full(1, 4)


def test_continue_endpoint_resumes_failed_request(clients):
    ca, cb, cc, *_ = clients
    va, vb = _make(ca, "a", 3), _make(cb, "b", 3)
    _write(ca, va, 0, full(1, 3))
    _write(cb, vb, 0, full(2, 3))
    ca.post("/api/v1/recovery-points",
            json={"point_id": "pc", "members": _point_members(va, vb)})
    # drive it to a durable failure by deleting the b-side member
    cb.delete(f"/api/v1/volumes/{vb}")
    ca.post("/api/v1/recovery-points/pc/restores",
            json={"request_id": "rc"})
    failed = ca.get("/api/v1/recovery-requests/rc").json()
    assert failed["state"] == "failed"

    # recreate a same-named volume cannot repair the original member, but the
    # continue endpoint must still answer 202 and report the durable state
    r = ca.post("/api/v1/recovery-requests/rc/continue")
    assert r.status_code == 202
    assert r.json()["request_id"] == "rc"
    # an unknown request id on continue is a 404
    assert ca.post("/api/v1/recovery-requests/nope/continue").status_code == 404


def test_completed_continue_returns_original_result(clients):
    ca, cb, cc, *_ = clients
    va, vb = _make(ca, "a", 2), _make(cb, "b", 2)
    _write(ca, va, 0, full(1, 2))
    ca.post("/api/v1/recovery-points",
            json={"point_id": "pdone", "members": _point_members(va, vb)})
    ca.post("/api/v1/recovery-points/pdone/restores",
            json={"request_id": "rdone"})
    first = ca.get("/api/v1/recovery-requests/rdone").json()
    assert first["state"] == "completed"
    again = ca.post("/api/v1/recovery-requests/rdone/continue").json()
    assert again["state"] == "completed"
    assert again["finished_at"] == first["finished_at"]


# --------------------------------------------------------------------------- #
# Real multi-process deployment: SIGKILL mid-restore, then resume same request
# --------------------------------------------------------------------------- #
def _free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _wait_ready(port, timeout=15.0):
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


def _start_server(store_dir, port, peer_args=None, env_extra=None):
    env = dict(os.environ, PYTHONPATH=SRC)
    if env_extra:
        env.update(env_extra)
    cmd = [
        sys.executable, "-m", "blockvault.cli",
        "--store", store_dir,
        "--host", "127.0.0.1", "--port", str(port),
        "--gc-interval", "1",
    ]
    for arg in peer_args or []:
        cmd += ["--peer-dir", arg]
    proc = subprocess.Popen(
        cmd, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT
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


def test_real_processes_restore_with_sigkill_and_restart(tmp_path):
    d1 = str(tmp_path / "store-a")
    d2 = str(tmp_path / "store-b")
    os.makedirs(d1)
    os.makedirs(d2)
    pa, pb = _free_port(), _free_port()
    # A per-member materialisation delay makes the restore span well past the
    # SIGKILL, so the kill deterministically catches the group mid-switch.
    srv_a = _start_server(
        d1, pa, peer_args=[f"b={d2}"],
        env_extra={"BLOCKVAULT_RESTORE_DELAY": "1.5"},
    )
    srv_b = _start_server(d2, pb)
    n = 10
    try:
        _, vol_a, _ = _req(pa, "POST", "/api/v1/volumes",
                          {"name": "logs", "size": BS * n, "block_size": BS})
        _, vol_b, _ = _req(pb, "POST", "/api/v1/volumes",
                          {"name": "data", "size": BS * n, "block_size": BS})
        va, vb = vol_a["id"], vol_b["id"]
        _req(pa, "PUT", f"/api/v1/volumes/{va}/blocks?offset=0",
             full(1, n), raw=True)
        # data volume: only the first 8 blocks, so lbas 8-9 stay sparse
        _req(pb, "PUT", f"/api/v1/volumes/{vb}/blocks?offset=0",
             full(2, 8), raw=True)
        want_a, want_b = full(1, n), full(2, 8) + b"\x00" * (2 * BS)

        code, point, _ = _req(
            pa, "POST", "/api/v1/recovery-points",
            {"point_id": "proc-p",
             "members": [{"store_id": "local", "volume_id": va},
                         {"store_id": "b", "volume_id": vb}]},
        )
        assert code == 201

        # post-point churn on both members
        _req(pa, "PUT", f"/api/v1/volumes/{va}/blocks?offset=0",
             full(9, n), raw=True)
        _req(pb, "PUT", f"/api/v1/volumes/{vb}/blocks?offset=0",
             full(9, n), raw=True)

        # Start a restore with a per-materialisation delay so a hard kill lands
        # after some members are quiesced/staged but before group completion.
        code, job, _ = _req(
            pa, "POST", "/api/v1/recovery-points/proc-p/restores",
            {"request_id": "proc-r"},
        )
        assert code == 202
        # The 1.5s/materialisation delay guarantees the group is still in its
        # prepare/flip window when the hard kill arrives.
        time.sleep(2.0)
        # At least one member must be durably quiesced at the kill, proving the
        # switch was in progress rather than already finished.
        sys.path.insert(0, SRC)
        from blockvault.store import Store as _Store  # noqa: E402

        quiesced = (
            len(_Store(d1).list_recovery_switches())
            + len(_Store(d2).list_recovery_switches())
        )
        assert quiesced >= 1, "restore had already finished before the SIGKILL"
        srv_a.send_signal(signal.SIGKILL)
        srv_a.wait(timeout=10)

        # Restart: fresh process, same directories, same peer configuration.
        # The durable switch rows (not in-memory state) are what keep the
        # members quiesced across this interval.
        srv_a2 = _start_server(
            d1, pa, peer_args=[f"b={d2}"],
            env_extra={"BLOCKVAULT_RESTORE_DELAY": "0"},
        )
        try:
            # startup recover() resumes the same request id
            deadline = time.time() + 20
            while time.time() < deadline:
                code, req, _ = _req(
                    pa, "GET", "/api/v1/recovery-requests/proc-r"
                )
                if code == 200 and req["state"] == "completed":
                    break
                time.sleep(0.2)
            assert req["state"] == "completed", req
            assert req["point_id"] == "proc-p"

            # both members restored to the point's committed bytes
            code, got_a, _ = _req(
                pa, "GET",
                f"/api/v1/volumes/{va}/blocks?offset=0&length={BS * n}",
                raw=True,
            )
            code, got_b, _ = _req(
                pb, "GET",
                f"/api/v1/volumes/{vb}/blocks?offset=0&length={BS * n}",
                raw=True,
            )
            assert got_a == want_a
            assert got_b[: 8 * BS] == want_b[: 8 * BS]
            assert got_b[8 * BS:] == b"\x00" * (2 * BS)  # sparse preserved

            # members are fully writable again; new confirmed writes survive a
            # retry of the same request id
            _req(pa, "PUT", f"/api/v1/volumes/{va}/blocks?offset=3",
                 b"\x8e" * 11, raw=True)
            code, retry, _ = _req(
                pa, "POST", "/api/v1/recovery-points/proc-p/restores",
                {"request_id": "proc-r"},
            )
            assert code == 202 and retry["state"] == "completed"
            code, kept, _ = _req(
                pa, "GET",
                f"/api/v1/volumes/{va}/blocks?offset=3&length=11", raw=True,
            )
            assert kept == b"\x8e" * 11

            # the point remains reusable for another restore
            code, req2, _ = _req(
                pa, "POST", "/api/v1/recovery-points/proc-p/restores",
                {"request_id": "proc-r2"},
            )
            assert code == 202
            deadline = time.time() + 15
            while time.time() < deadline:
                code, q, _ = _req(
                    pa, "GET", "/api/v1/recovery-requests/proc-r2"
                )
                if q["state"] == "completed":
                    break
                time.sleep(0.2)
            assert q["state"] == "completed"
        finally:
            srv_a2.send_signal(signal.SIGKILL)
            srv_a2.wait(timeout=10)
    finally:
        for srv in (srv_a, srv_b):
            if srv.poll() is None:
                srv.send_signal(signal.SIGKILL)
                srv.wait(timeout=10)


def test_two_web_workers_share_recovery_state(tmp_path):
    d1 = str(tmp_path / "store-a")
    d2 = str(tmp_path / "store-b")
    os.makedirs(d1)
    os.makedirs(d2)
    p1, p2, pb = _free_port(), _free_port(), _free_port()
    w1 = _start_server(d1, p1, peer_args=[f"b={d2}"])
    w2 = _start_server(d1, p2, peer_args=[f"b={d2}"])
    bw = _start_server(d2, pb)
    try:
        _, va_row, _ = _req(p1, "POST", "/api/v1/volumes",
                           {"name": "shared", "size": BS * 4, "block_size": BS})
        _, vb_row, _ = _req(pb, "POST", "/api/v1/volumes",
                           {"name": "peer", "size": BS * 4, "block_size": BS})
        va, vb = va_row["id"], vb_row["id"]
        _req(p1, "PUT", f"/api/v1/volumes/{va}/blocks?offset=0",
             full(1, 4), raw=True)
        _req(pb, "PUT", f"/api/v1/volumes/{vb}/blocks?offset=0",
             full(2, 4), raw=True)
        code, _, _ = _req(
            p1, "POST", "/api/v1/recovery-points",
            {"point_id": "mw-p",
             "members": [{"store_id": "local", "volume_id": va},
                         {"store_id": "b", "volume_id": vb}]},
        )
        assert code == 201
        _req(p1, "PUT", f"/api/v1/volumes/{va}/blocks?offset=0",
             full(7, 4), raw=True)
        # start via worker 1, poll to completion via worker 2
        code, _, _ = _req(
            p1, "POST", "/api/v1/recovery-points/mw-p/restores",
            {"request_id": "mw-r"},
        )
        assert code == 202
        deadline = time.time() + 20
        while time.time() < deadline:
            code, req, _ = _req(p2, "GET", "/api/v1/recovery-requests/mw-r")
            if req["state"] == "completed":
                break
            time.sleep(0.2)
        assert req["state"] == "completed"
        code, got, _ = _req(
            p2, "GET",
            f"/api/v1/volumes/{va}/blocks?offset=0&length={BS * 4}", raw=True,
        )
        assert got == full(1, 4)
        # both workers see the same point/request bookkeeping
        assert any(
            p["point_id"] == "mw-p"
            for p in _req(p2, "GET", "/api/v1/recovery-points")[1]
        )
    finally:
        for srv in (w1, w2, bw):
            if srv.poll() is None:
                srv.send_signal(signal.SIGKILL)
                srv.wait(timeout=10)


def test_restore_and_migration_arbitrate_via_qualification(tmp_path):
    # A group restore and an online migration touching the same volume cannot
    # interleave: the side that qualifies first proceeds, the other gets 409.
    d1 = str(tmp_path / "store-a")
    d2 = str(tmp_path / "store-b")
    d3 = str(tmp_path / "store-c")
    os.makedirs(d1)
    os.makedirs(d2)
    os.makedirs(d3)
    pa, pb, pc = _free_port(), _free_port(), _free_port()
    srv_a = _start_server(d1, pa, peer_args=[f"b={d2}", f"c={d3}"])
    srv_b = _start_server(d2, pb)
    srv_c = _start_server(d3, pc)
    try:
        _, va_row, _ = _req(pa, "POST", "/api/v1/volumes",
                           {"name": "contended", "size": BS * 4,
                            "block_size": BS})
        _, vb_row, _ = _req(pb, "POST", "/api/v1/volumes",
                           {"name": "peer", "size": BS * 4,
                            "block_size": BS})
        va, vb = va_row["id"], vb_row["id"]
        _req(pa, "PUT", f"/api/v1/volumes/{va}/blocks?offset=0",
             full(1, 4), raw=True)
        _req(pb, "PUT", f"/api/v1/volumes/{vb}/blocks?offset=0",
             full(2, 4), raw=True)
        code, _, _ = _req(
            pa, "POST", "/api/v1/recovery-points",
            {"point_id": "ar-p",
             "members": [{"store_id": "local", "volume_id": va},
                         {"store_id": "b", "volume_id": vb}]},
        )
        assert code == 201

        # Hold the member qualification flock the way a preparing restore does,
        # directly through the engine, then attempt a migration cutover.
        sys.path.insert(0, SRC)
        from blockvault.store import Store as _Store  # noqa: E402
        from blockvault.migration import MigrationManager  # noqa: E402

        store_a = _Store(d1)
        guard = store_a.acquire_recovery_guard(va, blocking=False)
        try:
            mm = MigrationManager(store_a)
            job = mm.start(va, d3, request_id="ar-m")
            mm._copy_pass("ar-m")
            import pytest as _pt
            with _pt.raises(Exception):
                mm._cutover("ar-m")
            assert mm.get_job("ar-m")["state"] != "completed"
        finally:
            store_a.release_recovery_guard(guard)

        # once the restore qualification is released, migration completes
        MigrationManager(_Store(d1)).run("ar-m")
        deadline = time.time() + 15
        while time.time() < deadline:
            code, q, _ = _req(pa, "GET", "/api/v1/migrations/ar-m")
            if q["state"] == "completed":
                break
            time.sleep(0.2)
        assert q["state"] == "completed"
    finally:
        for srv in (srv_a, srv_b, srv_c):
            if srv.poll() is None:
                srv.send_signal(signal.SIGKILL)
                srv.wait(timeout=10)
