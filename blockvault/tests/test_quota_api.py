"""
HTTP-level tests for project quotas.

Covers the project management API, project-tagged volume creation, 413
quota refusal on the block IO path, and how quotas change the outcome of an
HTTP-driven migration and group restore.  Uses FastAPI in-process clients;
the real multi-process contention proof lives in test_quota_multiprocess.py.
"""
from __future__ import annotations

import os
import sys

import pytest
from fastapi.testclient import TestClient

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from blockvault.api import create_app  # noqa: E402

BS = 256


def pat(lba: int, seed: int = 0) -> bytes:
    tag = seed.to_bytes(4, "little")
    base = bytes(((i * 7 + lba * 13 + seed * 31) & 0xFF) for i in range(BS))
    return tag + base[4:]


def full(seed: int, n: int) -> bytes:
    return b"".join(pat(lba, seed) for lba in range(n))


@pytest.fixture()
def client(tmp_path):
    app = create_app(str(tmp_path / "store"), gc_interval=0)
    with TestClient(app) as c:
        yield c


def _write(c, vid, offset, payload):
    return c.put(
        f"/api/v1/volumes/{vid}/blocks",
        params={"offset": offset},
        content=payload,
        headers={"content-type": "application/octet-stream"},
    )


def test_project_management_api(client):
    # default project is present and unlimited
    d = client.get("/api/v1/projects/default").json()
    assert d == {"name": "default", "quota_bytes": None,
                 "used_bytes": 0, "reserved_bytes": 0}
    # configure a project
    r = client.put("/api/v1/projects/alpha", json={"quota_bytes": 1024})
    assert r.status_code == 200
    assert r.json()["quota_bytes"] == 1024
    # unknown project -> 404
    assert client.get("/api/v1/projects/nope").status_code == 404
    # listing
    names = {p["name"] for p in client.get("/api/v1/projects").json()}
    assert {"default", "alpha"} <= names
    # bad values -> 422 (pydantic rejects a negative limit at the boundary)
    assert client.put("/api/v1/projects/b", json={"quota_bytes": -1}).status_code == 422
    # an invalid project name is rejected by the engine (400)
    assert client.put("/api/v1/projects/bad name",
                      json={"quota_bytes": 10}).status_code == 400
    # null clears the limit
    assert client.put("/api/v1/projects/alpha", json={}).status_code == 200
    assert client.get("/api/v1/projects/alpha").json()["quota_bytes"] is None


def test_volume_create_project_and_413_refusal(client):
    client.put("/api/v1/projects/alpha", json={"quota_bytes": 2 * BS})
    # a volume in an unconfigured project is rejected
    r = client.post("/api/v1/volumes",
                    json={"name": "ghost", "size": BS, "block_size": BS,
                          "project": "unconfigured"})
    assert r.status_code == 400

    r = client.post("/api/v1/volumes",
                    json={"name": "v", "size": 4 * BS, "block_size": BS,
                          "project": "alpha"})
    assert r.status_code == 201
    vid = r.json()["id"]
    assert r.json()["project"] == "alpha"
    # unspecified project -> default
    r0 = client.post("/api/v1/volumes",
                     json={"name": "d", "size": BS, "block_size": BS})
    assert r0.json()["project"] == "default"

    assert _write(client, vid, 0, pat(0) + pat(1)).status_code == 200
    # third distinct block -> 413, whole write refused
    r = _write(client, vid, 2 * BS, pat(2))
    assert r.status_code == 413
    assert r.json()["error"] == "QuotaExceeded"
    info = client.get("/api/v1/projects/alpha").json()
    assert info["used_bytes"] == 2 * BS
    # zeroing/discard stays available at the limit
    assert client.post(f"/api/v1/volumes/{vid}/discard",
                       json={"offset": 0, "length": BS}).status_code == 200
    assert client.get("/api/v1/projects/alpha").json()["used_bytes"] == BS


def test_cannot_set_limit_below_usage(client):
    client.put("/api/v1/projects/alpha", json={"quota_bytes": 4 * BS})
    vid = client.post("/api/v1/volumes",
                      json={"name": "v", "size": 2 * BS, "block_size": BS,
                            "project": "alpha"}).json()["id"]
    _write(client, vid, 0, pat(0) + pat(1))
    r = client.put("/api/v1/projects/alpha", json={"quota_bytes": BS})
    assert r.status_code == 409
    assert client.get("/api/v1/projects/alpha").json()["quota_bytes"] == 4 * BS


def test_snapshot_and_clone_report_project(client):
    client.put("/api/v1/projects/alpha", json={"quota_bytes": None})
    vid = client.post("/api/v1/volumes",
                      json={"name": "v", "size": 2 * BS, "block_size": BS,
                            "project": "alpha"}).json()["id"]
    _write(client, vid, 0, pat(0))
    sid = client.post(f"/api/v1/volumes/{vid}/snapshots").json()["id"]
    snap = client.get(f"/api/v1/snapshots/{sid}").json()
    assert snap["project"] == "alpha"
    clone = client.post(f"/api/v1/snapshots/{sid}/clone",
                        json={"name": "c"}).json()
    assert clone["project"] == "alpha"
    assert client.get("/api/v1/projects/alpha").json()["used_bytes"] == BS


# --------------------------------------------------------------------------- #
# Two apps / two directories: quota changes migration outcomes
# --------------------------------------------------------------------------- #
@pytest.fixture()
def two_clients(tmp_path):
    sd = str(tmp_path / "src")
    td = str(tmp_path / "tgt")
    os.makedirs(sd)
    os.makedirs(td)
    src_app = create_app(sd, gc_interval=0, migration_async=False)
    tgt_app = create_app(td, gc_interval=0, migration_async=False)
    with TestClient(src_app) as sc, TestClient(tgt_app) as tc:
        yield sc, tc, sd, td


def test_migration_refused_over_http_then_completes(two_clients):
    sc, tc, sd, td = two_clients
    n = 3
    sc.put("/api/v1/projects/alpha", json={"quota_bytes": 10 * BS})
    tc.put("/api/v1/projects/alpha", json={"quota_bytes": BS})  # too small
    vid = sc.post("/api/v1/volumes",
                  json={"name": "v", "size": n * BS, "block_size": BS,
                        "project": "alpha"}).json()["id"]
    _write(sc, vid, 0, full(0, n))

    r = sc.post("/api/v1/migrations",
                json={"volume_id": vid, "target_store": td,
                      "request_id": "mq1"})
    assert r.status_code == 202
    job = sc.get("/api/v1/migrations/mq1").json()
    assert job["state"] == "failed"
    assert "QuotaExceeded" in (job["error"] or "")
    # source still serves; target has no accessible copy
    assert sc.get(f"/api/v1/volumes/{vid}").status_code == 200
    assert tc.get(f"/api/v1/volumes/{vid}").status_code == 404
    assert tc.get("/api/v1/projects/alpha").json()["reserved_bytes"] == 0

    # free capacity and continue; the migration completes and target bills it
    tc.put("/api/v1/projects/alpha", json={"quota_bytes": n * BS})
    r = sc.post("/api/v1/migrations/mq1/continue")
    assert r.status_code == 200
    assert sc.get("/api/v1/migrations/mq1").json()["state"] == "completed"
    assert tc.get("/api/v1/projects/alpha").json()["used_bytes"] == n * BS
    assert tc.get(f"/api/v1/volumes/{vid}/blocks",
                  params={"offset": 0, "length": n * BS}).content == full(0, n)


def test_group_restore_quota_gate_over_http(tmp_path):
    d1 = str(tmp_path / "a")
    d2 = str(tmp_path / "b")
    os.makedirs(d1)
    os.makedirs(d2)
    app_a = create_app(d1, gc_interval=0, migration_async=False,
                       peer_dirs={"b": d2})
    app_b = create_app(d2, gc_interval=0, migration_async=False)
    with TestClient(app_a) as ca, TestClient(app_b) as cb:
        ca.put("/api/v1/projects/alpha", json={"quota_bytes": 10 * BS})
        cb.put("/api/v1/projects/alpha", json={"quota_bytes": 10 * BS})
        va = ca.post("/api/v1/volumes",
                     json={"name": "logs", "size": BS, "block_size": BS,
                           "project": "alpha"}).json()["id"]
        vb = cb.post("/api/v1/volumes",
                     json={"name": "data", "size": BS, "block_size": BS,
                           "project": "alpha"}).json()["id"]
        _write(ca, va, 0, pat(0))
        _write(cb, vb, 0, pat(1))
        ca.post("/api/v1/recovery-points",
                json={"point_id": "p1", "members": [
                    {"store_id": "local", "volume_id": va},
                    {"store_id": "b", "volume_id": vb}]})
        # free the bytes; the point keeps them recoverable but not billed
        ca.post(f"/api/v1/volumes/{va}/discard",
                json={"offset": 0, "length": BS})
        cb.post(f"/api/v1/volumes/{vb}/discard",
                json={"offset": 0, "length": BS})
        # b cannot re-admit its one block
        cb.put("/api/v1/projects/alpha", json={"quota_bytes": 0})
        ca.post("/api/v1/recovery-points/p1/restores",
                json={"request_id": "rr1"})
        req = ca.get("/api/v1/recovery-requests/rr1").json()
        assert req["state"] == "failed"
        assert "QuotaExceeded" in (req["error"] or "")
        # whole group stays at the zeroed content; reservations released
        assert ca.get(f"/api/v1/volumes/{va}/blocks",
                      params={"offset": 0, "length": BS}).content == b"\x00" * BS
        assert cb.get("/api/v1/projects/alpha").json()["reserved_bytes"] == 0

        # capacity restored -> a new request restores the whole group
        cb.put("/api/v1/projects/alpha", json={"quota_bytes": 10 * BS})
        ca.post("/api/v1/recovery-points/p1/restores",
                json={"request_id": "rr2"})
        assert ca.get("/api/v1/recovery-requests/rr2").json()["state"] == "completed"
        assert ca.get(f"/api/v1/volumes/{va}/blocks",
                      params={"offset": 0, "length": BS}).content == pat(0)
        assert cb.get(f"/api/v1/volumes/{vb}/blocks",
                      params={"offset": 0, "length": BS}).content == pat(1)
