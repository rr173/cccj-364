"""
HTTP API tests using FastAPI's in-process ASGI client.

Payloads are small deterministic byte arrays; no disk images are committed.
"""
from __future__ import annotations

import os
import sys

import pytest
from fastapi.testclient import TestClient

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from blockvault.api import create_app  # noqa: E402

BS = 512


def pattern(lba: int, *, seed: int = 0) -> bytes:
    return bytes(((i * 7 + lba * 13 + seed * 31) & 0xFF) for i in range(BS))


@pytest.fixture()
def client(tmp_path):
    app = create_app(str(tmp_path / "store"), gc_interval=0)
    with TestClient(app) as c:
        yield c


def _make(client, name="v", blocks=4, block_size=BS):
    r = client.post(
        "/api/v1/volumes",
        json={"name": name, "size": BS * blocks, "block_size": block_size},
    )
    assert r.status_code == 201, r.text
    return r.json()["id"]


def test_health_and_empty_volume_reads_zero(client):
    vid = _make(client)
    assert client.get("/health").json() == {"status": "ok"}
    r = client.get("/api/v1/volumes/{}/blocks".format(vid),
                   params={"offset": 0, "length": BS * 4})
    assert r.status_code == 200
    assert r.content == b"\x00" * BS * 4


def test_cross_block_write_read_roundtrip(client):
    vid = _make(client, blocks=4)
    payload = bytes((i * 3) & 0xFF for i in range(BS * 2))
    r = client.put(
        "/api/v1/volumes/{}/blocks".format(vid),
        params={"offset": BS // 2},
        content=payload,
        headers={"content-type": "application/octet-stream"},
    )
    assert r.status_code == 200 and r.json()["written"] == len(payload)
    got = client.get(
        "/api/v1/volumes/{}/blocks".format(vid),
        params={"offset": BS // 2, "length": len(payload)},
    ).content
    assert got == payload


def test_out_of_bounds_rejected(client):
    vid = _make(client, blocks=2)
    r = client.get("/api/v1/volumes/{}/blocks".format(vid),
                   params={"offset": 0, "length": BS * 2 + 1})
    assert r.status_code == 400
    r = client.put("/api/v1/volumes/{}/blocks".format(vid),
                   params={"offset": BS * 2}, content=b"\x01")
    assert r.status_code == 400


def test_snapshot_clone_discard_full_flow(client):
    vid = _make(client, name="base", blocks=3)
    base = pattern(0) + pattern(1) + pattern(2)
    client.put("/api/v1/volumes/{}/blocks".format(vid),
               params={"offset": 0}, content=base)

    snap = client.post("/api/v1/volumes/{}/snapshots".format(vid))
    assert snap.status_code == 201
    sid = snap.json()["id"]

    # diverge the parent
    client.put("/api/v1/volumes/{}/blocks".format(vid),
               params={"offset": 0},
               content=pattern(0, seed=9) * 3)

    clone = client.post("/api/v1/snapshots/{}/clone".format(sid),
                        json={"name": "clone"})
    assert clone.status_code == 201
    cid = clone.json()["id"]
    assert client.get(
        "/api/v1/volumes/{}/blocks".format(cid),
        params={"offset": 0, "length": 3 * BS}).content == base

    # discard middle block on the clone; parent data must not show through
    r = client.post("/api/v1/volumes/{}/discard".format(cid),
                    json={"offset": BS, "length": BS})
    assert r.status_code == 200
    data = client.get("/api/v1/volumes/{}/blocks".format(cid),
                      params={"offset": 0, "length": 3 * BS}).content
    assert data[:BS] == pattern(0)
    assert data[BS:2 * BS] == b"\x00" * BS
    assert data[2 * BS:] == pattern(2)

    # misaligned discard -> 400
    bad = client.post("/api/v1/volumes/{}/discard".format(cid),
                      json={"offset": 1, "length": BS})
    assert bad.status_code == 400


def test_deletion_404_and_clone_survives(client):
    vid = _make(client, blocks=2)
    client.put("/api/v1/volumes/{}/blocks".format(vid),
               params={"offset": 0}, content=pattern(0) + pattern(1))
    sid = client.post("/api/v1/volumes/{}/snapshots".format(vid)).json()["id"]
    cid = client.post("/api/v1/snapshots/{}/clone".format(sid),
                      json={"name": "c"}).json()["id"]

    assert client.delete("/api/v1/volumes/{}".format(vid)).status_code == 204
    assert client.get("/api/v1/volumes/{}".format(vid)).status_code == 404
    assert client.get(
        "/api/v1/volumes/{}/blocks".format(cid),
        params={"offset": 0, "length": 2 * BS}
    ).content == pattern(0) + pattern(1)

    assert client.delete("/api/v1/snapshots/{}".format(sid)).status_code == 204
    assert client.get("/api/v1/snapshots/{}".format(sid)).status_code == 404
    # clone still fine after parent snapshot removal + GC
    gc = client.post("/api/v1/gc")
    assert gc.status_code == 200
    assert client.get(
        "/api/v1/volumes/{}/blocks".format(cid),
        params={"offset": 0, "length": 2 * BS}
    ).content == pattern(0) + pattern(1)
    assert client.get("/api/v1/verify").json()["ok"]


def test_duplicate_name_conflict_and_listing(client):
    _make(client, name="dup")
    r = client.post("/api/v1/volumes",
                    json={"name": "dup", "size": BS, "block_size": BS})
    assert r.status_code == 409
    volumes = client.get("/api/v1/volumes").json()
    assert any(v["name"] == "dup" for v in volumes)
    snaps = client.get("/api/v1/snapshots").json()
    assert snaps == []


def test_stats_endpoint(client):
    _make(client, blocks=2)
    stats = client.get("/api/v1/stats").json()
    assert stats["active_volumes"] == 1
    assert stats["block_files"] == 0


def test_manual_gc_concurrent_with_background_scheduler(tmp_path):
    """Regression: the background GC scheduler owns gc.lock on one fd and the
    HTTP POST /gc path must not re-lock via a second fd (flock self-deadlock).
    With a fast scheduler, manual GC and IO must all keep completing."""
    import threading

    app = create_app(str(tmp_path / "store"), gc_interval=0.05)
    errors = []
    with TestClient(app) as c:
        vid = _make(c, blocks=3)
        payload = pattern(0) + pattern(1)

        def worker():
            try:
                for _ in range(30):
                    r = c.post("/api/v1/gc")
                    assert r.status_code == 200
                    c.put(
                        f"/api/v1/volumes/{vid}/blocks?offset=0",
                        content=payload,
                        headers={"content-type": "application/octet-stream"},
                    )
                    r = c.get(
                        f"/api/v1/volumes/{vid}/blocks",
                        params={"offset": 0, "length": 2 * BS},
                    )
                    assert r.content == payload
            except Exception as exc:  # pragma: no cover
                errors.append(exc)

        threads = [threading.Thread(target=worker) for _ in range(3)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=30)
            assert not t.is_alive(), "GC/IO deadlocked with background scheduler"
        assert not errors
        assert c.get("/api/v1/verify").json()["ok"]
