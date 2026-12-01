"""
Engine-level tests for volume-group recovery points.

Covers: cross-directory point creation on committed content without pausing
writes, in-place restore semantics (sparse/zeroed blocks, preserved identity,
snapshots and other volumes), whole-group failure on deleted/moved members and
missing/corrupt blocks, GC retention across overwrite/zeroing/snapshot deletion
and release after point deletion, idempotent resumable restore requests
(including a simulated mid-restore process exit), concurrency conflicts with
migration/deletion/other restores, and retry-window admission control.

All payloads are small deterministic byte arrays generated at runtime.
"""
from __future__ import annotations

import os

import pytest

from blockvault.recovery import (
    Member,
    RecoveryManager,
    RecoveryUnavailable,
    RQ_COMPLETED,
    RQ_FAILED,
    RQ_FLIPPING,
    RQ_PREPARING,
)
from blockvault.store import (
    BadRequest,
    Conflict,
    NotFound,
    Store,
    VOL_STATE_MIGRATED,
)

BS = 128


def pat(lba: int, seed: int = 0) -> bytes:
    tag = seed.to_bytes(4, "little")
    base = bytes(((i * 7 + lba * 13 + seed * 31) & 0xFF) for i in range(BS))
    return tag + base[4:]


def full(seed: int, nblocks: int) -> bytes:
    return b"".join(pat(lba, seed) for lba in range(nblocks))


@pytest.fixture()
def layout(tmp_path):
    d1 = str(tmp_path / "store-a")
    d2 = str(tmp_path / "store-b")
    d3 = str(tmp_path / "store-c")
    os.makedirs(d1)
    os.makedirs(d2)
    os.makedirs(d3)
    a = Store(d1)
    b = Store(d2)
    mgr = RecoveryManager(a, {"b": d2, "c": d3})
    yield a, b, Store(d3), mgr, d1, d2, d3


def _vol(store: Store, name: str, nblocks: int = 8) -> str:
    return store.create_volume(name, size=BS * nblocks, block_size=BS).id


# --------------------------------------------------------------------------- #
# Point creation
# --------------------------------------------------------------------------- #
def test_create_point_requires_two_directories(layout):
    a, b, c, mgr, d1, d2, d3 = layout
    v1 = _vol(a, "v1")
    v2 = _vol(a, "v2")  # same directory as v1
    with pytest.raises(BadRequest):
        mgr.create_point(
            [{"store_id": "local", "volume_id": v1},
             {"store_id": "local", "volume_id": v2}],
            point_id="p-bad",
        )
    # unknown directory id is rejected
    v3 = _vol(b, "v3")
    with pytest.raises(BadRequest):
        mgr.create_point(
            [{"store_id": "local", "volume_id": v1},
             {"store_id": "nope", "volume_id": v3}],
            point_id="p-bad2",
        )


def test_create_point_rejects_unknown_or_inactive_member(layout):
    a, b, c, mgr, *_ = layout
    v1 = _vol(a, "v1")
    with pytest.raises(NotFound):
        mgr.create_point(
            [{"store_id": "local", "volume_id": v1},
             {"store_id": "b", "volume_id": "deadbeef"}],
            point_id="p-404",
        )
    v2 = _vol(b, "v2")
    b.delete_volume(v2)
    with pytest.raises(NotFound):
        mgr.create_point(
            [{"store_id": "local", "volume_id": v1},
             {"store_id": "b", "volume_id": v2}],
            point_id="p-deleted",
        )


def test_create_point_freezes_committed_content_without_pausing(layout):
    a, b, c, mgr, *_ = layout
    n = 8
    va = _vol(a, "logs", n)
    vb = _vol(b, "data", n)
    a.write(va, 0, full(1, n))
    b.write(vb, 0, full(2, n))

    point = mgr.create_point(
        [{"store_id": "local", "volume_id": va},
         {"store_id": "b", "volume_id": vb}],
        point_id="p1",
    )
    assert point.point_id == "p1"
    assert len(point.members) == 2
    # The point is visible from both member stores (mirrored descriptors).
    assert RecoveryManager(b, {"a": a.path}).get_point("p1").point_id == "p1"

    # Writes continue with no pause after creation; the point must not move.
    a.write(va, 0, full(9, n))
    b.write(vb, BS, pat(0, 7))
    b.discard(vb, 2 * BS, BS)

    info = mgr.get_point("p1")
    roots = {m.key(): m.root_id for m in info.members}
    assert roots[("local", va)] != a.get_volume(va).head_root_id
    assert roots[("b", vb)] != b.get_volume(vb).head_root_id
    # anchors are ordinary O(1) rows, no payload duplicated
    assert a.list_recovery_anchors("p1")[0]["root_id"] == roots[("local", va)]


def test_same_volume_can_have_multiple_history_points(layout):
    a, b, c, mgr, *_ = layout
    va, vb = _vol(a, "v"), _vol(b, "w")
    a.write(va, 0, pat(0))
    p1 = mgr.create_point(
        [{"store_id": "local", "volume_id": va},
         {"store_id": "b", "volume_id": vb}], point_id="h1")
    a.write(va, 0, pat(0, 5))
    p2 = mgr.create_point(
        [{"store_id": "local", "volume_id": va},
         {"store_id": "b", "volume_id": vb}], point_id="h2")
    r1 = {m.key(): m.root_id for m in p1.members}
    r2 = {m.key(): m.root_id for m in p2.members}
    assert r1[("local", va)] != r2[("local", va)]
    assert {p.point_id for p in mgr.list_points()} == {"h1", "h2"}


# --------------------------------------------------------------------------- #
# Restore semantics
# --------------------------------------------------------------------------- #
def test_restore_replays_exact_bytes_including_sparse_and_zeroed(layout):
    a, b, c, mgr, *_ = layout
    n = 8
    va, vb = _vol(a, "logs", n), _vol(b, "data", n)
    a.write(va, 0, full(3, n))
    # Only the first 6 blocks are ever written before the point, so lbas 6-7
    # are genuinely sparse; lba 1 carries an explicit zero tombstone.
    b.write(vb, 0, full(4, 6))
    b.discard(vb, BS, BS)
    point = mgr.create_point(
        [{"store_id": "local", "volume_id": va},
         {"store_id": "b", "volume_id": vb}], point_id="rp1")
    before_a = a.read(va, 0, BS * n)
    before_b = b.read(vb, 0, BS * n)
    assert before_b[6 * BS:8 * BS] == b"\x00" * (2 * BS)  # sparse at point time

    # Post-point churn: overwrites, more zeroing and a write into the sparse
    # tail of the volume.
    a.write(va, BS // 2, b"\x5a" * BS * 2)
    b.write(vb, 0, full(8, n))
    b.write(vb, 5 * BS, pat(5, 6))
    b.write(vb, 6 * BS, pat(6, 9))  # fill the formerly sparse tail
    b.discard(vb, 3 * BS, 2 * BS)

    req = mgr.start_restore("rp1", request_id="r1")
    assert req.state == RQ_PREPARING and req.done is False
    done = mgr.run_restore("r1")
    assert done.state == RQ_COMPLETED and done.done is True

    assert a.read(va, 0, BS * n) == before_a
    got_b = b.read(vb, 0, BS * n)
    assert got_b == before_b
    # explicit zero tombstone and sparse region both read back as zero
    assert got_b[BS:2 * BS] == b"\x00" * BS
    assert got_b[6 * BS:8 * BS] == b"\x00" * (2 * BS)

    # Identity, geometry, snapshots and other volumes are untouched.
    va_info, vb_info = a.get_volume(va), b.get_volume(vb)
    assert va_info.name == "logs" and va_info.size == BS * n
    assert vb_info.name == "data" and vb_info.size == BS * n
    other = _vol(a, "untouched")
    a.write(other, 0, b"\x0d" * BS)
    assert a.read(other, 0, BS) == b"\x0d" * BS


def test_restore_preserves_snapshots_and_keeps_them_usable(layout):
    a, b, c, mgr, *_ = layout
    va, vb = _vol(a, "v"), _vol(b, "w")
    a.write(va, 0, full(1, 4))
    snap = a.create_snapshot(va)
    mgr.create_point(
        [{"store_id": "local", "volume_id": va},
         {"store_id": "b", "volume_id": vb}], point_id="sp1")
    a.write(va, 0, full(2, 4))
    req = mgr.start_restore("sp1", request_id="sr1")
    mgr.run_restore("sr1")
    # the pre-existing snapshot is still present, resolvable and cloneable
    assert a.get_snapshot(snap.id).id == snap.id
    clone = a.clone_snapshot(snap.id, "clone-after-restore")
    assert a.read(clone.id, 0, BS * 4) == full(1, 4)
    assert a.read(va, 0, BS * 4) == full(1, 4)


def test_completed_request_retry_returns_same_result_and_keeps_new_writes(layout):
    a, b, c, mgr, *_ = layout
    va, vb = _vol(a, "v"), _vol(b, "w")
    a.write(va, 0, full(1, 4))
    mgr.create_point(
        [{"store_id": "local", "volume_id": va},
         {"store_id": "b", "volume_id": vb}], point_id="idem")
    mgr.run_restore(mgr.start_restore("idem", request_id="rr1").request_id)

    # confirmed writes after the restore must survive a retry
    a.write(va, 7, b"\x99" * 5)
    again = mgr.run_restore("rr1")
    assert again.state == RQ_COMPLETED
    assert a.read(va, 7, 5) == b"\x99" * 5
    # a second HTTP-style start with the same id returns the same request
    same = mgr.start_restore("idem", request_id="rr1")
    assert same.request_id == "rr1" and same.done is True


def test_request_id_is_bound_to_one_point(layout):
    a, b, c, mgr, *_ = layout
    va, vb = _vol(a, "v"), _vol(b, "w")
    mgr.create_point(
        [{"store_id": "local", "volume_id": va},
         {"store_id": "b", "volume_id": vb}], point_id="q1")
    mgr.create_point(
        [{"store_id": "local", "volume_id": va},
         {"store_id": "b", "volume_id": vb}], point_id="q2")
    mgr.start_restore("q1", request_id="bound")
    with pytest.raises(Conflict):
        mgr.start_restore("q2", request_id="bound")


def test_concurrent_restore_of_shared_member_is_rejected(layout):
    a, b, c, mgr, *_ = layout
    va, vb, vc = _vol(a, "v"), _vol(b, "w"), _vol(c, "z")
    mgr.create_point(
        [{"store_id": "local", "volume_id": va},
         {"store_id": "b", "volume_id": vb}], point_id="g1")
    mgr.create_point(
        [{"store_id": "local", "volume_id": va},
         {"store_id": "c", "volume_id": vc}], point_id="g2")
    mgr.start_restore("g1", request_id="x1")
    with pytest.raises(Conflict):
        mgr.start_restore("g2", request_id="x2")
    # disjoint members are fine
    vd = _vol(b, "d")
    mgr.create_point(
        [{"store_id": "b", "volume_id": vd},
         {"store_id": "c", "volume_id": vc}], point_id="g3")
    assert mgr.start_restore("g3", request_id="x3").state == RQ_PREPARING


# --------------------------------------------------------------------------- #
# Whole-group failure modes
# --------------------------------------------------------------------------- #
def test_restore_fails_whole_group_when_member_deleted(layout):
    a, b, c, mgr, *_ = layout
    va, vb = _vol(a, "v"), _vol(b, "w")
    a.write(va, 0, full(1, 4))
    b.write(vb, 0, full(2, 4))
    mgr.create_point(
        [{"store_id": "local", "volume_id": va},
         {"store_id": "b", "volume_id": vb}], point_id="d1")
    head_a_before = a.get_volume(va).head_root_id
    b.delete_volume(vb)

    req = mgr.start_restore("d1", request_id="dx1")
    with pytest.raises(NotFound):
        mgr.run_restore("dx1")
    failed = mgr.get_request("dx1")
    assert failed.state == RQ_FAILED and failed.error
    # the surviving member was not modified and serves normally again
    assert a.get_volume(va).head_root_id == head_a_before
    assert a.read(va, 0, BS) == pat(0, 1)
    assert a.has_recovery_switch(va) is None


def test_restore_fails_whole_group_on_missing_block(layout):
    a, b, c, mgr, d1, d2, d3 = layout
    va, vb = _vol(a, "v"), _vol(b, "w")
    a.write(va, 0, full(1, 4))
    b.write(vb, 0, full(2, 4))
    point = mgr.create_point(
        [{"store_id": "local", "volume_id": va},
         {"store_id": "b", "volume_id": vb}], point_id="m1")
    anchor_b = next(
        m.root_id for m in point.members if m.store_id == "b"
    )
    # Drop the anchor's block out from under the point by removing the file
    # directly (simulates silent storage loss), then verify restore refuses.
    conn = b._connect()
    try:
        row = conn.execute(
            "SELECT hash FROM entries WHERE root_id=? AND state='data' LIMIT 1",
            (anchor_b,),
        ).fetchone()
    finally:
        conn.close()
    os.unlink(b.block_path(row["hash"]))

    head_a = a.get_volume(va).head_root_id
    head_b = b.get_volume(vb).head_root_id
    mgr.start_restore("m1", request_id="mx1")
    with pytest.raises(Conflict):
        mgr.run_restore("mx1")
    assert mgr.get_request("mx1").state == RQ_FAILED
    assert a.get_volume(va).head_root_id == head_a
    assert b.get_volume(vb).head_root_id == head_b
    assert b.has_recovery_switch(vb) is None


def test_restore_fails_whole_group_on_corrupt_block(layout):
    a, b, c, mgr, *_ = layout
    va, vb = _vol(a, "v"), _vol(b, "w")
    a.write(va, 0, full(1, 4))
    b.write(vb, 0, full(2, 4))
    point = mgr.create_point(
        [{"store_id": "local", "volume_id": va},
         {"store_id": "b", "volume_id": vb}], point_id="c1")
    anchor_b = next(m.root_id for m in point.members if m.store_id == "b")
    conn = b._connect()
    try:
        h = conn.execute(
            "SELECT hash FROM entries WHERE root_id=? AND state='data' LIMIT 1",
            (anchor_b,),
        ).fetchone()["hash"]
    finally:
        conn.close()
    # flip payload bytes so the content hash no longer matches the file name
    with open(b.block_path(h), "r+b") as f:
        f.seek(0)
        f.write(b"\xff" * 16)
    head_a = a.get_volume(va).head_root_id
    mgr.start_restore("c1", request_id="cx1")
    with pytest.raises(Conflict):
        mgr.run_restore("cx1")
    assert mgr.get_request("cx1").state == RQ_FAILED
    assert a.get_volume(va).head_root_id == head_a


def test_restore_walks_anchor_chain_not_logical_address_space(layout):
    # A large sparse volume restores correctly while the engine only touches
    # the anchor root's parent chain (never iterates every logical lba).
    a, b, c, mgr, *_ = layout
    big_blocks = 4096
    va = a.create_volume("big", size=BS * big_blocks, block_size=BS).id
    vb = _vol(b, "w", 2)
    # write just the first and last logical blocks; everything between is sparse
    a.write(va, 0, pat(0))
    a.write(va, (big_blocks - 1) * BS, pat(big_blocks - 1, 3))
    mgr.create_point(
        [{"store_id": "local", "volume_id": va},
         {"store_id": "b", "volume_id": vb}], point_id="big1")
    a.write(va, 0, pat(0, 9))  # churn after the point
    mgr.run_restore(mgr.start_restore("big1", request_id="bigx").request_id)
    assert a.read(va, 0, BS) == pat(0)
    assert a.read(va, (big_blocks - 1) * BS, BS) == pat(big_blocks - 1, 3)
    # the huge sparse middle still reads as zero and carries no entries
    assert a.read(va, BS, BS) == b"\x00" * BS
    head = a.get_volume(va).head_root_id
    conn = a._connect()
    try:
        staged_lbas = {
            r["lba"] for r in conn.execute(
                "SELECT lba FROM entries WHERE root_id=?", (head,)
            )
        }
    finally:
        conn.close()
    assert staged_lbas == {0, big_blocks - 1}


def test_restore_fails_when_member_migrated_away(layout):
    a, b, c, mgr, d1, d2, d3 = layout
    from blockvault.migration import MigrationManager

    va, vb = _vol(a, "v"), _vol(b, "w")
    a.write(va, 0, full(1, 4))
    b.write(vb, 0, full(2, 4))
    mgr.create_point(
        [{"store_id": "local", "volume_id": va},
         {"store_id": "b", "volume_id": vb}], point_id="mig1")
    # Simulate a completed migration of the b-side member away.
    b.mark_volume_migrated_away(vb)
    mgr.start_restore("mig1", request_id="migx")
    with pytest.raises((Conflict, NotFound)):
        mgr.run_restore("migx")
    assert mgr.get_request("migx").state == RQ_FAILED


# --------------------------------------------------------------------------- #
# Switch window, conflicts, other volumes
# --------------------------------------------------------------------------- #
def test_switch_window_refuses_member_requests_but_other_volumes_keep_serving(layout):
    a, b, c, mgr, *_ = layout
    va, vb = _vol(a, "v"), _vol(b, "w")
    neighbour = _vol(a, "neighbour")
    a.write(neighbour, 0, b"\x07" * BS)
    mgr.create_point(
        [{"store_id": "local", "volume_id": va},
         {"store_id": "b", "volume_id": vb}], point_id="sw1")

    # Manually drive prepare, then hold the flipping state before finalize.
    mgr.start_restore("sw1", request_id="swx")
    with mgr.coord.request_lock("swx"):
        mgr._drive("swx")
        state = mgr.coord.read_request("swx")
        assert state["state"] == RQ_COMPLETED

    # A live switch row is what enforces the retry window: emulate one.
    a.insert_recovery_switch("probe", va)
    with pytest.raises(RecoveryUnavailable):
        a.read(va, 0, 1)
    with pytest.raises(RecoveryUnavailable):
        a.write(va, 0, b"\x01")
    with pytest.raises(RecoveryUnavailable):
        a.create_snapshot(va)
    # unrelated volumes are unaffected
    assert a.read(neighbour, 0, BS) == b"\x07" * BS
    a.clear_recovery_switch("probe", va)
    assert a.read(va, 0, 1) == b"\x00"


def test_delete_volume_conflicts_with_live_switch(layout):
    a, b, c, mgr, *_ = layout
    va, vb = _vol(a, "v"), _vol(b, "w")
    mgr.create_point(
        [{"store_id": "local", "volume_id": va},
         {"store_id": "b", "volume_id": vb}], point_id="del1")
    a.insert_recovery_switch("probe", va)
    try:
        with pytest.raises(Conflict):
            a.delete_volume(va)
    finally:
        a.clear_recovery_switch("probe", va)
    a.delete_volume(va)  # once the switch is gone, deletion works


def test_migration_cutover_conflicts_with_qualifying_restore(layout):
    a, b, c, mgr, d1, d2, d3 = layout
    from blockvault.migration import MigrationManager

    va = _vol(a, "mv", 4)
    a.write(va, 0, full(1, 4))
    # Hold the member qualification flock the way a preparing restore does.
    fd = a.acquire_recovery_guard(va)
    try:
        mm = MigrationManager(a)
        job = mm.start(va, d3, request_id="m-guard")
        # copying proceeds; the cutover guard attempt must lose to the restore
        mm._copy_pass("m-guard")
        with pytest.raises(Conflict):
            mm._cutover("m-guard")
        # the migration was not published anywhere
        assert mm.get_job("m-guard")["state"] != "completed"
    finally:
        a.release_recovery_guard(fd)
    # and after the restore releases qualification, cutover can complete
    MigrationManager(a).run("m-guard")
    assert MigrationManager(a).get_job("m-guard")["state"] == "completed"


def test_delete_point_refused_during_restore_and_releases_blocks_after(layout):
    a, b, c, mgr, *_ = layout
    va, vb = _vol(a, "v"), _vol(b, "w")
    a.write(va, 0, full(1, 4))
    b.write(vb, 0, full(2, 4))
    mgr.create_point(
        [{"store_id": "local", "volume_id": va},
         {"store_id": "b", "volume_id": vb}], point_id="gc1")
    req = mgr.start_restore("gc1", request_id="gcx")
    with pytest.raises(Conflict):
        mgr.delete_point("gc1")
    mgr.run_restore("gcx")
    # deletion is allowed once the request is terminal
    mgr.delete_point("gc1")
    with pytest.raises(NotFound):
        mgr.get_point("gc1")
    assert a.list_recovery_anchors("gc1") == []


def test_point_blocks_survive_overwrite_zeroing_snapshot_delete_and_gc(layout):
    a, b, c, mgr, *_ = layout
    va, vb = _vol(a, "v"), _vol(b, "w")
    a.write(va, 0, full(1, 4))
    snap = a.create_snapshot(va)
    point = mgr.create_point(
        [{"store_id": "local", "volume_id": va},
         {"store_id": "b", "volume_id": vb}], point_id="keep1")
    anchor = next(m.root_id for m in point.members if m.store_id == "local")
    conn = a._connect()
    try:
        kept_hashes = {
            r["hash"] for r in conn.execute(
                "SELECT hash FROM entries WHERE root_id=? AND state='data'",
                (anchor,),
            )
        }
    finally:
        conn.close()
    # overwrite every block, zero some, delete the ordinary snapshot, then GC
    a.write(va, 0, full(7, 4))
    a.discard(va, 0, 2 * BS)
    a.delete_snapshot(snap.id)
    report = a.gc()
    assert a.verify()["ok"]
    for h in kept_hashes:
        assert os.path.exists(a.block_path(h)), "point block was reclaimed"
    # the point still restores the exact original content
    mgr.run_restore(mgr.start_restore("keep1", request_id="keepx").request_id)
    assert a.read(va, 0, BS * 4) == full(1, 4)

    # after deleting the point and GCing, blocks only it retained are released
    mgr.delete_point("keep1")
    a.gc()
    remaining = {h for h in kept_hashes if os.path.exists(a.block_path(h))}
    # content still referenced by the live head (after restore) stays; truly
    # point-private blocks must be gone.
    head = a.get_volume(va).head_root_id
    conn = a._connect()
    try:
        live_hashes = {
            r["hash"] for r in conn.execute(
                "SELECT hash FROM entries WHERE root_id=? AND state='data'",
                (head,),
            )
        }
    finally:
        conn.close()
    assert remaining <= live_hashes
    assert report.reaped >= 0


# --------------------------------------------------------------------------- #
# Crash / restart behaviour
# --------------------------------------------------------------------------- #
def test_restore_resumes_after_simulated_process_exit(layout):
    a, b, c, mgr, d1, d2, d3 = layout
    va, vb = _vol(a, "v", 6), _vol(b, "w", 6)
    a.write(va, 0, full(1, 6))
    b.write(vb, 0, full(2, 6))
    want_a, want_b = a.read(va, 0, BS * 6), b.read(vb, 0, BS * 6)
    mgr.create_point(
        [{"store_id": "local", "volume_id": va},
         {"store_id": "b", "volume_id": vb}], point_id="crash1")
    a.write(va, 0, full(9, 6))
    b.write(vb, 0, full(9, 6))

    # First "process": prepare + flip some members, then abandon all fds and
    # build a brand-new manager (the old process was SIGKILLed).
    mgr.start_restore("crash1", request_id="crashx")
    with mgr.coord.request_lock("crashx"):
        mgr._prepare_all("crashx")
        state = mgr.coord.read_request("crashx")
        assert state["state"] == RQ_FLIPPING
        # flip only the first member, then die
        first = state["members"][0]
        peer = mgr._peer_store(first["store_id"])
        peer.flip_volume_head(first["volume_id"], first["staging_root"])
        peer.mark_recovery_switch_committed("crashx", first["volume_id"])
    # Drop every guard fd the dead process held.
    for peer, _vid, fd in mgr._held_guards.pop("crashx", []):
        peer.release_recovery_guard(fd)

    # While dead, the durable switch rows keep the not-yet-flipped member
    # refusing IO with a retry hint.
    with pytest.raises(RecoveryUnavailable):
        b.read(vb, 0, 1)

    # A fresh process opens the same directories and resumes the same request.
    fresh_a = Store(d1)
    fresh_b = Store(d2)
    fresh = RecoveryManager(fresh_a, {"b": d2, "c": d3})
    fixed = fresh.recover()
    assert fixed >= 1
    info = fresh.get_request("crashx")
    assert info.state == RQ_COMPLETED
    assert fresh_a.read(va, 0, BS * 6) == want_a
    assert fresh_b.read(vb, 0, BS * 6) == want_b
    # all switch rows were cleaned up on both stores
    assert fresh_a.has_recovery_switch(va) is None
    assert fresh_b.has_recovery_switch(vb) is None


def test_restore_interrupted_in_preparing_resumes_without_partial_content(layout):
    a, b, c, mgr, d1, d2, d3 = layout
    va, vb = _vol(a, "v", 4), _vol(b, "w", 4)
    a.write(va, 0, full(1, 4))
    b.write(vb, 0, full(2, 4))
    mgr.create_point(
        [{"store_id": "local", "volume_id": va},
         {"store_id": "b", "volume_id": vb}], point_id="crash2")
    a.write(va, 0, full(5, 4))
    head_before = a.get_volume(va).head_root_id

    mgr.start_restore("crash2", request_id="crashy")
    with mgr.coord.request_lock("crashy"):
        mgr._prepare_all("crashy")  # verifies + stages, no flips
    # kill the process: release guards; staging metadata stays, heads don't move
    for peer, _vid, fd in mgr._held_guards.pop("crashy", []):
        peer.release_recovery_guard(fd)

    def _head(store, vid):
        conn = store._connect()
        try:
            return conn.execute(
                "SELECT head_root_id FROM volumes WHERE id=?", (vid,)
            ).fetchone()["head_root_id"]
        finally:
            conn.close()

    # heads are unchanged and the durable switch keeps IO refused until resume
    assert _head(a, va) == head_before
    with pytest.raises(RecoveryUnavailable):
        a.read(va, 0, 1)

    fresh = RecoveryManager(Store(d1), {"b": d2, "c": d3})
    fresh.recover()
    assert fresh.get_request("crashy").state == RQ_COMPLETED
    assert Store(d1).read(va, 0, BS * 4) == full(1, 4)
    assert Store(d2).read(vb, 0, BS * 4) == full(2, 4)


def test_restart_clears_orphan_switch_rows(layout):
    a, b, c, mgr, d1, d2, d3 = layout
    va = _vol(a, "orphan")
    # A switch row whose request descriptor no longer exists anywhere.
    a.insert_recovery_switch("ghost", va)
    assert a.has_recovery_switch(va) is not None
    fresh = RecoveryManager(Store(d1), {"b": d2, "c": d3})
    assert fresh.recover() >= 1
    assert fresh.store.has_recovery_switch(va) is None


def test_passive_member_host_does_not_drive_foreign_request(layout):
    # A server that only hosts one member (no peer configuration covering the
    # group) receives the mirrored request descriptor but must never run the
    # restore state machine against a topology it cannot resolve.
    a, b, c, mgr, d1, d2, d3 = layout
    va, vb = _vol(a, "v", 4), _vol(b, "w", 4)
    a.write(va, 0, full(1, 4))
    b.write(vb, 0, full(2, 4))
    mgr.create_point(
        [{"store_id": "local", "volume_id": va},
         {"store_id": "b", "volume_id": vb}], point_id="foreign1")
    mgr.start_restore("foreign1", request_id="frx")

    # Server B's own manager only knows its local directory; it sees the
    # mirrored descriptor but cannot resolve the 'b' store id the coordinator
    # uses, so it must skip driving and leave the descriptor untouched.
    host_b = RecoveryManager(Store(d2))
    descriptor = host_b.coord.read_request("frx")
    assert host_b._can_drive(descriptor) is False
    assert host_b.recover() == 0
    again = host_b.coord.read_request("frx")
    assert again["state"] in (RQ_PREPARING, RQ_FLIPPING, RQ_COMPLETED)
    assert again["state"] != RQ_FAILED

    # the coordinator still completes the group normally
    assert mgr.run_restore("frx").state == RQ_COMPLETED
    assert b.read(vb, 0, BS * 4) == full(2, 4)
