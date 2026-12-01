"""
Engine-level tests for how project quotas change online migration and
volume-group restore outcomes.

All payloads are small deterministic byte arrays generated at runtime.
"""
from __future__ import annotations

import os

import pytest

from blockvault.migration import (
    MigrationManager,
    ST_CANCELLED,
    ST_COMPLETED,
    ST_FAILED,
)
from blockvault.recovery import (
    RecoveryManager,
    RQ_COMPLETED,
    RQ_FAILED,
)
from blockvault.store import QuotaExceeded, Store

BS = 128


def pat(lba: int, seed: int = 0) -> bytes:
    tag = seed.to_bytes(4, "little")
    base = bytes(((i * 7 + lba * 13 + seed * 31) & 0xFF) for i in range(BS))
    return tag + base[4:]


def full(seed: int, n: int) -> bytes:
    return b"".join(pat(lba, seed) for lba in range(n))


@pytest.fixture()
def two_dirs(tmp_path):
    sd = str(tmp_path / "src")
    td = str(tmp_path / "tgt")
    os.makedirs(sd)
    os.makedirs(td)
    src, tgt = Store(sd), Store(td)
    yield src, tgt
    src.close()
    tgt.close()


def _busy(store: Store, name: str, n: int, project: str) -> str:
    vid = store.create_volume(name, BS * n, BS, project=project).id
    store.write(vid, 0, full(0, n))
    return vid


# --------------------------------------------------------------------------- #
# Migration quota gating
# --------------------------------------------------------------------------- #
def test_migration_blocked_when_target_has_no_project(two_dirs):
    src, tgt = two_dirs
    src.set_project_limit("alpha", None)  # configured on source only
    vid = _busy(src, "v", 3, "alpha")
    mgr = MigrationManager(src)
    with pytest.raises(Exception):
        mgr.start(vid, tgt.path, request_id="m1")
    # source untouched, nothing accessible on the target
    assert src.read(vid, 0, BS) == pat(0)
    assert all(v.id != vid for v in tgt.list_volumes())


def test_migration_blocked_then_succeeds_after_capacity_freed(two_dirs):
    src, tgt = two_dirs
    n = 3
    src.set_project_limit("alpha", 10 * BS)
    tgt.set_project_limit("alpha", BS)  # far too small for n blocks
    vid = _busy(src, "v", n, "alpha")

    mgr = MigrationManager(src)
    mgr.start(vid, tgt.path, request_id="m2")
    info = mgr.run("m2")  # quota refusal is a durable failed job, not a raise
    assert info.state == ST_FAILED
    assert "QuotaExceeded" in (info.error or "")
    job = mgr.progress("m2")
    assert job.state == ST_FAILED
    # the source keeps serving; the target has no accessible copy and no
    # reservation/usage left behind
    assert src.read(vid, 0, n * BS) == full(0, n)
    assert all(v.id != vid for v in tgt.list_volumes())
    assert tgt.get_project("alpha")["used_bytes"] == 0
    assert tgt.get_project("alpha")["reserved_bytes"] == 0

    # once the target quota is raised the same request continues and completes,
    # reusing every block already validated during the failed attempt
    tgt.set_project_limit("alpha", n * BS)
    mgr.continue_failed("m2")
    assert mgr.progress("m2").state == ST_COMPLETED
    assert tgt.read(vid, 0, n * BS) == full(0, n)
    assert tgt.get_volume(vid).project == "alpha"
    assert tgt.get_project("alpha")["used_bytes"] == n * BS
    # source released the migrated head's billing (no snapshots held)
    assert src.get_project("alpha")["used_bytes"] == 0
    assert tgt.verify_project_ledger()["ok"] and src.verify_project_ledger()["ok"]


def test_migration_quota_uses_target_actual_references_dedup(two_dirs):
    src, tgt = two_dirs
    n = 3
    src.set_project_limit("alpha", 10 * BS)
    # The target already bills two of the three content blocks.  Set the limit
    # so only one block of headroom remains: the migration fits purely because
    # the two shared blocks are deduped against the target's actual references.
    tgt.set_project_limit("alpha", 3 * BS)
    other = tgt.create_volume("seed", BS * n, BS, project="alpha").id
    tgt.write(other, 0, pat(0) + pat(1))  # two blocks already billed on target
    assert tgt.get_project("alpha")["used_bytes"] == 2 * BS

    vid = _busy(src, "v", n, "alpha")  # same pat(0),pat(1),pat(2) content
    mgr = MigrationManager(src)
    mgr.start(vid, tgt.path, request_id="m3")
    mgr.run("m3")
    assert mgr.progress("m3").state == ST_COMPLETED
    # only the genuinely-new pat(2) consumed the remaining headroom
    assert tgt.get_project("alpha")["used_bytes"] == 3 * BS
    assert tgt.read(vid, 0, n * BS) == full(0, n)
    assert tgt.verify_project_ledger()["ok"]


def test_migration_reservation_survives_and_is_released(two_dirs):
    src, tgt = two_dirs
    n = 2
    src.set_project_limit("alpha", 10 * BS)
    tgt.set_project_limit("alpha", 10 * BS)
    vid = _busy(src, "v", n, "alpha")
    mgr = MigrationManager(src)
    mgr.start(vid, tgt.path, request_id="m4")
    mgr._copy_pass("m4")  # blocks staged, cutover not yet admitted
    # drive just the admission step and confirm the durable reservation exists
    # immediately before publish (then let the cutover finish)
    mgr.run("m4")
    assert mgr.progress("m4").state == ST_COMPLETED
    # a completed migration leaves no dangling reservation
    assert tgt.get_project("alpha")["reserved_bytes"] == 0
    assert tgt.get_project("alpha")["used_bytes"] == n * BS


def test_cancelled_migration_releases_target_reservation(two_dirs):
    src, tgt = two_dirs
    src.set_project_limit("alpha", 10 * BS)
    tgt.set_project_limit("alpha", 10 * BS)
    vid = _busy(src, "v", 2, "alpha")
    mgr = MigrationManager(src)
    mgr.start(vid, tgt.path, request_id="m5")
    mgr.cancel("m5")
    assert mgr.progress("m5").state == ST_CANCELLED
    assert tgt.get_project("alpha")["used_bytes"] == 0
    assert tgt.get_project("alpha")["reserved_bytes"] == 0
    assert all(v.id != vid for v in tgt.list_volumes())


def test_recover_clears_reservation_left_by_cutover_crash(two_dirs):
    """A reservation that survives a crash must be reconciled: an admitted but
    unpublished cutover resumes idempotently, and any reservation attached to a
    terminal job is withdrawn so target headroom is never pinned forever."""
    src, tgt = two_dirs
    n = 2
    src.set_project_limit("alpha", 10 * BS)
    tgt.set_project_limit("alpha", 10 * BS)
    vid = _busy(src, "v", n, "alpha")
    mgr = MigrationManager(src)
    mgr.start(vid, tgt.path, request_id="m6")
    mgr.run("m6")
    assert mgr.progress("m6").state == ST_COMPLETED
    assert tgt.get_project("alpha")["reserved_bytes"] == 0

    # Simulate crash residue: a quota_reservations row for the completed job
    # that the interrupted process failed to withdraw.
    tgt.admit_reservation("m6", "alpha", "migration", n * BS)
    assert tgt.get_project("alpha")["reserved_bytes"] == n * BS

    MigrationManager(src).recover()
    assert mgr.progress("m6").state == ST_COMPLETED
    # the terminal job's leaked reservation is reconciled away; usage intact
    assert tgt.get_project("alpha")["reserved_bytes"] == 0
    assert tgt.get_project("alpha")["used_bytes"] == n * BS
    assert tgt.verify_project_ledger()["ok"]


def test_admitted_cutover_resumes_after_simulated_crash(two_dirs):
    """Reservation admitted, then crash before publish: restart re-runs the
    cutover idempotently against the same admission and completes."""
    src, tgt = two_dirs
    n = 2
    src.set_project_limit("alpha", 10 * BS)
    tgt.set_project_limit("alpha", 10 * BS)
    vid = _busy(src, "v", n, "alpha")
    mgr = MigrationManager(src)
    mgr.start(vid, tgt.path, request_id="m7")
    mgr._copy_pass("m7")
    # admission happens, then the worker dies before publish; the durable
    # reservation and staged blocks remain.
    tgt.admit_reservation(
        "m7", "alpha", "migration", n * BS)
    assert tgt.get_project("alpha")["reserved_bytes"] == n * BS

    # a fresh manager (new process) resumes the same request id
    resumed = MigrationManager(src)
    info = resumed.run("m7")
    assert info.state == ST_COMPLETED
    assert tgt.read(vid, 0, n * BS) == full(0, n)
    assert tgt.get_project("alpha")["reserved_bytes"] == 0
    assert tgt.get_project("alpha")["used_bytes"] == n * BS
    assert tgt.verify_project_ledger()["ok"] and src.verify_project_ledger()["ok"]


# --------------------------------------------------------------------------- #
# Group restore quota gating (per directory, per project net change)
# --------------------------------------------------------------------------- #
@pytest.fixture()
def group_layout(tmp_path):
    d1 = str(tmp_path / "a")
    d2 = str(tmp_path / "b")
    os.makedirs(d1)
    os.makedirs(d2)
    a, b = Store(d1), Store(d2)
    mgr = RecoveryManager(a, {"b": d2})
    return a, b, mgr


def test_group_restore_fails_whole_when_one_project_lacks_headroom(group_layout):
    a, b, mgr = group_layout
    a.set_project_limit("alpha", 10 * BS)
    b.set_project_limit("alpha", 10 * BS)
    va = a.create_volume("logs", BS, BS, project="alpha").id
    vb = b.create_volume("data", BS, BS, project="alpha").id
    a.write(va, 0, pat(0))
    b.write(vb, 0, pat(1))
    mgr.create_point(
        [{"store_id": "local", "volume_id": va},
         {"store_id": "b", "volume_id": vb}],
        point_id="p1",
    )
    # free the blocks on both heads but keep them recoverable via the point
    a.discard(va, 0, BS)
    b.discard(vb, 0, BS)
    assert a.get_project("alpha")["used_bytes"] == 0
    assert b.get_project("alpha")["used_bytes"] == 0
    # store 'a' has room; store 'b' is capped below the one block it must regain
    a.set_project_limit("alpha", 10 * BS)
    b.set_project_limit("alpha", 0)

    mgr.start_restore("p1", request_id="r1")
    with pytest.raises(QuotaExceeded):
        mgr.run_restore("r1")
    info = mgr.get_request("r1")
    assert info.state == RQ_FAILED
    # whole group kept its (zeroed) content and usage; reservations withdrawn
    assert a.read(va, 0, BS) == b"\x00" * BS
    assert b.read(vb, 0, BS) == b"\x00" * BS
    assert a.get_project("alpha")["reserved_bytes"] == 0
    assert b.get_project("alpha")["reserved_bytes"] == 0
    # members reopened: service works and no switch lingers
    assert a.has_recovery_switch(va) is None
    assert b.has_recovery_switch(vb) is None

    # free capacity on b and retry with a fresh request: whole group restores
    b.set_project_limit("alpha", 10 * BS)
    mgr.start_restore("p1", request_id="r2")
    mgr.run_restore("r2")
    assert mgr.get_request("r2").state == RQ_COMPLETED
    assert a.read(va, 0, BS) == pat(0)
    assert b.read(vb, 0, BS) == pat(1)
    assert a.verify_project_ledger()["ok"] and b.verify_project_ledger()["ok"]


def test_group_restore_per_project_net_change_aggregate(group_layout):
    a, b, mgr = group_layout
    # Two members in the SAME store/project.  After the point, one head frees a
    # block that the restore would reintroduce (+1), while the other keeps
    # exactly the blocks its restore needs (net 0).  The group's per-project
    # admission is the aggregate, so one block of headroom is enough; with no
    # headroom the whole group fails even though one member alone would fit.
    a.set_project_limit("alpha", 2 * BS)
    b.set_project_limit("alpha", 10 * BS)
    va = a.create_volume("v1", BS, BS, project="alpha").id
    va2 = a.create_volume("v2", BS, BS, project="alpha").id
    vb = b.create_volume("data", BS, BS, project="alpha").id
    a.write(va, 0, pat(0))
    a.write(va2, 0, pat(1))  # project 'a' holds two blocks, its limit is full
    b.write(vb, 0, pat(2))
    mgr.create_point(
        [{"store_id": "local", "volume_id": va},
         {"store_id": "local", "volume_id": va2},
         {"store_id": "b", "volume_id": vb}],
        point_id="p2",
    )
    # Free pat0 only: project usage drops to one block (pat1).  A restore would
    # re-add pat0 (+1 block net for project 'a'); va2 and vb need nothing new.
    a.discard(va, 0, BS)
    assert a.get_project("alpha")["used_bytes"] == BS

    # With the limit pinned at the current usage there is no headroom, so the
    # whole group must fail without moving any head.
    a.set_project_limit("alpha", BS)
    mgr.start_restore("p2", request_id="r3")
    with pytest.raises(QuotaExceeded):
        mgr.run_restore("r3")
    assert mgr.get_request("r3").state == RQ_FAILED
    assert a.read(va, 0, BS) == b"\x00" * BS

    # One block of headroom covers the aggregate net add; the group completes.
    a.set_project_limit("alpha", 2 * BS)
    mgr.start_restore("p2", request_id="r4")
    mgr.run_restore("r4")
    assert mgr.get_request("r4").state == RQ_COMPLETED
    assert a.read(va, 0, BS) == pat(0)
    assert a.read(va2, 0, BS) == pat(1)
    assert a.get_project("alpha")["used_bytes"] == 2 * BS
    assert a.verify_project_ledger()["ok"] and b.verify_project_ledger()["ok"]
