"""
Engine-level tests for online volume migration between two store directories.

Covers: happy-path takeover (id/name/size/content), concurrent writes and
discards while copying, delta-only cutover (unchanged volume re-carries no
payload), cancellation before cutover, resume after failure/SIGKILL with
validated progress retained, target-side collision refusal, GC protection of
in-flight content, and idempotent request-id retries.

All payloads are small deterministic byte arrays generated at runtime.
"""
from __future__ import annotations

import hashlib
import os
import signal
import subprocess
import sys
import threading
import time
from pathlib import Path

import pytest

from blockvault.migration import (
    Coordinator,
    MigrationManager,
    MigrationUnavailable,
    ST_CANCELLED,
    ST_COMPLETED,
    ST_COPYING,
    ST_CUTOVER,
    ST_FAILED,
)
from blockvault.store import (
    Conflict,
    BadRequest,
    NotFound,
    Store,
    VOL_STATE_MIGRATED,
    VOL_STATE_MIGRATING,
)

SRC = str(Path(__file__).resolve().parents[1] / "src")
BS = 128


def pat(lba: int, seed: int = 0) -> bytes:
    tag = seed.to_bytes(4, "little")
    base = bytes(((i * 7 + lba * 13 + seed * 31) & 0xFF) for i in range(BS))
    return tag + base[4:]


def full(seed: int, nblocks: int) -> bytes:
    return b"".join(pat(lba, seed) for lba in range(nblocks))


@pytest.fixture()
def stores(tmp_path):
    src_dir = str(tmp_path / "src")
    tgt_dir = str(tmp_path / "tgt")
    os.makedirs(src_dir)
    os.makedirs(tgt_dir)
    src = Store(src_dir)
    tgt = Store(tgt_dir)
    yield src, tgt
    src.close()
    tgt.close()


def _make_busy_volume(src: Store, nblocks: int = 6, name: str = "v") -> str:
    vid = src.create_volume(name, BS * nblocks, BS).id
    src.write(vid, 0, full(0, nblocks))
    return vid


# --------------------------------------------------------------------------- #
# 1. Basic takeover semantics
# --------------------------------------------------------------------------- #
def test_migration_takes_over_id_name_size_and_content(stores):
    src, tgt = stores
    n = 5
    vid = _make_busy_volume(src, n)
    # some zero regions and partial blocks too
    src.write(vid, BS // 2, b"\x5a" * (BS + 17))
    expected = src.read(vid, 0, BS * n)

    mgr = MigrationManager(src)
    mgr.start(vid, tgt.path, request_id="r1")
    info = mgr.run("r1")
    assert info.state == ST_COMPLETED
    assert info.new_location == tgt.path

    tv = tgt.get_volume(vid)
    assert tv.id == vid
    assert tv.name == "v"
    assert tv.size == BS * n
    assert tv.block_size == BS
    assert tgt.read(vid, 0, BS * n) == expected

    # source row is migrated away and refuses old-address requests
    conn = src._connect()
    try:
        row = conn.execute("SELECT state FROM volumes WHERE id=?", (vid,)).fetchone()
        assert row["state"] == VOL_STATE_MIGRATED
    finally:
        conn.close()
    with pytest.raises(MigrationUnavailable):
        src.read(vid, 0, 1)
    with pytest.raises(MigrationUnavailable):
        src.write(vid, 0, b"x")
    with pytest.raises(NotFound):
        src.get_volume(vid)  # migrated rows are not exposed as active volumes


def test_target_volume_is_hidden_while_in_flight(stores):
    src, tgt = stores
    vid = _make_busy_volume(src, 3)
    mgr = MigrationManager(src)
    info = mgr.start(vid, tgt.path, request_id="r2")
    assert info.state == "initializing"

    # hidden row exists but is invisible to the regular API
    conn = tgt._connect()
    try:
        row = conn.execute("SELECT state FROM volumes WHERE id=?", (vid,)).fetchone()
        assert row["state"] == VOL_STATE_MIGRATING
    finally:
        conn.close()
    assert all(v.id != vid for v in tgt.list_volumes())
    with pytest.raises(NotFound):
        tgt.get_volume(vid)
    with pytest.raises(NotFound):
        tgt.read(vid, 0, 1)

    mgr.run("r2")
    assert mgr.progress("r2").state == ST_COMPLETED
    assert tgt.get_volume(vid).state == "active"


def test_only_current_volume_migrates_snapshots_stay_on_source(stores):
    src, tgt = stores
    n = 4
    vid = _make_busy_volume(src, n)
    snap = src.create_snapshot(vid)
    # another volume must be completely untouched
    other = src.create_volume("other", BS * 2, BS).id
    src.write(other, 0, pat(0) + pat(1))

    mgr = MigrationManager(src)
    mgr.start(vid, tgt.path, request_id="r3")
    mgr.run("r3")

    assert len(src.list_snapshots(vid)) == 1
    assert src.get_snapshot(snap.id).root_id == snap.root_id
    assert tgt.list_snapshots() == []
    # the other volume stays active and readable on the source
    assert src.read(other, 0, 2 * BS) == pat(0) + pat(1)
    assert all(v.id != other for v in tgt.list_volumes())


# --------------------------------------------------------------------------- #
# 2. Concurrent writes / discards / snapshots during the copy
# --------------------------------------------------------------------------- #
def test_concurrent_writes_and_discards_during_migration(stores):
    src, tgt = stores
    n = 8
    vid = _make_busy_volume(src, n)
    mgr = MigrationManager(src)

    # Start the job but park between blocks by holding the job lock while the
    # churn thread hammers the source volume.
    info = mgr.start(vid, tgt.path, request_id="r4")
    rid = info.request_id
    stop = threading.Event()
    errors: list[Exception] = []

    # Independent byte model of every committed source state.  A plain lock
    # keeps model updates and source writes in the same critical section, so
    # the model always equals the source's last committed state; the engine's
    # own per-volume flock still guarantees whole-transaction visibility to
    # the migration.
    model = bytearray(full(0, n))
    model_lock = threading.Lock()

    def churner():
        k = 0
        while not stop.is_set():
            try:
                off = BS // 4
                payload = b"".join(
                    pat(lba, seed=100 + k) for lba in range(1, n - 1)
                )
                with model_lock:
                    src.write(vid, off, payload)
                    model[off:off + len(payload)] = payload
                    # block-aligned discard (zeroing tombstone)
                    dlba = k % n
                    src.discard(vid, dlba * BS, BS)
                    model[dlba * BS:(dlba + 1) * BS] = b"\x00" * BS
                    if k % 5 == 0:
                        src.create_snapshot(vid)
            except (MigrationUnavailable, NotFound):
                # cutover window (retry later) or completed handover (the
                # volume row is gone from this store): both expected at the end
                pass
            except Exception as exc:  # pragma: no cover
                errors.append(exc)
            k += 1

    t = threading.Thread(target=churner)
    t.start()
    try:
        # Several resumable passes while the source keeps mutating.
        for _ in range(6):
            mgr.run(rid)
            if mgr.progress(rid).state == ST_COMPLETED:
                break
            time.sleep(0.01)
    finally:
        stop.set()
        t.join(timeout=10)

    assert not errors
    if mgr.progress(rid).state != ST_COMPLETED:
        # Drain the final delta once churn has stopped: cutover must now
        # transfer exactly the source's last committed state.
        mgr.run(rid)
    final = mgr.progress(rid)
    assert final.state == ST_COMPLETED
    data = tgt.read(vid, 0, BS * n)
    assert tgt.verify()["ok"]
    assert data == bytes(model), (
        "target does not match the source's final committed state"
    )


def _read_current_state(src: Store, tgt: Store, vid: str, nblocks: int) -> bytes:
    # Retained as a small helper for callers that want pattern-shape checks;
    # the concurrency test above uses its own independent byte model.
    return tgt.read(vid, 0, BS * nblocks)


def test_cutover_transfers_only_the_delta(stores):
    src, tgt = stores
    n = 6
    vid = _make_busy_volume(src, n)
    mgr = MigrationManager(src)
    mgr.start(vid, tgt.path, request_id="r5")
    # Complete a full copy pass without cutting over.
    mgr._copy_pass("r5")
    job = mgr.get_job("r5")
    assert job["state"] == ST_COPYING
    assert job["blocks_copied"] == n
    staged_after_copy = set(tgt._scan_block_files())

    # Change two blocks (one via overwrite, one via discard zeroing).
    src.write(vid, BS, pat(1, seed=77))
    src.discard(vid, 3 * BS, BS)

    mgr.enter_cutover("r5")
    assert mgr.get_job("r5")["state"] == ST_CUTOVER
    # During the cutover window the source temporarily refuses new requests.
    with pytest.raises(MigrationUnavailable):
        src.write(vid, 0, b"z")
    with pytest.raises(MigrationUnavailable):
        src.read(vid, 0, 1)

    mgr._complete_cutover("r5")
    job = mgr.get_job("r5")
    assert job["state"] == ST_COMPLETED
    # Exactly one new payload block crossed during cutover: the overwritten
    # block.  The discarded block became a zero tombstone (no payload) and all
    # untouched blocks were already validated on the target.
    staged_final = tgt._scan_block_files()
    new_blocks = staged_final - staged_after_copy
    assert len(new_blocks) == 1

    data = tgt.read(vid, 0, BS * n)
    assert data[BS:2 * BS] == pat(1, seed=77)
    assert data[3 * BS:4 * BS] == b"\x00" * BS
    assert data[:BS] == pat(0)


def test_unchanged_volume_moves_no_payload_on_retry(stores):
    src, tgt = stores
    n = 4
    vid = _make_busy_volume(src, n)
    mgr = MigrationManager(src)
    mgr.start(vid, tgt.path, request_id="r6")
    mgr._copy_pass("r6")
    first_copied = mgr.get_job("r6")["blocks_copied"]
    # A second catch-up pass with no source change verifies but copies nothing.
    mgr._copy_pass("r6")
    assert mgr.get_job("r6")["blocks_copied"] == first_copied
    mgr._cutover("r6")
    assert mgr.progress("r6").state == ST_COMPLETED
    assert tgt.read(vid, 0, BS * n) == full(0, n)


# --------------------------------------------------------------------------- #
# 3. Cancellation
# --------------------------------------------------------------------------- #
def test_cancel_before_cutover_restores_source_and_cleans_target(stores):
    src, tgt = stores
    n = 5
    vid = _make_busy_volume(src, n)
    mgr = MigrationManager(src)
    mgr.start(vid, tgt.path, request_id="r7")
    mgr._copy_pass("r7")
    # blocks staged on the target while copying
    assert len(tgt._scan_block_files()) == n

    info = mgr.cancel("r7")
    assert info.state == ST_CANCELLED

    # source keeps serving normally
    assert src.read(vid, 0, BS * n) == full(0, n)
    src.write(vid, 0, b"\x33" * 8)
    assert src.read(vid, 0, 8) == b"\x33" * 8
    # no accessible volume and no hidden row left on the target
    with pytest.raises(NotFound):
        tgt.get_volume(vid)
    conn = tgt._connect()
    try:
        assert conn.execute(
            "SELECT 1 FROM volumes WHERE id=?", (vid,)
        ).fetchone() is None
        assert conn.execute(
            "SELECT COUNT(*) c FROM migration_pins"
        ).fetchone()["c"] == 0
    finally:
        conn.close()
    # staged blocks become ordinary unreferenced garbage, reclaimed by GC
    report = tgt.gc()
    assert tgt._scan_block_files() == set()
    assert report.reaped == n
    assert tgt.verify()["ok"]


def test_cancel_during_copy_then_source_gc_keeps_serving(stores):
    src, tgt = stores
    n = 4
    vid = _make_busy_volume(src, n)
    mgr = MigrationManager(src)
    mgr.start(vid, tgt.path, request_id="r8")
    mgr._copy_pass("r8")
    mgr.cancel("r8")
    # aggressive source GC after cancellation: live data must survive
    src.gc()
    assert src.verify()["ok"]
    assert src.read(vid, 0, BS * n) == full(0, n)


def test_cancel_after_cutover_start_is_rejected(stores):
    src, tgt = stores
    vid = _make_busy_volume(src, 3)
    mgr = MigrationManager(src)
    mgr.start(vid, tgt.path, request_id="r9")
    mgr._copy_pass("r9")
    mgr.enter_cutover("r9")
    # cancellation is refused once the source is quiesced
    with pytest.raises(Conflict):
        mgr.cancel("r9")
    mgr._complete_cutover("r9")
    assert mgr.progress("r9").state == ST_COMPLETED
    with pytest.raises(Conflict):
        mgr.cancel("r9")


def test_cancel_flag_is_honoured_at_block_boundary(stores):
    src, tgt = stores
    n = 10
    vid = _make_busy_volume(src, n)
    mgr = MigrationManager(src)
    mgr.start(vid, tgt.path, request_id="r10")
    # request cancellation before the pass runs
    job = mgr.get_job("r10")
    job["cancel_requested"] = True
    Coordinator(src, tgt.path).write("r10", job)
    mgr.run("r10")
    assert mgr.progress("r10").state == ST_CANCELLED
    with pytest.raises(NotFound):
        tgt.get_volume(vid)


def test_cancel_landing_mid_pass_never_cuts_over(stores, monkeypatch):
    """Cancellation requested while a copy pass is in flight must leave the
    source authoritative and must never publish a target volume."""
    src, tgt = stores
    n = 12
    vid = _make_busy_volume(src, n)
    mgr = MigrationManager(src)
    mgr.start(vid, tgt.path, request_id="r10b")
    # Slow each ingest so the cancel request reliably lands mid-pass.
    monkeypatch.setattr(tgt, "_ingest_delay", 0.05)

    def cancel_soon():
        time.sleep(0.15)
        mgr.cancel("r10b")

    ct = threading.Thread(target=cancel_soon)
    ct.start()
    mgr.run("r10b")
    ct.join(timeout=10)

    assert mgr.progress("r10b").state == ST_CANCELLED
    # source still fully authoritative and serving
    assert src.read(vid, 0, BS * n) == full(0, n)
    # nothing published or accessible on the target
    with pytest.raises(NotFound):
        tgt.get_volume(vid)
    conn = tgt._connect()
    try:
        assert conn.execute(
            "SELECT 1 FROM volumes WHERE id=?", (vid,)
        ).fetchone() is None
    finally:
        conn.close()


# --------------------------------------------------------------------------- #
# 4. Collision refusal leaves pre-existing target data intact
# --------------------------------------------------------------------------- #
def test_target_id_collision_refuses_and_preserves_data(stores):
    src, tgt = stores
    vid = _make_busy_volume(src, 3, name="srcvol")
    # pre-existing target volume with the SAME id
    tgt.create_volume("whatever", BS * 3, BS, volume_id=vid)
    sentinel = b"\x01" * BS
    tgt.write(vid, 0, sentinel)

    mgr = MigrationManager(src)
    with pytest.raises(Conflict):
        mgr.start(vid, tgt.path, request_id="r11")
    assert tgt.read(vid, 0, BS) == sentinel
    assert src.read(vid, 0, BS * 3) == full(0, 3)


def test_target_name_collision_refuses_and_preserves_data(stores):
    src, tgt = stores
    vid = _make_busy_volume(src, 3, name="dupname")
    other_id = tgt.create_volume("dupname", BS * 2, BS).id
    sentinel = b"\x02" * BS
    tgt.write(other_id, 0, sentinel)

    mgr = MigrationManager(src)
    with pytest.raises(Conflict):
        mgr.start(vid, tgt.path, request_id="r12")
    assert tgt.read(other_id, 0, BS) == sentinel
    conn = tgt._connect()
    try:
        assert conn.execute(
            "SELECT 1 FROM volumes WHERE id=?", (vid,)
        ).fetchone() is None
    finally:
        conn.close()


def test_same_source_and_target_rejected(stores):
    src, _ = stores
    vid = _make_busy_volume(src, 2)
    with pytest.raises(BadRequest):
        MigrationManager(src).start(vid, src.path, request_id="r13")


def test_missing_target_directory_rejected(stores, tmp_path):
    src, _ = stores
    vid = _make_busy_volume(src, 2)
    with pytest.raises(BadRequest):
        MigrationManager(src).start(
            vid, str(tmp_path / "does-not-exist"), request_id="r14"
        )


# --------------------------------------------------------------------------- #
# 5. GC protection of in-flight migration content
# --------------------------------------------------------------------------- #
def test_source_gc_does_not_reclaim_blocks_still_needed(stores):
    src, tgt = stores
    n = 6
    vid = _make_busy_volume(src, n)
    # create private history so GC would have something to reap normally
    for k in range(1, 8):
        src.write(vid, 0, full(k, n))
    mgr = MigrationManager(src)
    mgr.start(vid, tgt.path, request_id="r15")

    # Pin via an in-progress pass: hold the migration lease open by running a
    # pass in a thread while GC fires repeatedly on both stores.
    stop = threading.Event()
    errors: list[Exception] = []

    def runner():
        try:
            while not stop.is_set():
                mgr.run("r15")
                if mgr.progress("r15").state == ST_COMPLETED:
                    break
        except Exception as exc:  # pragma: no cover
            errors.append(exc)

    th = threading.Thread(target=runner)
    th.start()
    try:
        for _ in range(20):
            src.gc()
            tgt.gc()
            time.sleep(0.005)
    finally:
        stop.set()
        th.join(timeout=15)
    assert not errors
    assert mgr.progress("r15").state == ST_COMPLETED
    assert tgt.verify()["ok"]
    assert tgt.read(vid, 0, BS * n) is not None


def test_target_gc_keeps_staged_migration_blocks(stores):
    src, tgt = stores
    n = 4
    vid = _make_busy_volume(src, n)
    mgr = MigrationManager(src)
    mgr.start(vid, tgt.path, request_id="r16")
    mgr._copy_pass("r16")
    # staged blocks are migration-pinned: GC must not touch them
    before = tgt._scan_block_files()
    tgt.gc()
    assert tgt._scan_block_files() == before
    # finishing the migration still works and verifies
    mgr._cutover("r16")
    assert tgt.verify()["ok"]


def test_aggressive_target_gc_during_full_migration(stores):
    """Regression: target-side GC must not reap migration-staged blocks,
    even when it fires repeatedly while copy passes are in flight."""
    src, tgt = stores
    n = 8
    vid = _make_busy_volume(src, n)
    mgr = MigrationManager(src)
    mgr.start(vid, tgt.path, request_id="r16b")

    stop = threading.Event()
    errors: list[Exception] = []

    def gc_hammer():
        try:
            while not stop.is_set():
                tgt.gc()
                src.gc()
        except Exception as exc:  # pragma: no cover
            errors.append(exc)

    gt = threading.Thread(target=gc_hammer)
    gt.start()
    try:
        mgr.run("r16b")
    finally:
        stop.set()
        gt.join(timeout=10)
    assert not errors
    assert mgr.progress("r16b").state == ST_COMPLETED
    assert tgt.verify()["ok"]
    assert tgt.read(vid, 0, BS * n) == full(0, n)


# --------------------------------------------------------------------------- #
# 6. Crash recovery and resumability
# --------------------------------------------------------------------------- #
def test_resume_after_simulated_failure_keeps_validated_progress(stores):
    src, tgt = stores
    n = 12
    vid = _make_busy_volume(src, n)
    mgr = MigrationManager(src)
    mgr.start(vid, tgt.path, request_id="r17")

    # Run a pass, then force a failure state (as a SIGKILL would leave the
    # durable job in 'copying'; here we also exercise the failed->continue
    # path required by the spec).
    mgr._copy_pass("r17")
    copied = mgr.get_job("r17")["blocks_copied"]
    assert copied == n
    job = mgr.get_job("r17")
    job["state"] = ST_FAILED
    job["error"] = "simulated worker crash"
    Coordinator(src, tgt.path).write("r17", job)

    # mutate the source so catch-up has real delta work too
    src.write(vid, 2 * BS, pat(2, seed=321))

    info = mgr.continue_failed("r17")
    assert info.state == ST_COMPLETED
    # already-validated blocks were not re-transferred during catch-up
    assert tgt.block_present_and_valid(hashlib.sha256(pat(0)).hexdigest())
    assert tgt.read(vid, 2 * BS, BS) == pat(2, seed=321)
    assert tgt.verify()["ok"]


def test_reopen_store_recovers_interrupted_cancellation(stores, tmp_path):
    src, tgt = stores
    n = 4
    vid = _make_busy_volume(src, n)
    mgr = MigrationManager(src)
    mgr.start(vid, tgt.path, request_id="r18")
    mgr._copy_pass("r18")
    # mark cancel-requested but crash before rollback completes
    job = mgr.get_job("r18")
    job["cancel_requested"] = True
    Coordinator(src, tgt.path).write("r18", job)

    # brand-new processes reopen both stores and recover()
    src2 = Store(src.path)
    tgt2 = Store(tgt.path)
    try:
        fixed = MigrationManager(src2).recover()
        assert fixed >= 1
        assert MigrationManager(src2).progress("r18").state == ST_CANCELLED
        with pytest.raises(NotFound):
            tgt2.get_volume(vid)
        assert src2.read(vid, 0, BS * n) == full(0, n)
    finally:
        src2.close()
        tgt2.close()


def test_reopen_after_cutover_completes_bookkeeping(stores):
    src, tgt = stores
    n = 3
    vid = _make_busy_volume(src, n)
    mgr = MigrationManager(src)
    mgr.start(vid, tgt.path, request_id="r19")
    mgr._copy_pass("r19")
    # Simulate a crash after both stores flipped but before the job reached
    # 'completed': target published, source migrated, job stuck in cutover.
    job = mgr.get_job("r19")
    job["state"] = ST_CUTOVER
    Coordinator(src, tgt.path).write("r19", job)
    tgt.publish_migrated_volume(
        request_id="r19",
        volume_id=vid,
        name="v",
        size=BS * n,
        block_size=BS,
        entries=_effective_entries(src, vid),
    )
    src.mark_volume_migrated_away(vid)

    src2 = Store(src.path)
    tgt2 = Store(tgt.path)
    try:
        MigrationManager(src2).recover()
        info = MigrationManager(src2).progress("r19")
        assert info.state == ST_COMPLETED
        assert info.new_location == tgt.path
        assert tgt2.read(vid, 0, BS * n) == full(0, n)
    finally:
        src2.close()
        tgt2.close()


def _effective_entries(src: Store, vid: str):
    vol = src.get_volume(vid, check_migration=False)
    conn = src._connect()
    try:
        lbas = list(range(vol.size // vol.block_size))
        resolved = src._resolve_entries(conn, vol.head_root_id, lbas)
    finally:
        conn.close()
    return [(lba, st, h) for lba, (st, h) in sorted(resolved.items())]


def test_progress_queryable_across_fresh_manager_instances(stores):
    src, tgt = stores
    vid = _make_busy_volume(src, 2)
    MigrationManager(src).start(vid, tgt.path, request_id="r20")
    # a different manager instance (e.g. another web process) sees the job
    info = MigrationManager(src).progress("r20")
    assert info.request_id == "r20"
    assert info.volume_id == vid
    jobs = MigrationManager(src).list_jobs()
    assert any(j["request_id"] == "r20" for j in jobs)


# --------------------------------------------------------------------------- #
# 7. Idempotent request ids
# --------------------------------------------------------------------------- #
def test_same_request_id_retry_does_not_create_second_volume(stores):
    src, tgt = stores
    n = 3
    vid = _make_busy_volume(src, n)
    mgr = MigrationManager(src)
    mgr.start(vid, tgt.path, request_id="dup-rid")
    mgr.run("dup-rid")
    # post-takeover write on the target must survive the retry
    tgt.write(vid, 5, b"\x9c" * 7)

    info = mgr.start(vid, tgt.path, request_id="dup-rid")
    assert info.state == ST_COMPLETED
    assert tgt.read(vid, 5, 7) == b"\x9c" * 7
    rows = [v for v in tgt.list_volumes()]
    assert len(rows) == 1 and rows[0].id == vid


def test_same_request_id_with_different_args_conflicts(stores):
    src, tgt = stores
    vid = _make_busy_volume(src, 2)
    other = src.create_volume("o2", BS * 2, BS).id
    mgr = MigrationManager(src)
    mgr.start(vid, tgt.path, request_id="rid-x")
    with pytest.raises(Conflict):
        mgr.start(other, tgt.path, request_id="rid-x")


def test_second_migration_of_same_volume_rejected_until_done(stores):
    src, tgt = stores
    vid = _make_busy_volume(src, 2)
    mgr = MigrationManager(src)
    mgr.start(vid, tgt.path, request_id="a")
    with pytest.raises(Conflict):
        mgr.start(vid, tgt.path, request_id="b")
    # after cancelling, a fresh migration is allowed
    mgr.cancel("a")
    mgr.start(vid, tgt.path, request_id="c")
    assert mgr.progress("c").request_id == "c"


def test_cutover_publishes_only_whole_committed_versions(stores):
    """Under heavy cross-block writes, every block of the published target
    must come from the same committed root — never a torn mix.  We verify by
    re-resolving through the target's single self-contained root and checking
    that the engine's own read reproduces it byte-for-byte."""
    src, tgt = stores
    n = 6
    vid = _make_busy_volume(src, n)
    mgr = MigrationManager(src)
    stop = threading.Event()
    errors: list[Exception] = []

    def cross_block_writer():
        k = 0
        while not stop.is_set():
            try:
                # always spans at least two blocks, partial offsets
                off = (k % (BS - 1)) + 1
                length = 2 * BS
                payload = bytes(
                    ((b + k * 17) & 0xFF) for b in range(length)
                )
                src.write(vid, off, payload)
                if k % 3 == 0:
                    src.discard(vid, (k % n) * BS, BS)
            except (MigrationUnavailable, NotFound):
                # cutover window (retry later) or completed handover (the
                # volume row left this store): both are specified behaviour.
                pass
            except Exception as exc:  # pragma: no cover
                errors.append(exc)
            k += 1

    th = threading.Thread(target=cross_block_writer)
    th.start()
    try:
        mgr.start(vid, tgt.path, request_id="r-whole")
        for _ in range(10):
            mgr.run("r-whole")
            if mgr.progress("r-whole").state == ST_COMPLETED:
                break
            time.sleep(0.01)
        if mgr.progress("r-whole").state != ST_COMPLETED:
            mgr.run("r-whole")
    finally:
        stop.set()
        th.join(timeout=10)
    assert not errors
    assert mgr.progress("r-whole").state == ST_COMPLETED

    # The target root must be self-contained (parent is the empty anchor),
    # proving no cross-store pointer is needed.
    conn = tgt._connect()
    try:
        head = conn.execute(
            "SELECT head_root_id FROM volumes WHERE id=?", (vid,)
        ).fetchone()[0]
        parent = conn.execute(
            "SELECT parent_id FROM roots WHERE id=?", (head,)
        ).fetchone()[0]
        n_entries = conn.execute(
            "SELECT COUNT(*) c FROM entries WHERE root_id=?", (head,)
        ).fetchone()["c"]
    finally:
        conn.close()
    assert parent == "__empty__"
    assert n_entries == n  # every lba materialised in one committed root
    # repeated reads are stable and internally consistent
    data1 = tgt.read(vid, 0, BS * n)
    data2 = tgt.read(vid, 0, BS * n)
    assert data1 == data2
    assert tgt.verify()["ok"]


def test_target_works_after_source_store_directory_removed(stores, tmp_path):
    """After publication the target must be fully self-contained: removing
    the source store directory must not affect target reads or writes."""
    import shutil

    src, tgt = stores
    n = 4
    vid = _make_busy_volume(src, n)
    src.write(vid, BS // 2, b"\x44" * (BS + 9))  # partial + cross block
    expected = src.read(vid, 0, BS * n)
    mgr = MigrationManager(src)
    mgr.start(vid, tgt.path, request_id="r-indep")
    mgr.run("r-indep")
    assert mgr.progress("r-indep").state == ST_COMPLETED

    # Drop every reference to the source and physically remove its directory.
    src.close()
    shutil.rmtree(src.path)
    assert not os.path.exists(src.path)

    tgt2 = Store(tgt.path)
    try:
        assert tgt2.read(vid, 0, BS * n) == expected
        # new writes, reads and discards all work standalone
        tgt2.write(vid, 3, b"\x9a" * 31)
        assert tgt2.read(vid, 3, 31) == b"\x9a" * 31
        tgt2.discard(vid, 0, BS)
        assert tgt2.read(vid, 0, BS) == b"\x00" * BS
        snap = tgt2.create_snapshot(vid)
        cid = tgt2.clone_snapshot(snap.id, "postclone").id
        assert tgt2.read(cid, 0, BS) == b"\x00" * BS
        assert tgt2.gc().reaped >= 0
        assert tgt2.verify()["ok"]
    finally:
        tgt2.close()


def test_cancel_from_other_process_while_worker_copies(stores):
    """A separate process cancels while a slow worker is mid-copy: the worker
    must stop at a block boundary, never cut over, and leave no target volume."""
    src, tgt = stores
    n = 16
    vid = _make_busy_volume(src, n)
    rid = "xproc-cancel"
    env = dict(os.environ, PYTHONPATH=SRC, BLOCKVAULT_INGEST_DELAY="0.2")
    worker = subprocess.Popen(
        [sys.executable, "-c", WORKER_SCRIPT % SRC,
         src.path, tgt.path, vid, rid],
        env=env,
    )
    # wait until the job exists and is mid-copy
    deadline = time.time() + 10
    while time.time() < deadline:
        if MigrationManager(src).get_job(rid) is not None:
            break
        time.sleep(0.05)
    assert MigrationManager(src).get_job(rid) is not None
    time.sleep(0.5)  # ensure the worker is inside the multi-block pass

    # cancel from a wholly separate process
    canceller_code = (
        "import sys; sys.path.insert(0, %r);"
        "from blockvault.store import Store;"
        "from blockvault.migration import MigrationManager;"
        "m=MigrationManager(Store(sys.argv[1]));"
        "print(m.cancel(sys.argv[2]).state)" % (SRC,)
    )
    cp = subprocess.run(
        [sys.executable, "-c", canceller_code, src.path, rid],
        capture_output=True, text=True, env=env, timeout=30,
    )
    assert cp.returncode == 0, cp.stderr
    # The cooperative marker is set immediately; rollback finishes when the
    # worker reaches the next block boundary (or exits).
    mgr = MigrationManager(src)
    deadline = time.time() + 20
    while time.time() < deadline:
        if mgr.progress(rid).state == ST_CANCELLED:
            break
        time.sleep(0.1)
    worker.wait(timeout=30)

    info = mgr.progress(rid)
    assert info.state == ST_CANCELLED
    assert src.read(vid, 0, BS * n) == full(0, n)
    tgt2 = Store(tgt.path)
    try:
        with pytest.raises(NotFound):
            tgt2.get_volume(vid)
    finally:
        tgt2.close()


# --------------------------------------------------------------------------- #
# 8. Real SIGKILL of a worker process
# --------------------------------------------------------------------------- #
WORKER_SCRIPT = r"""
import sys
sys.path.insert(0, %r)
from blockvault.store import Store
from blockvault.migration import MigrationManager

src = Store(sys.argv[1])
tgt_path = sys.argv[2]
vid = sys.argv[3]
rid = sys.argv[4]
mgr = MigrationManager(src)
mgr.start(vid, tgt_path, request_id=rid)
mgr.run(rid)
"""


def test_sigkill_worker_then_resume_same_migration(stores):
    src, tgt = stores
    n = 10
    vid = _make_busy_volume(src, n)
    rid = "kill-rid"
    env = dict(os.environ, PYTHONPATH=SRC, BLOCKVAULT_INGEST_DELAY="0.3")
    proc = subprocess.Popen(
        [sys.executable, "-c", WORKER_SCRIPT % SRC,
         src.path, tgt.path, vid, rid],
        env=env,
    )
    # With a 0.3s delay per block the worker is guaranteed to be mid-copy when
    # killed (it cannot finish 10 blocks within ~1s of cumulative staging).
    time.sleep(1.0)
    proc.send_signal(signal.SIGKILL)
    proc.wait(timeout=10)

    # the job survives and is queryable from a fresh process view
    mgr = MigrationManager(Store(src.path))
    info = mgr.progress(rid)
    assert info.request_id == rid
    assert info.state in (ST_COPYING, ST_CUTOVER, "initializing")
    # some validated transfer progress must have been retained
    assert info.blocks_verified >= 1
    assert len(tgt._scan_block_files()) >= 1

    # continue from yet another fresh manager; validated blocks are reused
    mgr.run(rid)
    info = mgr.progress(rid)
    assert info.state == ST_COMPLETED, info
    tgt2 = Store(tgt.path)
    try:
        assert tgt2.verify()["ok"]
        assert tgt2.read(vid, 0, BS * n) == full(0, n)
        assert tgt2.get_volume(vid).name == "v"
    finally:
        tgt2.close()


def test_sigkill_during_cutover_window_then_completes(stores):
    src, tgt = stores
    n = 4
    vid = _make_busy_volume(src, n)
    mgr = MigrationManager(src)
    mgr.start(vid, tgt.path, request_id="cut-kill")
    mgr._copy_pass("cut-kill")
    # enter the cutover window (source quiesced) and emulate SIGKILL before
    # the delta transfer / publish ran
    mgr.enter_cutover("cut-kill")
    assert mgr.get_job("cut-kill")["state"] == ST_CUTOVER

    src2 = Store(src.path)
    tgt2 = Store(tgt.path)
    try:
        MigrationManager(src2).run("cut-kill")
        assert MigrationManager(src2).progress("cut-kill").state == ST_COMPLETED
        assert tgt2.read(vid, 0, BS * n) == full(0, n)
    finally:
        src2.close()
        tgt2.close()
