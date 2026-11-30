"""
Focused tests for the root-DAG compaction inside GC and for larger,
runtime-generated data.  These exercise the trickiest retention logic:
private version history must be reclaimable while every retained root keeps
byte-identical read semantics.
"""
from __future__ import annotations

import os

from blockvault.store import Store

BS = 256


def pat(lba: int, *, seed: int = 0) -> bytes:
    tag = seed.to_bytes(4, "little")
    base = bytes(((i * 7 + lba * 13 + seed * 31) & 0xFF) for i in range(BS))
    return tag + base[4:]


def full(seed: int, nblocks: int) -> bytes:
    return b"".join(pat(lba, seed=seed) for lba in range(nblocks))


def _new_store(tmp_path) -> Store:
    return Store(str(tmp_path / "store"))


def test_compaction_preserves_reads_with_long_private_history(tmp_path):
    s = _new_store(tmp_path)
    n = 6
    vid = s.create_volume("v", BS * n, BS).id
    s.write(vid, 0, full(0, n))
    snap = s.create_snapshot(vid)  # anchor at seed 0
    # Many private versions after the anchor; each changes one lba.
    for i in range(1, 25):
        s.write(vid, BS * (i % n), pat(i % n, seed=i))

    expected = s.read(vid, 0, BS * n)
    # Repeated GC must compact private roots but never change visible data.
    for _ in range(5):
        s.gc()
        assert s.read(vid, 0, BS * n) == expected
        assert s.verify()["ok"]

    # The frozen snapshot/clone must still be exactly seed 0.
    cid = s.clone_snapshot(snap.id, "c").id
    assert s.read(cid, 0, BS * n) == full(0, n)
    s.gc()
    assert s.read(cid, 0, BS * n) == full(0, n)
    assert s.verify()["ok"]


def test_private_history_blocks_are_actually_reclaimed(tmp_path):
    s = _new_store(tmp_path)
    n = 4
    vid = s.create_volume("v", BS * n, BS).id
    s.write(vid, 0, full(0, n))
    snap = s.create_snapshot(vid)
    cid = s.clone_snapshot(snap.id, "c").id
    # Produce distinct content only reachable from private head history.
    for i in range(1, 10):
        s.write(vid, 0, full(i, n))
    files_before = len(s._scan_block_files())
    report = s.gc()
    files_after = len(s._scan_block_files())
    # Private seed blocks (seeds 1..8) are no longer needed by the head,
    # which only needs the latest seed-9 content plus its own folded entries.
    assert files_after < files_before
    assert report.reaped > 0
    # Head still reads latest, clone still reads seed 0.
    assert s.read(vid, 0, BS * n) == full(9, n)
    assert s.read(cid, 0, BS * n) == full(0, n)
    assert s.verify()["ok"]


def test_diamond_clone_sharing_and_independent_gc(tmp_path):
    """Two clones of one snapshot share payload; deleting one must not
    affect the other, and GC must keep shared blocks while either lives."""
    s = _new_store(tmp_path)
    n = 3
    vid = s.create_volume("v", BS * n, BS).id
    s.write(vid, 0, full(0, n))
    snap = s.create_snapshot(vid)
    c1 = s.clone_snapshot(snap.id, "c1").id
    c2 = s.clone_snapshot(snap.id, "c2").id
    base = full(0, n)

    # diverge both clones and the origin
    s.write(c1, 0, pat(0, seed=100))
    s.write(c2, BS, pat(1, seed=200))
    s.delete_volume(vid)
    s.delete_snapshot(snap.id)
    s.gc()

    assert s.read(c1, 0, BS * n) == pat(0, seed=100) + pat(1) + pat(2)
    assert s.read(c2, 0, BS * n) == pat(0) + pat(1, seed=200) + pat(2)
    assert s.verify()["ok"]

    # deleting c1 leaves c2 fully intact; shared seed-0 blocks survive
    s.delete_volume(c1)
    s.gc()
    assert s.read(c2, 0, BS * n) == pat(0) + pat(1, seed=200) + pat(2)
    assert base[2 * BS:] == s.read(c2, 2 * BS, BS)
    assert s.verify()["ok"]


def test_large_volume_runtime_generated(tmp_path):
    """Larger data generated at runtime: 256 blocks, scattered cross-block
    writes, snapshot, clone, discard and a full independent byte check."""
    s = _new_store(tmp_path)
    nblocks = 256
    vol_size = BS * nblocks
    vid = s.create_volume("big", vol_size, BS).id
    model = bytearray(vol_size)

    # scatter cross-block writes at varied offsets
    written_regions = []
    for k in range(40):
        lba = (k * 7) % (nblocks - 2)
        off = lba * BS + (k % 5) * 11
        length = BS + 97  # always crosses a block boundary
        end = min(off + length, vol_size)
        payload = bytes(((b + k * 17) & 0xFF) for b in range(end - off))
        s.write(vid, off, payload)
        model[off:end] = payload
        written_regions.append((off, end))

    assert s.read(vid, 0, vol_size) == bytes(model)

    snap = s.create_snapshot(vid)
    cid = s.clone_snapshot(snap.id, "bigclone").id
    # clone is byte-identical without payload copy
    assert s.read(cid, 0, vol_size) == bytes(model)

    # discard half the blocks on the clone; zeros must mask parent content
    s.discard(cid, 0, (nblocks // 2) * BS)
    clone_data = s.read(cid, 0, vol_size)
    assert clone_data[: (nblocks // 2) * BS] == b"\x00" * ((nblocks // 2) * BS)
    assert clone_data[(nblocks // 2) * BS:] == bytes(
        model[(nblocks // 2) * BS:]
    )
    # origin untouched
    assert s.read(vid, 0, vol_size) == bytes(model)

    s.gc()
    assert s.verify()["ok"]
    assert s.read(cid, 0, vol_size) == clone_data
    assert s.read(vid, 0, vol_size) == bytes(model)


def test_io_and_snapshots_continue_during_aggressive_gc(tmp_path):
    """While GC runs continuously in background threads, regular writes,
    reads, snapshots and clones must all keep succeeding with correct data."""
    import threading

    s = _new_store(tmp_path)
    n = 5
    vid = s.create_volume("busy", BS * n, BS).id
    stop = threading.Event()
    errors = []

    def gc_loop():
        try:
            while not stop.is_set():
                s.gc()
        except Exception as exc:  # pragma: no cover
            errors.append(("gc", exc))

    def io_loop():
        try:
            i = 0
            while not stop.is_set():
                s.write(vid, BS * (i % n), pat(i % n, seed=i))
                data = s.read(vid, 0, BS * n)
                assert len(data) == BS * n
                snap = s.create_snapshot(vid)
                cid = s.clone_snapshot(snap.id, f"c-{i}-{threading.get_ident()}").id
                # clone must equal the snapshot taken at this instant
                assert s.read(cid, 0, BS * n) == data
                s.delete_volume(cid)
                i += 1
        except Exception as exc:  # pragma: no cover
            errors.append(("io", exc))

    threads = [threading.Thread(target=gc_loop) for _ in range(2)]
    threads.append(threading.Thread(target=io_loop))
    for t in threads:
        t.start()
    stop.wait(2.5)
    stop.set()
    for t in threads:
        t.join(timeout=15)
    assert not errors
    assert s.verify()["ok"]
    s.gc()
    assert s.verify()["ok"]


def test_inflight_read_completes_when_volume_deleted_concurrently(tmp_path):
    """A read that has started must finish even if the volume is deleted and
    GC runs at the same moment; new reads afterwards are rejected."""
    import threading

    s = _new_store(tmp_path)
    n = 4
    vid = s.create_volume("doomed", BS * n, BS).id
    payload = full(0, n)
    s.write(vid, 0, payload)

    errors = []
    stop = threading.Event()

    def reader():
        try:
            while not stop.is_set():
                # Hold the shared barrier for the whole read internally;
                # a read already inside must return the full payload.
                assert s.read(vid, 0, BS * n) == payload
        except Exception as exc:
            # NotFound only acceptable once deletion has been observed by a
            # subsequent call; a torn/partial read is never acceptable.
            name = type(exc).__name__
            if name not in ("NotFound",):
                errors.append(exc)

    def killer():
        try:
            # interleave reads, deletions cannot happen twice, so churn GC
            # + many reads first, then delete once under pressure.
            for _ in range(50):
                s.gc()
            s.delete_volume(vid)
            s.gc()
        except Exception as exc:  # pragma: no cover
            errors.append(exc)

    rt = threading.Thread(target=reader)
    kt = threading.Thread(target=killer)
    rt.start()
    kt.start()
    kt.join(timeout=15)
    stop.set()
    rt.join(timeout=15)
    assert not errors
    # after deletion, new requests are rejected and data is physically GC-able
    from blockvault.store import NotFound
    import pytest
    with pytest.raises(NotFound):
        s.read(vid, 0, 1)
    s.gc()
    assert s.verify()["ok"]
