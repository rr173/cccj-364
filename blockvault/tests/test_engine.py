"""
Engine-level functional tests.

All payloads are small, independently-computed byte arrays (deterministic
patterns based on offset/lba) so expected content can be rebuilt from the
test parameters rather than stored as disk images.
"""
from __future__ import annotations

import os

import pytest

from blockvault.store import BadRequest, Conflict, NotFound, Store

BS = 128  # small block size so cross-block writes stay cheap to verify


def pattern(lba: int, block_size: int = BS, *, seed: int = 0) -> bytes:
    """Deterministic, non-zero, non-uniform block content."""
    return bytes(((i * 7 + lba * 13 + seed * 31) & 0xFF) for i in range(block_size))


def make_volume(store: Store, name: str = "v", blocks: int = 6) -> str:
    v = store.create_volume(name, size=BS * blocks, block_size=BS)
    return v.id


# --------------------------------------------------------------------------- #
# 1. Basic IO: zero reads, bounds, cross-block atomic writes
# --------------------------------------------------------------------------- #
def test_unwritten_region_reads_zero(store):
    vid = make_volume(store)
    assert store.read(vid, 0, BS * 6) == b"\x00" * BS * 6
    assert store.read(vid, BS * 3, BS) == b"\x00" * BS


def test_read_write_bounds_enforced(store):
    vid = make_volume(store, blocks=4)
    size = BS * 4
    with pytest.raises(BadRequest):
        store.read(vid, 0, size + 1)
    with pytest.raises(BadRequest):
        store.read(vid, size, 1)
    with pytest.raises(BadRequest):
        store.write(vid, size - 1, b"\x01\x02")
    # exact-end write is allowed
    store.write(vid, size - 2, b"\xab\xcd")
    assert store.read(vid, size - 2, 2) == b"\xab\xcd"
    # zero-length IO at EOF is valid
    assert store.read(vid, size, 0) == b""
    assert store.write(vid, size, b"") == 0


def test_cross_block_write_and_byte_offset_read(store):
    nblocks = 8
    vid = make_volume(store, blocks=nblocks)
    payload = bytes(range(256)) * 2  # 512 bytes, spans 4 blocks of 128
    offset = BS // 2  # starts mid-block
    store.write(vid, offset, payload)

    # Full independent reassembly check, byte by byte across every lba.
    vol_size = BS * nblocks
    whole = store.read(vid, 0, vol_size)
    expected = bytearray(vol_size)
    expected[offset:offset + len(payload)] = payload
    assert whole == bytes(expected)

    # Byte-granular random-ish offsets
    for off in (0, 1, BS - 1, BS, BS + 7, offset + 300, vol_size - 1):
        length = min(53, vol_size - off)
        assert store.read(vid, off, length) == bytes(expected[off:off + length])


def test_partial_overwrite_preserves_neighbours(store):
    vid = make_volume(store, blocks=3)
    store.write(vid, 0, pattern(0) + pattern(1) + pattern(2))
    # overwrite 16 bytes in the middle of block 1
    store.write(vid, BS + 40, b"\xee" * 16)
    blk1 = store.read(vid, BS, BS)
    exp = bytearray(pattern(1))
    exp[40:56] = b"\xee" * 16
    assert blk1 == bytes(exp)
    assert store.read(vid, 0, BS) == pattern(0)
    assert store.read(vid, 2 * BS, BS) == pattern(2)


def test_writing_all_zero_block_stores_no_file(store):
    vid = make_volume(store, blocks=2)
    store.write(vid, BS, b"\x00" * BS)
    assert store.stats()["block_files"] == 0
    assert store.read(vid, BS, BS) == b"\x00" * BS


# --------------------------------------------------------------------------- #
# 2. Snapshot semantics: point-in-time, whole-write visibility
# --------------------------------------------------------------------------- #
def test_snapshot_is_point_in_time(store):
    vid = make_volume(store)
    store.write(vid, 0, pattern(0) + pattern(1))
    snap = store.create_snapshot(vid)
    store.write(vid, 0, pattern(0, seed=9) + pattern(1, seed=9))

    # current volume changed; snapshot content frozen
    assert store.read(vid, 0, 2 * BS) == pattern(0, seed=9) + pattern(1, seed=9)

    clone = store.clone_snapshot(snap.id, "clone")
    assert store.read(clone.id, 0, 2 * BS) == pattern(0) + pattern(1)
    assert store.read(clone.id, 2 * BS, BS) == b"\x00" * BS


def test_snapshot_never_sees_half_write(store):
    """Concurrent snapshot/write: snapshot content must match one whole
    pre- or post-write state, never a torn mix."""
    import threading

    nblocks = 8
    vid = make_volume(store, blocks=nblocks)
    stop = threading.Event()
    errors = []

    def writer():
        i = 0
        while not stop.is_set():
            payload = b"".join(pattern(lba, seed=i) for lba in range(nblocks))
            try:
                store.write(vid, 0, payload)
            except Exception as exc:  # pragma: no cover
                errors.append(exc)
            i += 1

    t = threading.Thread(target=writer)
    t.start()
    try:
        zero_block = b"\x00" * BS
        # pattern(lba, seed=i)[0] = (lba*13 + i*31) & 0xff, so the seed of a
        # pattern block can be inverted directly. A torn snapshot would yield
        # blocks whose inverted seeds disagree, or a block that is not a
        # well-formed pattern block at all.
        for k in range(150):
            snap = store.create_snapshot(vid)
            clone = store.clone_snapshot(snap.id, f"c-{k}-{os.urandom(3).hex()}")
            data = store.read(clone.id, 0, BS * nblocks)
            if data == zero_block * nblocks:
                store.delete_volume(clone.id)
                continue  # empty state before the first write
            seeds = set()
            for lba in range(nblocks):
                blk = data[lba * BS:(lba + 1) * BS]
                inv = ((blk[0] - lba * 13) * pow(31, -1, 256)) % 256
                assert blk == pattern(lba, seed=inv), (
                    f"torn/unrecognised block at lba {lba}"
                )
                seeds.add(inv)
            assert len(seeds) == 1, (
                f"snapshot mixed blocks from different writes: {seeds}"
            )
            store.delete_volume(clone.id)
    finally:
        stop.set()
        t.join()
    assert not errors


# --------------------------------------------------------------------------- #
# 3. Clone independence and sibling isolation
# --------------------------------------------------------------------------- #
def test_clone_does_not_copy_payload(store):
    vid = make_volume(store)
    store.write(vid, 0, pattern(0) + pattern(1))
    files_before = store.stats()["block_files"]
    snap = store.create_snapshot(vid)
    clone = store.clone_snapshot(snap.id, "clone")
    assert store.stats()["block_files"] == files_before  # no payload copied
    assert store.read(clone.id, 0, 2 * BS) == pattern(0) + pattern(1)


def test_sibling_clones_and_parent_isolated(store):
    vid = make_volume(store, blocks=4)
    base = pattern(0) + pattern(1) + pattern(2) + pattern(3)
    store.write(vid, 0, base)
    snap = store.create_snapshot(vid)
    c1 = store.clone_snapshot(snap.id, "c1")
    c2 = store.clone_snapshot(snap.id, "c2")

    store.write(vid, 0, pattern(0, seed=1) * 4)
    store.write(c1.id, BS, pattern(1, seed=2))
    store.write(c2.id, 2 * BS, b"\x99" * BS)

    expected_base = bytearray(base)
    assert store.read(c1.id, 0, 4 * BS) == bytes(
        expected_base[:BS] + pattern(1, seed=2) + pattern(2) + pattern(3)
    )
    exp_c2 = bytearray(base)
    exp_c2[2 * BS:3 * BS] = b"\x99" * BS
    assert store.read(c2.id, 0, 4 * BS) == bytes(exp_c2)
    assert store.read(vid, 0, 4 * BS) == pattern(0, seed=1) * 4
    # original shared blocks remain on disk despite divergent writes
    assert store.verify()["ok"]


def test_discard_masks_parent_data(store):
    vid = make_volume(store, blocks=4)
    store.write(vid, 0, pattern(0) + pattern(1) + pattern(2) + pattern(3))
    snap = store.create_snapshot(vid)
    clone = store.clone_snapshot(snap.id, "clone")

    # discard blocks 1..2 (aligned, whole blocks)
    store.discard(clone.id, BS, 2 * BS)
    data = store.read(clone.id, 0, 4 * BS)
    assert data[:BS] == pattern(0)
    assert data[BS:3 * BS] == b"\x00" * (2 * BS)
    assert data[3 * BS:] == pattern(3)

    # parent data must NOT reappear after GC reclaims nothing visible;
    # then force GC and check again (tombstone masks the chain)
    store.gc()
    data = store.read(clone.id, 0, 4 * BS)
    assert data[BS:3 * BS] == b"\x00" * (2 * BS)
    assert data[3 * BS:] == pattern(3)

    with pytest.raises(BadRequest):
        store.discard(clone.id, BS + 1, BS)  # misaligned


def test_discard_then_write(store):
    vid = make_volume(store, blocks=2)
    store.write(vid, 0, pattern(0) + pattern(1))
    store.discard(vid, 0, BS)
    assert store.read(vid, 0, BS) == b"\x00" * BS
    store.write(vid, 10, b"\x01\x02\x03")
    blk = store.read(vid, 0, BS)
    assert blk[:10] == b"\x00" * 10
    assert blk[10:13] == b"\x01\x02\x03"
    assert blk[13:] == b"\x00" * (BS - 13)


# --------------------------------------------------------------------------- #
# 4. Deletion: volume / snapshot removal while clones survive
# --------------------------------------------------------------------------- #
def test_delete_parent_volume_keeps_clone(store):
    vid = make_volume(store, blocks=3)
    store.write(vid, 0, pattern(0) + pattern(1) + pattern(2))
    snap = store.create_snapshot(vid)
    clone = store.clone_snapshot(snap.id, "clone")
    expected = store.read(clone.id, 0, 3 * BS)

    store.delete_volume(vid)
    with pytest.raises(NotFound):
        store.read(vid, 0, 1)
    with pytest.raises(NotFound):
        store.get_volume(vid)
    # clone untouched
    assert store.read(clone.id, 0, 3 * BS) == expected
    store.write(clone.id, 0, b"\x55" * 10)
    assert store.read(clone.id, 0, 10) == b"\x55" * 10
    store.gc()
    assert store.read(clone.id, 10, 3 * BS - 10) == expected[10:]
    assert store.verify()["ok"]


def test_delete_snapshot_keeps_clones_and_reclaims_garbage(store):
    vid = make_volume(store, blocks=2)
    store.write(vid, 0, pattern(0) + pattern(1))
    snap1 = store.create_snapshot(vid)
    c1 = store.clone_snapshot(snap1.id, "c1")
    # second write + snapshot holding unique data, then move the volume on
    store.write(vid, 0, pattern(0, seed=5) + pattern(1, seed=5))
    snap2 = store.create_snapshot(vid)
    unique_hashes = hashlib_of(store, vid)
    assert len(unique_hashes) == 2
    # overwrite back so seed=5 blocks are referenced only by snap2
    store.write(vid, 0, pattern(0, seed=7) + pattern(1, seed=7))
    store.delete_snapshot(snap2.id)
    with pytest.raises(NotFound):
        store.get_snapshot(snap2.id)
    with pytest.raises(NotFound):
        store.clone_snapshot(snap2.id, "x")

    report = store.gc()
    # the blocks unique to snap2 must be physically released
    assert report.reaped >= 2
    for h in unique_hashes:
        assert not os.path.exists(store.block_path(h))
    # c1 still reads its frozen content
    assert store.read(c1.id, 0, 2 * BS) == pattern(0) + pattern(1)
    assert store.verify()["ok"]


def hashlib_of(store: Store, vid: str) -> list[str]:
    """Return hashes currently referenced only by the volume's newest root."""
    import hashlib
    import sqlite3

    conn = sqlite3.connect(store.db_path)
    head = conn.execute(
        "SELECT head_root_id FROM volumes WHERE id=?", (vid,)
    ).fetchone()[0]
    rows = conn.execute(
        "SELECT hash FROM entries WHERE root_id=? AND state='data'", (head,)
    ).fetchall()
    conn.close()
    return [r[0] for r in rows]


def test_deleted_volume_name_can_be_reused(store):
    vid = make_volume(store, name="samename")
    store.delete_volume(vid)
    v2 = store.create_volume("samename", BS, BS)
    assert v2.id != vid
    assert store.read(v2.id, 0, BS) == b"\x00" * BS


def test_duplicate_volume_name_conflict(store):
    make_volume(store, name="dup")
    with pytest.raises(Conflict):
        store.create_volume("dup", BS, BS)


# --------------------------------------------------------------------------- #
# 5. GC: real reclamation, pin protection under concurrent readers
# --------------------------------------------------------------------------- #
def test_gc_reclaims_unreferenced_files_and_keeps_live(store):
    vid = make_volume(store, blocks=3)
    store.write(vid, 0, pattern(0) + pattern(1) + pattern(2))
    hashes = set(store._scan_block_files())
    assert len(hashes) == 3
    store.discard(vid, 0, 3 * BS)  # all blocks now unreachable from head
    report = store.gc()
    assert report.reaped == 3
    assert store._scan_block_files() == set()
    assert store.read(vid, 0, 3 * BS) == b"\x00" * 3 * BS


def test_gc_concurrent_with_readers(store):
    """Readers that have started must finish correctly while writes and GC
    run concurrently: every read must equal one of the valid whole states
    (initial state or the state after some complete churn write)."""
    import threading

    vid = make_volume(store, blocks=4)
    store.write(vid, 0, b"".join(pattern(i) for i in range(4)))
    initial = store.read(vid, 0, 4 * BS)
    inv31 = pow(31, -1, 256)

    def is_valid_state(data: bytes) -> bool:
        # lbas 0,2,3 are immutable once written; lba1 is either its initial
        # pattern or pattern(1, seed=i) for some whole-write transaction i.
        if data[:BS] != pattern(0):
            return False
        if data[2 * BS:] != pattern(2) + pattern(3):
            return False
        blk1 = data[BS:2 * BS]
        if blk1 == initial[BS:2 * BS]:
            return True
        seed = ((blk1[0] - 1 * 13) * inv31) % 256
        return blk1 == pattern(1, seed=seed)

    errors = []
    stop = threading.Event()

    def reader():
        try:
            while not stop.is_set():
                data = store.read(vid, 0, 4 * BS)
                assert is_valid_state(data)
        except Exception as exc:  # pragma: no cover
            errors.append(exc)

    def churner():
        i = 0
        try:
            while not stop.is_set():
                store.write(vid, BS, pattern(1, seed=i))
                store.gc()
                i += 1
        except Exception as exc:  # pragma: no cover
            errors.append(exc)

    threads = [threading.Thread(target=reader) for _ in range(3)]
    threads.append(threading.Thread(target=churner))
    for t in threads:
        t.start()
    stop.wait(2.0)
    stop.set()
    for t in threads:
        t.join(timeout=10)
    assert not errors
    assert store.verify()["ok"]
    assert [n for n in os.listdir(store.tmp_dir) if os.path.isfile(os.path.join(store.tmp_dir, n))] == []
    assert os.listdir(store.trash_dir) == []


def test_gc_does_not_require_deleting_clones_first(store):
    vid = make_volume(store, blocks=2)
    store.write(vid, 0, pattern(0) + pattern(1))
    snap = store.create_snapshot(vid)
    clone = store.clone_snapshot(snap.id, "c")
    store.delete_snapshot(snap.id)   # parent snapshot gone...
    store.delete_volume(vid)         # ...and parent volume gone
    report = store.gc()
    # clone's chain keeps exactly its two payload blocks alive
    assert len(store._scan_block_files()) == 2
    assert store.read(clone.id, 0, 2 * BS) == pattern(0) + pattern(1)
    assert store.verify()["ok"]


def test_startup_reconcile_clears_staging_and_trash(tmp_path):
    s1 = Store(str(tmp_path / "s"))
    vid = s1.create_volume("v", BS * 2, BS).id
    s1.write(vid, 0, pattern(0) + pattern(1))
    # simulate crash leftovers
    open(os.path.join(s1.tmp_dir, "deadwriter-0-" + "a" * 64 + "-junk"), "wb").write(b"x")
    open(os.path.join(s1.trash_dir, "deadblock"), "wb").write(b"y")
    s2 = Store(str(tmp_path / "s"))  # reopening runs reconcile()
    assert [n for n in os.listdir(s2.tmp_dir) if os.path.isfile(os.path.join(s2.tmp_dir, n))] == []
    assert os.listdir(s2.trash_dir) == []
    assert s2.read(vid, 0, 2 * BS) == pattern(0) + pattern(1)


# --------------------------------------------------------------------------- #
# 6. Cross-block atomicity and concurrent-writer serialisation
# --------------------------------------------------------------------------- #
def test_cross_block_write_is_atomic_via_snapshot(store):
    """Every snapshot of a volume under multi-block writes must contain only
    whole transactions, verified by reconstructing each block's seed."""
    import threading

    nblocks = 6
    vid = make_volume(store, blocks=nblocks)
    stop = threading.Event()
    errors = []

    def writer():
        i = 0
        while not stop.is_set():
            # one transaction rewrites ALL blocks with a single seed
            payload = b"".join(pattern(lba, seed=i) for lba in range(nblocks))
            try:
                store.write(vid, 0, payload)
            except Exception as exc:  # pragma: no cover
                errors.append(exc)
            i += 1

    t = threading.Thread(target=writer)
    t.start()
    inv31 = pow(31, -1, 256)
    try:
        for _ in range(120):
            snap = store.create_snapshot(vid)
            data = store.read(
                store.clone_snapshot(snap.id, f"a-{os.urandom(3).hex()}").id,
                0,
                BS * nblocks,
            )
            if data == b"\x00" * BS * nblocks:
                continue
            seeds = set()
            for lba in range(nblocks):
                blk = data[lba * BS:(lba + 1) * BS]
                seed = ((blk[0] - lba * 13) * inv31) % 256
                assert blk == pattern(lba, seed=seed)
                seeds.add(seed)
            assert len(seeds) == 1  # one seed => one whole transaction
    finally:
        stop.set()
        t.join()
    assert not errors


def test_concurrent_writers_serialise_and_all_commit(store):
    """Multiple threads writing the same volume: every committed write is
    visible and the final state is internally consistent (no torn blocks)."""
    import threading

    nblocks = 5
    vid = make_volume(store, blocks=nblocks)
    nwriters = 4
    per_writer = 25
    committed = []
    lock = threading.Lock()

    def writer(wid: int):
        for k in range(per_writer):
            seed = wid * 1000 + k
            payload = b"".join(pattern(lba, seed=seed) for lba in range(nblocks))
            store.write(vid, 0, payload)
            with lock:
                committed.append(seed)

    threads = [threading.Thread(target=writer, args=(w,)) for w in range(nwriters)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert len(committed) == nwriters * per_writer
    data = store.read(vid, 0, BS * nblocks)
    # final state must be exactly one writer's complete transaction
    inv31 = pow(31, -1, 256)
    seeds = set()
    for lba in range(nblocks):
        blk = data[lba * BS:(lba + 1) * BS]
        seed = ((blk[0] - lba * 13) * inv31) % 256
        assert blk == pattern(lba, seed=seed)
        seeds.add(seed)
    assert len(seeds) == 1
    store.gc()
    assert store.verify()["ok"]


def test_partial_write_failure_rolls_back_entire_transaction(store, monkeypatch):
    """If staging a later block fails, earlier staged blocks must not produce
    a partially visible write."""
    vid = make_volume(store, blocks=4)
    store.write(vid, 0, b"".join(pattern(i) for i in range(4)))
    original_rename = os.rename
    calls = {"n": 0}

    def flaky_rename(src, dst):
        # fail on the 3rd staging rename within one write -> whole tx aborts
        if os.path.dirname(src).endswith("tmp"):
            calls["n"] += 1
            if calls["n"] == 3:
                raise OSError("simulated staging failure")
        return original_rename(src, dst)

    monkeypatch.setattr(os, "rename", flaky_rename)
    with pytest.raises(OSError):
        store.write(vid, 0, b"".join(pattern(i, seed=42) for i in range(4)))
    monkeypatch.undo()

    # volume content unchanged and still fully consistent after the abort
    assert store.read(vid, 0, 4 * BS) == b"".join(pattern(i) for i in range(4))
    store.gc()
    assert store.verify()["ok"]
    # staged garbage from the aborted transaction is reclaimed
    assert [n for n in os.listdir(store.tmp_dir) if os.path.isfile(os.path.join(store.tmp_dir, n))] == []
