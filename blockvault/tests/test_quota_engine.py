"""
Engine-level tests for per-directory project quotas and the billing ledger.

The billing rule under test: a project is charged for the distinct non-zero
content blocks that the active volume heads and still-usable ordinary
snapshots in this store directory can currently read.  The same block counts
once per project even when a volume, its snapshot and a clone all expose it,
and counts independently in different projects/directories.  Zero-masked
blocks, private history, recovery-point anchors, migration staging and
in-flight pins are never billed.

All payloads are small deterministic byte arrays generated at runtime.
"""
from __future__ import annotations

import os

import pytest

from blockvault.store import (
    BadRequest,
    Conflict,
    DEFAULT_PROJECT,
    NotFound,
    QuotaExceeded,
    QuotaUnavailable,
    Store,
)

BS = 128


def pat(lba: int, seed: int = 0) -> bytes:
    tag = seed.to_bytes(4, "little")
    base = bytes(((i * 7 + lba * 13 + seed * 31) & 0xFF) for i in range(BS))
    return tag + base[4:]


def full(seed: int, n: int) -> bytes:
    return b"".join(pat(lba, seed) for lba in range(n))


# --------------------------------------------------------------------------- #
# Project configuration
# --------------------------------------------------------------------------- #
def test_default_project_exists_unlimited_and_backfills(store):
    info = store.get_project(DEFAULT_PROJECT)
    assert info["name"] == DEFAULT_PROJECT
    assert info["quota_bytes"] is None
    assert info["used_bytes"] == 0
    # pre-existing-style volume (no project) lands in the default project
    vid = store.create_volume("v", BS * 2, BS).id
    assert store.get_volume(vid).project == DEFAULT_PROJECT
    store.write(vid, 0, pat(0))
    assert store.get_project(DEFAULT_PROJECT)["used_bytes"] == BS


def test_set_limit_creates_project_and_rejects_bad_values(store):
    store.set_project_limit("alpha", 4 * BS)
    assert store.get_project("alpha")["quota_bytes"] == 4 * BS
    # idempotent update and unlimited reset
    store.set_project_limit("alpha", 8 * BS)
    assert store.get_project("alpha")["quota_bytes"] == 8 * BS
    store.set_project_limit("alpha", None)
    assert store.get_project("alpha")["quota_bytes"] is None
    with pytest.raises(BadRequest):
        store.set_project_limit("bad name", 10)
    with pytest.raises(BadRequest):
        store.set_project_limit("beta", -1)
    # unknown project query -> 404
    with pytest.raises(NotFound):
        store.get_project("ghost")


def test_limit_cannot_go_below_current_usage(store):
    store.set_project_limit("alpha", 4 * BS)
    vid = store.create_volume("v", BS * 4, BS, project="alpha").id
    store.write(vid, 0, pat(0) + pat(1))  # 2 blocks
    with pytest.raises(Conflict):
        store.set_project_limit("alpha", BS)  # below 2*BS usage
    # the failed update leaves the old limit in place
    assert store.get_project("alpha")["quota_bytes"] == 4 * BS
    # equal to usage is allowed
    store.set_project_limit("alpha", 2 * BS)
    assert store.get_project("alpha")["quota_bytes"] == 2 * BS


def test_volume_requires_configured_project(store):
    with pytest.raises(BadRequest):
        store.create_volume("v", BS, BS, project="unconfigured")
    store.set_project_limit("alpha", None)
    vid = store.create_volume("v", BS, BS, project="alpha").id
    assert store.get_volume(vid).project == "alpha"


# --------------------------------------------------------------------------- #
# Write quota: net effect, all-or-nothing, dedup and zero growth
# --------------------------------------------------------------------------- #
def test_write_over_limit_is_rejected_whole_and_billing_unchanged(store):
    store.set_project_limit("alpha", 2 * BS)
    vid = store.create_volume("v", BS * 4, BS, project="alpha").id
    store.write(vid, 0, pat(0) + pat(1))
    assert store.get_project("alpha")["used_bytes"] == 2 * BS

    # A multi-block write that would add one distinct block is fully rejected.
    before = store.read(vid, 0, 2 * BS)
    with pytest.raises(QuotaExceeded):
        store.write(vid, 2 * BS, pat(2))
    # bytes unchanged ...
    assert store.read(vid, 0, 2 * BS) == before
    assert store.read(vid, 2 * BS, BS) == b"\x00" * BS
    # ... and billing unchanged.
    assert store.get_project("alpha")["used_bytes"] == 2 * BS
    assert store.verify_project_ledger()["ok"]


def test_at_limit_net_zero_and_shrinking_writes_still_allowed(store):
    store.set_project_limit("alpha", 2 * BS)
    vid = store.create_volume("v", BS * 4, BS, project="alpha").id
    store.write(vid, 0, pat(0) + pat(1))

    # replace one billed block with different content: old drops, new adds
    store.write(vid, 0, pat(0, seed=9))
    assert store.get_project("alpha")["used_bytes"] == 2 * BS

    # write already-billed content into a new lba: dedup, zero byte growth
    store.write(vid, 2 * BS, pat(0, seed=9))
    assert store.get_project("alpha")["used_bytes"] == 2 * BS

    # write an all-zero block: frees the lba, usage can only drop
    store.write(vid, BS, b"\x00" * BS)
    assert store.get_project("alpha")["used_bytes"] == 1 * BS
    # discard at/over the limit is always admitted (it only frees).  The
    # remaining block (pat(0,seed9)) is still readable at lba 2, so dropping
    # lba 0 keeps it billed; removing the last readable lba frees it.
    store.discard(vid, 0, BS)
    assert store.get_project("alpha")["used_bytes"] == 1 * BS
    store.discard(vid, 2 * BS, BS)
    assert store.get_project("alpha")["used_bytes"] == 0


def test_same_content_shared_across_lbas_counted_once(store):
    store.set_project_limit("alpha", BS)  # only ONE block fits
    vid = store.create_volume("v", BS * 4, BS, project="alpha").id
    # the same content hash written at four lbas must stay within a 1-block quota
    for lba in range(4):
        store.write(vid, lba * BS, pat(7))
    assert store.get_project("alpha")["used_bytes"] == BS
    # a genuinely different block cannot fit
    with pytest.raises(QuotaExceeded):
        store.write(vid, 0, pat(8))


# --------------------------------------------------------------------------- #
# Snapshots and clones: inheritance and shared billing
# --------------------------------------------------------------------------- #
def test_snapshot_and_clone_inherit_project_and_add_no_bytes(store):
    store.set_project_limit("alpha", 3 * BS)
    vid = store.create_volume("v", BS * 3, BS, project="alpha").id
    store.write(vid, 0, pat(0) + pat(1))
    snap = store.create_snapshot(vid)
    assert snap.project == "alpha"
    # snapshot references the same blocks: no byte growth
    assert store.get_project("alpha")["used_bytes"] == 2 * BS

    clone = store.clone_snapshot(snap.id, "c")
    assert clone.project == "alpha"
    assert store.get_project("alpha")["used_bytes"] == 2 * BS

    # diverge the clone with a brand-new block: grows by exactly one block
    store.write(clone.id, 2 * BS, pat(2))
    assert store.get_project("alpha")["used_bytes"] == 3 * BS
    with pytest.raises(QuotaExceeded):
        store.write(clone.id, 0, pat(3))  # no headroom left


def test_snapshot_keeps_billing_after_volume_deleted_or_moved_content(store):
    store.set_project_limit("alpha", 4 * BS)
    vid = store.create_volume("v", BS * 2, BS, project="alpha").id
    store.write(vid, 0, pat(0) + pat(1))
    snap = store.create_snapshot(vid)
    # overwrite the live head so its old content survives only in the snapshot
    store.write(vid, 0, pat(0, seed=5) + pat(1, seed=5))
    used_before = store.get_project("alpha")["used_bytes"]
    assert used_before == 4 * BS  # old 2 + new 2 distinct blocks

    # delete the volume: snapshot remains usable and keeps its blocks billed
    store.delete_volume(vid)
    assert store.get_snapshot(snap.id).project == "alpha"
    assert store.get_project("alpha")["used_bytes"] == 2 * BS

    # a clone from the surviving snapshot revives the content as a head, still
    # inside the same project, with no extra byte cost (blocks already billed)
    clone = store.clone_snapshot(snap.id, "revived")
    assert clone.project == "alpha"
    assert store.read(clone.id, 0, 2 * BS) == pat(0) + pat(1)
    assert store.get_project("alpha")["used_bytes"] == 2 * BS


def test_deleting_snapshot_releases_only_what_nothing_else_reads(store):
    store.set_project_limit("alpha", 4 * BS)
    vid = store.create_volume("v", BS * 2, BS, project="alpha").id
    store.write(vid, 0, pat(0) + pat(1))
    snap = store.create_snapshot(vid)
    clone = store.clone_snapshot(snap.id, "c")
    store.delete_snapshot(snap.id)
    # head + clone still expose both blocks
    assert store.get_project("alpha")["used_bytes"] == 2 * BS

    # last reference disappears when both heads zero a block
    store.discard(vid, 0, BS)
    assert store.get_project("alpha")["used_bytes"] == 2 * BS  # clone keeps it
    store.discard(clone.id, 0, BS)
    assert store.get_project("alpha")["used_bytes"] == 1 * BS
    assert store.verify_project_ledger()["ok"]


def test_zero_masked_old_block_is_not_billed(store):
    store.set_project_limit("alpha", 2 * BS)
    vid = store.create_volume("v", BS * 2, BS, project="alpha").id
    store.write(vid, 0, pat(0))
    assert store.get_project("alpha")["used_bytes"] == BS
    # explicit zero tombstone masks the old block even though the parent root
    # still names it (private history is not a billing view)
    store.discard(vid, 0, BS)
    assert store.get_project("alpha")["used_bytes"] == 0
    # GC may reclaim the now-unreachable private history; billing stays zero
    store.gc()
    assert store.get_project("alpha")["used_bytes"] == 0
    assert store.verify_project_ledger()["ok"]


# --------------------------------------------------------------------------- #
# Independent projects / directories and the recovery-point exclusion
# --------------------------------------------------------------------------- #
def test_distinct_projects_bill_same_block_independently(store):
    store.set_project_limit("alpha", 4 * BS)
    store.set_project_limit("beta", 4 * BS)
    a = store.create_volume("a", BS * 2, BS, project="alpha").id
    b = store.create_volume("b", BS, BS, project="beta").id
    payload = pat(0)
    store.write(a, 0, payload)
    store.write(b, 0, payload)  # identical content, different project
    assert store.get_project("alpha")["used_bytes"] == BS
    assert store.get_project("beta")["used_bytes"] == BS
    # one project at its limit does not constrain the other
    store.set_project_limit("alpha", BS)  # alpha now full (1 block)
    store.write(b, 0, pat(1))
    assert store.get_project("beta")["used_bytes"] == BS  # net-zero replace
    # alpha cannot grow into its still-empty second block, while beta is fine
    with pytest.raises(QuotaExceeded):
        store.write(a, BS, pat(2))
    store.write(b, 0, pat(2))  # beta still has headroom


def test_directories_bill_same_named_project_independently(tmp_path):
    d1 = str(tmp_path / "d1")
    d2 = str(tmp_path / "d2")
    os.makedirs(d1)
    os.makedirs(d2)
    s1, s2 = Store(d1), Store(d2)
    s1.set_project_limit("alpha", BS)
    s2.set_project_limit("alpha", 10 * BS)  # same name, different limit
    v1 = s1.create_volume("v", BS * 2, BS, project="alpha").id
    v2 = s2.create_volume("v", BS, BS, project="alpha").id
    s1.write(v1, 0, pat(0))
    s2.write(v2, 0, pat(0))
    assert s1.get_project("alpha")["used_bytes"] == BS
    assert s2.get_project("alpha")["used_bytes"] == BS
    # s1 is full: a second distinct block is refused ...
    with pytest.raises(QuotaExceeded):
        s1.write(v1, BS, pat(1))
    # ... while the same-named project on the other directory has room
    s2.write(v2, 0, pat(1))
    assert s2.get_project("alpha")["used_bytes"] == BS


def test_recovery_anchor_blocks_are_not_billed(tmp_path):
    from blockvault.recovery import RecoveryManager

    d1 = str(tmp_path / "a")
    d2 = str(tmp_path / "b")
    os.makedirs(d1)
    os.makedirs(d2)
    a = Store(d1)
    b = Store(d2)
    mgr = RecoveryManager(a, {"b": d2})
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
    # zero both heads: the point keeps the blocks recoverable but they must no
    # longer occupy project quota
    a.discard(va, 0, BS)
    b.discard(vb, 0, BS)
    assert a.get_project("alpha")["used_bytes"] == 0
    assert b.get_project("alpha")["used_bytes"] == 0
    # GC cannot reclaim them (the anchor protects them), still not billed
    a.gc()
    b.gc()
    assert a.verify()["ok"] and b.verify()["ok"]
    assert a.get_project("alpha")["used_bytes"] == 0
    assert a.verify_project_ledger()["ok"]


# --------------------------------------------------------------------------- #
# Reservation / switch admission semantics
# --------------------------------------------------------------------------- #
def test_reservation_blocks_writers_and_limit_changes_then_releases(store):
    store.set_project_limit("alpha", 2 * BS)
    vid = store.create_volume("v", BS * 2, BS, project="alpha").id
    store.write(vid, 0, pat(0))  # 1 block used, 1 block headroom
    # a switch reserves the remaining headroom
    store.admit_reservation("sw-1", "alpha", "migration", BS)
    assert store.get_project("alpha")["reserved_bytes"] == BS
    # ordinary writers cannot consume the reserved headroom (oversell guard)
    with pytest.raises(QuotaExceeded):
        store.write(vid, BS, pat(2))
    # limit changes are refused while the reservation is held
    with pytest.raises(QuotaUnavailable):
        store.set_project_limit("alpha", 5 * BS)
    # admission is idempotent for the same (request, project)
    store.admit_reservation("sw-1", "alpha", "migration", BS)
    assert store.get_project("alpha")["reserved_bytes"] == BS
    # once withdrawn, the headroom is usable again and the limit is editable
    store.release_reservations("sw-1")
    assert store.get_project("alpha")["reserved_bytes"] == 0
    store.write(vid, BS, pat(2))
    assert store.get_project("alpha")["used_bytes"] == 2 * BS
    store.set_project_limit("alpha", 6 * BS)
    assert store.verify_project_ledger()["ok"]


def test_reservation_negative_or_zero_delta_needs_no_headroom(store):
    store.set_project_limit("alpha", BS)
    # a switch that only frees bytes (delta <= 0) is admitted even when full
    store.admit_reservation("sw-2", "alpha", "recovery", 0)
    assert store.get_project("alpha")["reserved_bytes"] == 0
    assert store.verify_project_ledger()["ok"]


# --------------------------------------------------------------------------- #
# Schema v1 -> v2 upgrade: an existing store's blocks are backfilled
# --------------------------------------------------------------------------- #
def test_legacy_v1_store_backfills_ledger_and_default_project(tmp_path):
    import sqlite3
    import time

    path = str(tmp_path / "legacy")
    os.makedirs(path)
    db = os.path.join(path, "meta.sqlite")
    # Use the real content hashes so payload reads/checksums stay valid.
    import hashlib

    p1, p2, p3 = pat(0), pat(1), pat(2)
    h1, h2, h3 = (
        hashlib.sha256(p1).hexdigest(),
        hashlib.sha256(p2).hexdigest(),
        hashlib.sha256(p3).hexdigest(),
    )
    for h, payload in ((h1, p1), (h2, p2), (h3, p3)):
        shard_dir = os.path.join(path, "blocks", h[:2])
        os.makedirs(shard_dir, exist_ok=True)
        with open(os.path.join(shard_dir, h), "wb") as f:
            f.write(payload)
    now = time.time()
    # Hand-build a genuine schema-v1 database: no project columns and none of
    # the v2 quota tables.  Only the metadata the upgrade actually reads is
    # needed; _connect_init creates every other table fresh.
    conn = sqlite3.connect(db)
    try:
        conn.executescript(
            """
            CREATE TABLE schema_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
            CREATE TABLE volumes (
                id TEXT PRIMARY KEY, name TEXT NOT NULL, block_size INTEGER NOT NULL,
                size INTEGER NOT NULL, state TEXT NOT NULL DEFAULT 'active',
                head_root_id TEXT, created_at REAL NOT NULL, deleted_at REAL
            );
            CREATE TABLE snapshots (
                id TEXT PRIMARY KEY, volume_id TEXT NOT NULL, root_id TEXT NOT NULL,
                state TEXT NOT NULL DEFAULT 'active', created_at REAL NOT NULL,
                deleted_at REAL
            );
            CREATE TABLE roots (
                id TEXT PRIMARY KEY, volume_id TEXT NOT NULL, parent_id TEXT,
                created_at REAL NOT NULL
            );
            CREATE TABLE entries (
                root_id TEXT NOT NULL, lba INTEGER NOT NULL, state TEXT NOT NULL,
                hash TEXT NOT NULL, PRIMARY KEY (root_id, lba)
            );
            """
        )
        conn.execute("INSERT INTO schema_meta VALUES ('version', '1')")
        conn.execute(
            "INSERT INTO roots VALUES ('__empty__', '', NULL, 0.0)"
        )
        # volume v1 head root r1 references h1 and h2 (two distinct blocks)
        conn.execute(
            "INSERT INTO roots VALUES ('r1', 'v1', '__empty__', ?)", (now,)
        )
        conn.execute(
            "INSERT INTO volumes VALUES ('v1','n1',?,?, 'active','r1',?,NULL)",
            (BS, BS * 2, now),
        )
        conn.execute("INSERT INTO entries VALUES ('r1',0,'data',?)", (h1,))
        conn.execute("INSERT INTO entries VALUES ('r1',1,'data',?)", (h2,))
        # a snapshot of the same head: the two blocks are shared, not doubled
        conn.execute(
            "INSERT INTO snapshots VALUES ('s1','v1','r1','active',?,NULL)",
            (now,),
        )
        # a second, unrelated volume referencing h3 only (room for one more block)
        conn.execute(
            "INSERT INTO roots VALUES ('r2','v2','__empty__', ?)", (now,)
        )
        conn.execute(
            "INSERT INTO volumes VALUES ('v2','n2',?,?, 'active','r2',?,NULL)",
            (BS, BS * 2, now),
        )
        conn.execute("INSERT INTO entries VALUES ('r2',0,'data',?)", (h3,))
        conn.commit()
    finally:
        conn.close()

    upgraded = Store(path)  # runs the v1 -> v2 migration on open
    # every pre-existing volume/snapshot is backfilled into the default project
    assert upgraded.get_volume("v1").project == DEFAULT_PROJECT
    assert upgraded.get_volume("v2").project == DEFAULT_PROJECT
    assert upgraded.get_snapshot("s1").project == DEFAULT_PROJECT
    # v1 head: h1+h2 (2 blocks); the snapshot shares both -> still 2 blocks.
    # v2 adds h3 -> 1 more block in the same default project.
    assert upgraded.get_project(DEFAULT_PROJECT)["used_bytes"] == 3 * BS
    check = upgraded.verify_project_ledger()
    assert check["ok"], check
    # the upgraded store keeps serving and now enforces quotas
    upgraded.set_project_limit(DEFAULT_PROJECT, 3 * BS)
    # a genuinely new block in v2's still-empty second lba would be a 4th
    # distinct block: rejected whole, bytes and billing unchanged
    with pytest.raises(QuotaExceeded):
        upgraded.write("v2", BS, pat(9))
    assert upgraded.get_project(DEFAULT_PROJECT)["used_bytes"] == 3 * BS
    # a net-zero replace (one billed block swapped for another) still works
    upgraded.write("v2", 0, pat(6))
    assert upgraded.get_project(DEFAULT_PROJECT)["used_bytes"] == 3 * BS
    assert upgraded.verify_project_ledger()["ok"]
