"""
blockvault.store
================

Local copy-on-write block volume storage engine.

Layout of a store directory::

    meta.sqlite            SQLite metadata (WAL mode); only metadata lives here
    blocks/xx/<sha256>     immutable block payload files, content addressed
    tmp/                   staged payloads (renamed into blocks/ on commit)
    trash/                 payloads detached during GC, unlinked after locking
    locks/                 flock files: vol-<id>, reader-<id>, block-<hash>
    gc.lock                single-writer garbage collector lock

Durability model
----------------
* Block payloads are written to tmp, fsynced, atomically renamed into blocks/
  and the directory is fsynced *before* the SQLite metadata transaction that
  references them is committed.  After a metadata commit (WAL +
  synchronous=FULL) every referenced payload is crash-safe on disk.
* A whole (possibly multi-block) write is one SQLite transaction, so it is
  either fully visible or not visible at all.  A snapshot therefore always
  observes a complete write transaction, never a half-written one.
* Staged payloads that never get referenced become garbage and are reclaimed
  by the next GC / startup reconciliation.

Snapshot / clone model
----------------------
* Every write produces a new immutable *root* (version).  A snapshot freezes
  the current root id in O(1); clones are new writable volumes whose root has
  the snapshot root as its parent.  No payload is copied.
* Reads resolve (root_id, lba) by walking the parent chain.  A ``zero`` entry
  is an explicit tombstone (set by discard or by writing an all-zero block)
  and masks any data in parent roots.
"""

from __future__ import annotations

import contextlib
import errno
import fcntl
import hashlib
import os
import sqlite3
import time
import uuid
from dataclasses import dataclass
from typing import Iterator, Optional

SCHEMA_VERSION = 2
ZERO_HASH = hashlib.sha256(b"").hexdigest()  # marker for explicit zero/tombstone blocks

NAME_RE = __import__("re").compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$")
MIN_BLOCK_SIZE = 64
MAX_BLOCK_SIZE = 1 << 20  # 1 MiB
MAX_VOLUME_BLOCKS = 1 << 28

# Every volume/snapshot belongs to a billing project.  Volumes and snapshots
# created before project quotas existed (schema v1) are backfilled into the
# unlimited default project, which is also the implicit project of every new
# volume that does not name one.
DEFAULT_PROJECT = "default"

# Additional volume states used by online migration (see migration.py):
#   'migrating' - hidden half-finished copy living on the target store; it is
#                 never exposed by the regular volume/IO APIs;
#   'migrated'  - source-side row after cutover; the bytes now live in another
#                 store directory and old-address requests are redirected.
VOL_STATE_ACTIVE = "active"
VOL_STATE_DELETED = "deleted"
VOL_STATE_MIGRATING = "migrating"
VOL_STATE_MIGRATED = "migrated"

# Recovery-switch sub-states (recovery_switches.state); the row is the durable
# admission marker, flock files in locks/ provide cross-process qualification.
SWITCH_PREPARING = "preparing"   # member quiesced, head flip not yet committed
SWITCH_COMMITTED = "committed"   # head flip committed; awaiting group finalize


# --------------------------------------------------------------------------- #
# Errors
# --------------------------------------------------------------------------- #
class StoreError(Exception):
    """Base class for engine errors; ``status`` is the suggested HTTP code."""

    status = 400


class NotFound(StoreError):
    status = 404


class Conflict(StoreError):
    status = 409


class BadRequest(StoreError):
    status = 400


class QuotaExceeded(StoreError):
    """A write/restore/migration would push a project past its byte limit."""

    status = 413


class QuotaUnavailable(StoreError):
    """The quota itself is briefly unmodifiable because a cutover holds a
    reservation on the project; the client should retry (HTTP 503)."""

    status = 503


# --------------------------------------------------------------------------- #
# Value objects
# --------------------------------------------------------------------------- #
@dataclass(frozen=True)
class VolumeInfo:
    id: str
    name: str
    block_size: int
    size: int
    state: str
    head_root_id: Optional[str]
    created_at: float
    deleted_at: Optional[float]
    project: str = DEFAULT_PROJECT


@dataclass(frozen=True)
class SnapshotInfo:
    id: str
    volume_id: str
    root_id: str
    state: str
    created_at: float
    deleted_at: Optional[float]
    project: str = DEFAULT_PROJECT


@dataclass(frozen=True)
class GcReport:
    scanned: int
    unreachable: int
    reaped: int
    busy: int
    pinned: int
    stale_readers: int
    stale_leases: int
    tmp_reaped: int
    trash_reaped: int


# --------------------------------------------------------------------------- #
# Small filesystem helpers
# --------------------------------------------------------------------------- #
def fsync_dir(path: str) -> None:
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def fsync_file(fd: int) -> None:
    os.fsync(fd)


# --------------------------------------------------------------------------- #
# Store
# --------------------------------------------------------------------------- #
class Store:
    def __init__(self, path: str) -> None:
        self.path = os.path.abspath(path)
        os.makedirs(self.path, exist_ok=True)
        self.blocks_dir = os.path.join(self.path, "blocks")
        self.tmp_dir = os.path.join(self.path, "tmp")
        # Migration staging lives in its own subdirectory: the regular tmp
        # sweep (which only knows about write-lease staging files) must never
        # touch an in-flight migration payload.
        self.migration_tmp_dir = os.path.join(self.path, "tmp", "migration")
        self.trash_dir = os.path.join(self.path, "trash")
        self.locks_dir = os.path.join(self.path, "locks")
        for d in (
            self.blocks_dir,
            self.tmp_dir,
            self.migration_tmp_dir,
            self.trash_dir,
            self.locks_dir,
        ):
            os.makedirs(d, exist_ok=True)
        self.db_path = os.path.join(self.path, "meta.sqlite")
        self.gc_lock_path = os.path.join(self.path, "gc.lock")
        self.read_barrier_path = os.path.join(self.locks_dir, "read-barrier.lock")
        # Test hook: artificial delay inside ingest_block(), used to make a
        # SIGKILL land deterministically in the middle of a multi-block copy.
        # Production deployments leave the env var unset (zero delay).
        self._ingest_delay = float(os.environ.get("BLOCKVAULT_INGEST_DELAY", "0"))
        self._connect_init()
        self.reconcile()

    # ------------------------------------------------------------------ #
    # SQLite
    # ------------------------------------------------------------------ #
    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(
            self.db_path,
            timeout=30.0,
            isolation_level=None,  # explicit BEGIN/COMMIT
            check_same_thread=False,
        )
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=FULL")
        conn.execute("PRAGMA busy_timeout=30000")
        conn.execute("PRAGMA foreign_keys=ON")
        return conn

    def _connect_init(self) -> None:
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            conn.executescript(
                f"""
                CREATE TABLE IF NOT EXISTS schema_meta (
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS volumes (
                    id TEXT PRIMARY KEY,
                    name TEXT NOT NULL,
                    block_size INTEGER NOT NULL,
                    size INTEGER NOT NULL,
                    state TEXT NOT NULL DEFAULT 'active',
                    head_root_id TEXT,
                    created_at REAL NOT NULL,
                    deleted_at REAL
                );
                CREATE UNIQUE INDEX IF NOT EXISTS ux_volumes_name
                    ON volumes(name) WHERE state = 'active';
                CREATE TABLE IF NOT EXISTS snapshots (
                    id TEXT PRIMARY KEY,
                    volume_id TEXT NOT NULL,
                    root_id TEXT NOT NULL,
                    state TEXT NOT NULL DEFAULT 'active',
                    created_at REAL NOT NULL,
                    deleted_at REAL
                );
                CREATE TABLE IF NOT EXISTS roots (
                    id TEXT PRIMARY KEY,
                    volume_id TEXT NOT NULL,
                    parent_id TEXT,
                    created_at REAL NOT NULL
                );
                CREATE INDEX IF NOT EXISTS ix_roots_parent ON roots(parent_id);
                CREATE TABLE IF NOT EXISTS entries (
                    root_id TEXT NOT NULL,
                    lba INTEGER NOT NULL,
                    state TEXT NOT NULL,           -- 'data' | 'zero'
                    hash TEXT NOT NULL,            -- sha256 when data, '' when zero
                    PRIMARY KEY (root_id, lba)
                );
                CREATE INDEX IF NOT EXISTS ix_entries_hash ON entries(hash);
                CREATE TABLE IF NOT EXISTS readers (
                    id TEXT PRIMARY KEY,
                    lease_kind TEXT NOT NULL,      -- 'read' | 'write'
                    created_at REAL NOT NULL
                );
                CREATE TABLE IF NOT EXISTS pins (
                    reader_id TEXT NOT NULL,
                    hash TEXT NOT NULL,
                    PRIMARY KEY (reader_id, hash)
                );
                CREATE TABLE IF NOT EXISTS gc_jobs (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    started_at REAL NOT NULL,
                    finished_at REAL,
                    reaped INTEGER NOT NULL DEFAULT 0,
                    detail TEXT NOT NULL DEFAULT ''
                );
                CREATE TABLE IF NOT EXISTS migration_pins (
                    request_id TEXT NOT NULL,
                    hash TEXT NOT NULL,
                    created_at REAL NOT NULL,
                    PRIMARY KEY (request_id, hash)
                );
                CREATE INDEX IF NOT EXISTS ix_migration_pins_hash
                    ON migration_pins(hash);
                -- Volume-group recovery points (see recovery.py): each member
                -- store keeps the frozen root its volume had when the group
                -- point was created.  The anchor row makes the whole parent
                -- subtree reachable for GC, exactly like a snapshot anchor, so
                -- blocks the point references survive overwrite, zeroing,
                -- ordinary snapshot deletion and reclamation.
                CREATE TABLE IF NOT EXISTS recovery_roots (
                    point_id TEXT NOT NULL,
                    volume_id TEXT NOT NULL,
                    root_id TEXT NOT NULL,
                    created_at REAL NOT NULL,
                    PRIMARY KEY (point_id, volume_id)
                );
                CREATE INDEX IF NOT EXISTS ix_recovery_roots_volume
                    ON recovery_roots(volume_id);
                -- Durable per-member quiesce marker for an in-flight group
                -- restore.  A row's mere existence makes the volume reject new
                -- requests with 503 + retry hint, so even a SIGKILLed restore
                -- process can never leave one member serving old bytes while
                -- another already serves restored bytes.
                CREATE TABLE IF NOT EXISTS recovery_switches (
                    request_id TEXT NOT NULL,
                    volume_id TEXT NOT NULL,
                    state TEXT NOT NULL,           -- 'preparing' | 'committed'
                    created_at REAL NOT NULL,
                    updated_at REAL NOT NULL,
                    PRIMARY KEY (request_id, volume_id)
                );
                -- Project quotas (schema v2).  One row per project configured
                -- in THIS store directory; quota_bytes IS NULL means unlimited.
                -- The implicit 'default' project is always unlimited.
                CREATE TABLE IF NOT EXISTS projects (
                    name TEXT PRIMARY KEY,
                    quota_bytes INTEGER,
                    created_at REAL NOT NULL,
                    updated_at REAL NOT NULL
                );
                -- Eager per-project block reference ledger.  A row counts how
                -- many *billing views* (active volume heads + still-usable
                -- ordinary snapshot roots) inside this project currently
                -- expose the content block; distinct blocks are therefore
                -- charged once even when shared by a volume, its snapshot and
                -- a clone.  Recovery-point anchors, migration staging, reader
                -- pins and private history never enter this ledger.
                CREATE TABLE IF NOT EXISTS project_usage (
                    project TEXT NOT NULL,
                    block_hash TEXT NOT NULL,
                    block_size INTEGER NOT NULL,
                    refcount INTEGER NOT NULL,
                    PRIMARY KEY (project, block_hash)
                );
                CREATE INDEX IF NOT EXISTS ix_project_usage_hash
                    ON project_usage(block_hash);
                -- Capacity admitted for an in-flight migration cutover or
                -- group-restore switch.  The row is the durable admission
                -- marker: after it exists, neither concurrent writers nor a
                -- limit change can consume the reserved headroom, and a crash
                -- mid-switch still finds the decision recorded.
                CREATE TABLE IF NOT EXISTS quota_reservations (
                    request_id TEXT NOT NULL,
                    project TEXT NOT NULL,
                    kind TEXT NOT NULL,            -- 'migration' | 'recovery'
                    bytes INTEGER NOT NULL,
                    created_at REAL NOT NULL,
                    PRIMARY KEY (request_id, project)
                );
                CREATE INDEX IF NOT EXISTS ix_quota_reservations_project
                    ON quota_reservations(project);
                """
            )
            # Schema v2 adds the billing-project column to volumes/snapshots.
            # SQLite has no ADD COLUMN IF NOT EXISTS, so probe table_info.
            vol_cols = {
                r["name"] for r in conn.execute("PRAGMA table_info(volumes)")
            }
            if "project" not in vol_cols:
                conn.execute(
                    "ALTER TABLE volumes ADD COLUMN project TEXT"
                )
            snap_cols = {
                r["name"] for r in conn.execute("PRAGMA table_info(snapshots)")
            }
            if "project" not in snap_cols:
                conn.execute(
                    "ALTER TABLE snapshots ADD COLUMN project TEXT"
                )
            # Existing rows predate projects: they belong to the unlimited
            # default project until reassigned (volumes keep their project for
            # life; new volumes opt in at creation time only).
            conn.execute(
                "UPDATE volumes SET project=? WHERE project IS NULL",
                (DEFAULT_PROJECT,),
            )
            conn.execute(
                "UPDATE snapshots SET project=? WHERE project IS NULL",
                (DEFAULT_PROJECT,),
            )
            now = time.time()
            conn.execute(
                "INSERT OR IGNORE INTO projects(name, quota_bytes, created_at,"
                " updated_at) VALUES (?, NULL, ?, ?)",
                (DEFAULT_PROJECT, now, now),
            )
            row = conn.execute(
                "SELECT value FROM schema_meta WHERE key='version'"
            ).fetchone()
            if row is None:
                conn.execute(
                    "INSERT INTO schema_meta(key, value) VALUES ('version', ?)",
                    (str(SCHEMA_VERSION),),
                )
            elif int(row["value"]) == 1:
                # Rebuild the billing ledger from every current billing view,
                # then publish the new schema version in the same transaction.
                self._rebuild_project_usage(conn)
                conn.execute(
                    "UPDATE schema_meta SET value=? WHERE key='version'",
                    (str(SCHEMA_VERSION),),
                )
            elif int(row["value"]) != SCHEMA_VERSION:
                raise RuntimeError(
                    f"incompatible store schema version {row['value']}, "
                    f"expected {SCHEMA_VERSION}"
                )
            # Shared anchor root for empty volumes / empty snapshots.
            conn.execute(
                "INSERT OR IGNORE INTO roots(id, volume_id, parent_id, created_at)"
                " VALUES ('__empty__', '', NULL, 0.0)"
            )
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    # ------------------------------------------------------------------ #
    # Paths and flock helpers
    # ------------------------------------------------------------------ #
    def block_path(self, block_hash: str) -> str:
        return os.path.join(self.blocks_dir, block_hash[:2], block_hash)

    def lock_path(self, name: str) -> str:
        return os.path.join(self.locks_dir, name)

    @contextlib.contextmanager
    def _flock(self, path: str, exclusive: bool) -> Iterator[int]:
        """Acquire a process-level advisory lock (works across web workers)."""
        fd = os.open(path, os.O_RDWR | os.O_CREAT, 0o600)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX if exclusive else fcntl.LOCK_SH)
            yield fd
        finally:
            fcntl.flock(fd, fcntl.LOCK_UN)
            os.close(fd)

    @contextlib.contextmanager
    def volume_lock(self, volume_id: str) -> Iterator[None]:
        """Serialise writers / snapshotters of one volume across processes."""
        with self._flock(self.lock_path(f"vol-{volume_id}.lock"), exclusive=True):
            yield

    @contextlib.contextmanager
    def gc_lock(self, blocking: bool = True) -> Iterator[bool]:
        fd = os.open(self.gc_lock_path, os.O_RDWR | os.O_CREAT, 0o600)
        try:
            flags = fcntl.LOCK_EX if blocking else fcntl.LOCK_EX | fcntl.LOCK_NB
            try:
                fcntl.flock(fd, flags)
            except OSError as exc:
                if exc.errno in (errno.EAGAIN, errno.EACCES):
                    yield False
                    return
                raise
            yield True
        finally:
            with contextlib.suppress(OSError):
                fcntl.flock(fd, fcntl.LOCK_UN)
            os.close(fd)

    @contextlib.contextmanager
    def read_barrier(self) -> Iterator[None]:
        """
        Shared lock held for the whole read (resolution + payload open).

        GC takes the matching exclusive lock only around its metadata
        compaction transaction, so a read that has begun is guaranteed to
        resolve against metadata whose referenced blocks still exist.  This is
        a pure flock and therefore never contends with the SQLite writer.
        Multiple readers proceed concurrently; GC simply waits for them.
        """
        with self._flock(self.read_barrier_path, exclusive=False):
            yield

    # ------------------------------------------------------------------ #
    # Reader leases (read pins + write staging leases)
    # ------------------------------------------------------------------ #
    def register_reader(self, kind: str = "read") -> str:
        rid = uuid.uuid4().hex
        conn = self._connect()
        try:
            conn.execute(
                "INSERT INTO readers(id, lease_kind, created_at) VALUES (?, ?, ?)",
                (rid, kind, time.time()),
            )
        finally:
            conn.close()
        return rid

    def unregister_reader(self, reader_id: str) -> None:
        conn = self._connect()
        try:
            conn.execute("DELETE FROM pins WHERE reader_id=?", (reader_id,))
            conn.execute("DELETE FROM readers WHERE id=?", (reader_id,))
        finally:
            conn.close()

    def pin_blocks(self, reader_id: str, hashes: list[str]) -> None:
        conn = self._connect()
        try:
            self._pin_blocks(conn, reader_id, hashes)
        finally:
            conn.close()

    @staticmethod
    def _pin_blocks(
        conn: sqlite3.Connection, reader_id: str, hashes: list[str]
    ) -> None:
        conn.executemany(
            "INSERT OR IGNORE INTO pins(reader_id, hash) VALUES (?, ?)",
            [(reader_id, h) for h in hashes],
        )

    def unpin_blocks(self, reader_id: str, hashes: list[str]) -> None:
        conn = self._connect()
        try:
            self._unpin_blocks(conn, reader_id, hashes)
        finally:
            conn.close()

    @staticmethod
    def _unpin_blocks(
        conn: sqlite3.Connection, reader_id: str, hashes: list[str]
    ) -> None:
        conn.executemany(
            "DELETE FROM pins WHERE reader_id=? AND hash=?",
            [(reader_id, h) for h in hashes],
        )

    def _lease_alive(self, reader_id: str) -> bool:
        """
        A lease is alive exactly while its holder keeps the lease lock file
        open.  Works even if a pid has been recycled on Unix.
        """
        path = self.lock_path(f"reader-{reader_id}.lock")
        try:
            fd = os.open(path, os.O_RDWR | os.O_CREAT, 0o600)
        except OSError:
            return False
        try:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError as exc:
                if exc.errno in (errno.EAGAIN, errno.EACCES):
                    return True
                return False
            fcntl.flock(fd, fcntl.LOCK_UN)
            return False
        finally:
            os.close(fd)

    @contextlib.contextmanager
    def lease(self, kind: str = "read") -> Iterator[str]:
        """
        Holds a reader/writer lease.  The associated lock file is kept open
        for the lifetime of the lease so GC can tell live and dead leases
        apart even after a process is killed.
        """
        reader_id = self.register_reader(kind)
        lock_fd = os.open(
            self.lock_path(f"reader-{reader_id}.lock"),
            os.O_RDWR | os.O_CREAT,
            0o600,
        )
        try:
            fcntl.flock(lock_fd, fcntl.LOCK_EX)
            yield reader_id
        finally:
            with contextlib.suppress(OSError):
                fcntl.flock(lock_fd, fcntl.LOCK_UN)
            os.close(lock_fd)
            self.unregister_reader(reader_id)
            with contextlib.suppress(OSError):
                os.unlink(self.lock_path(f"reader-{reader_id}.lock"))

    # ------------------------------------------------------------------ #
    # Volume / snapshot / clone management
    # ------------------------------------------------------------------ #
    def _get_volume_row(self, conn: sqlite3.Connection, vid: str) -> sqlite3.Row:
        row = conn.execute("SELECT * FROM volumes WHERE id=?", (vid,)).fetchone()
        if row is None:
            raise NotFound(f"volume {vid!r} does not exist")
        if row["state"] == VOL_STATE_MIGRATING:
            # Hidden half-finished migration copy: never reachable through
            # the regular APIs.
            raise NotFound(f"volume {vid!r} is not accessible on this store")
        if row["state"] != VOL_STATE_ACTIVE:
            raise NotFound(f"volume {vid!r} has been deleted or moved")
        return row

    def _guard_migration(self, vid: str, write_op: bool) -> None:
        """Refuse IO for a volume that is quiescing/migrated or restoring."""
        # Lazy import: migration.py / recovery.py import Store from this module.
        from .migration import MigrationManager

        MigrationManager(self).check_volume_access(vid, write_op)
        from .recovery import RecoveryManager

        RecoveryManager(self).check_volume_access(vid)

    def get_volume(self, vid: str, *, check_migration: bool = True) -> VolumeInfo:
        # Migration admission (503/redirect) is enforced on the IO paths via
        # _guard_migration; a migrated-away row is simply not an active volume
        # anymore, so the volume lookup itself answers 404 like a deleted one.
        if check_migration:
            conn0 = self._connect()
            try:
                row0 = conn0.execute(
                    "SELECT state FROM volumes WHERE id=?", (vid,)
                ).fetchone()
            finally:
                conn0.close()
            if row0 is not None and row0["state"] == VOL_STATE_ACTIVE:
                self._guard_migration(vid, write_op=False)
        conn = self._connect()
        try:
            row = self._get_volume_row(conn, vid)
            return VolumeInfo(
                id=row["id"],
                name=row["name"],
                block_size=row["block_size"],
                size=row["size"],
                state=row["state"],
                head_root_id=row["head_root_id"],
                created_at=row["created_at"],
                deleted_at=row["deleted_at"],
                project=row["project"] or DEFAULT_PROJECT,
            )
        finally:
            conn.close()

    def list_volumes(self, include_deleted: bool = False) -> list[VolumeInfo]:
        conn = self._connect()
        try:
            sql = "SELECT * FROM volumes"
            if not include_deleted:
                sql += " WHERE state='active'"
            sql += " ORDER BY created_at"
            return [
                VolumeInfo(
                    id=r["id"],
                    name=r["name"],
                    block_size=r["block_size"],
                    size=r["size"],
                    state=r["state"],
                    head_root_id=r["head_root_id"],
                    created_at=r["created_at"],
                    deleted_at=r["deleted_at"],
                    project=r["project"] or DEFAULT_PROJECT,
                )
                for r in conn.execute(sql)
            ]
        finally:
            conn.close()

    def create_volume(
        self,
        name: str,
        size: int,
        block_size: int = 4096,
        volume_id: Optional[str] = None,
        project: str = DEFAULT_PROJECT,
    ) -> VolumeInfo:
        if not NAME_RE.match(name or ""):
            raise BadRequest(
                "volume name must be 1-128 chars of [A-Za-z0-9_.-], starting alphanumeric"
            )
        if not isinstance(size, int) or size <= 0 or size > MAX_VOLUME_BLOCKS * block_size:
            raise BadRequest("invalid volume size")
        if block_size < MIN_BLOCK_SIZE or block_size > MAX_BLOCK_SIZE:
            raise BadRequest(f"block_size must be within [{MIN_BLOCK_SIZE}, {MAX_BLOCK_SIZE}]")
        if size % block_size != 0:
            raise BadRequest("size must be a multiple of block_size")
        if not NAME_RE.match(project or ""):
            raise BadRequest(
                "project name must be 1-128 chars of [A-Za-z0-9_.-],"
                " starting alphanumeric"
            )
        vid = volume_id or uuid.uuid4().hex
        now = time.time()
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            self.assert_project_exists(conn, project)
            exists = conn.execute(
                "SELECT 1 FROM volumes WHERE name=? AND state='active'", (name,)
            ).fetchone()
            if exists:
                conn.rollback()
                raise Conflict(f"volume name {name!r} already exists")
            conn.execute(
                "INSERT INTO volumes(id, name, block_size, size, state, head_root_id,"
                " created_at, project) VALUES (?, ?, ?, ?, 'active', NULL, ?, ?)",
                (vid, name, block_size, size, now, project),
            )
            conn.commit()
        except Exception:
            if conn.in_transaction:
                conn.rollback()
            raise
        finally:
            conn.close()
        return self.get_volume(vid)

    def delete_volume(self, vid: str) -> None:
        from .migration import ST_CANCELLED, ST_FAILED, ST_COMPLETED, MigrationManager

        job = MigrationManager(self).find_job_for_volume(vid)
        if job is not None and job["state"] not in (
            ST_CANCELLED,
            ST_FAILED,
            ST_COMPLETED,
        ):
            raise Conflict(
                f"volume {vid!r} has an in-flight migration "
                f"{job['request_id']} (state={job['state']}); cancel it first"
            )
        # Qualify against group restore through the shared per-volume flock.
        guard = self.acquire_recovery_guard(vid, blocking=False)
        try:
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                row = self._get_volume_row(conn, vid)
                switch = conn.execute(
                    "SELECT request_id FROM recovery_switches"
                    " WHERE volume_id=? LIMIT 1",
                    (vid,),
                ).fetchone()
                if switch is not None:
                    conn.rollback()
                    raise Conflict(
                        f"volume {vid!r} is being restored by recovery request "
                        f"{switch['request_id']!r}; wait for it to finish"
                    )
                # Only the volume itself goes away.  Its snapshots remain usable
                # (they may still be cloned), and any clones keep their parent
                # chains reachable through their own roots.
                # Release exactly this head's billing view; surviving snapshots
                # of the volume keep their own references, so shared blocks are
                # only freed when their last billing reference disappears.
                if row["head_root_id"] is not None:
                    project = row["project"] or DEFAULT_PROJECT
                    view = self._effective_view(conn, row["head_root_id"])
                    self._billing_drop(
                        conn, project, self._view_data_hashes(view)
                    )
                conn.execute(
                    "UPDATE volumes SET state='deleted', deleted_at=?,"
                    " head_root_id=NULL WHERE id=?",
                    (time.time(), vid),
                )
                conn.execute(
                    "INSERT INTO gc_jobs(started_at) VALUES (?)", (time.time(),)
                )
                conn.commit()
            finally:
                conn.close()
        finally:
            self.release_recovery_guard(guard)
        # In-flight reads keep their lease + open fds and finish normally.

    def create_snapshot(self, vid: str, snapshot_id: Optional[str] = None) -> SnapshotInfo:
        self._guard_migration(vid, write_op=True)
        conn = self._connect()
        try:
            # Volume lock makes the snapshot point strictly before or after
            # any whole write transaction, never in the middle of one.
            with self.volume_lock(vid):
                conn.execute("BEGIN IMMEDIATE")
                row = self._get_volume_row(conn, vid)
                sid = snapshot_id or uuid.uuid4().hex
                root_id = row["head_root_id"] or "__empty__"
                project = row["project"] or DEFAULT_PROJECT
                conn.execute(
                    "INSERT INTO snapshots(id, volume_id, root_id, state, created_at,"
                    " project) VALUES (?, ?, ?, 'active', ?, ?)",
                    (sid, vid, root_id, time.time(), project),
                )
                # The frozen root becomes a new billing view in the same
                # project.  Blocks the live head already references only gain a
                # refcount (no extra bytes); snapshot creation therefore never
                # grows the project's byte usage and needs no quota check.
                view = self._effective_view(conn, root_id)
                self._billing_add(
                    conn, project, self._view_data_hashes(view), row["block_size"]
                )
                conn.commit()
                snap = conn.execute(
                    "SELECT * FROM snapshots WHERE id=?", (sid,)
                ).fetchone()
            return SnapshotInfo(
                id=snap["id"],
                volume_id=snap["volume_id"],
                root_id=snap["root_id"],
                state=snap["state"],
                created_at=snap["created_at"],
                deleted_at=snap["deleted_at"],
                project=snap["project"] or DEFAULT_PROJECT,
            )
        finally:
            conn.close()

    def get_snapshot(self, sid: str) -> SnapshotInfo:
        conn = self._connect()
        try:
            row = conn.execute("SELECT * FROM snapshots WHERE id=?", (sid,)).fetchone()
            if row is None:
                raise NotFound(f"snapshot {sid!r} does not exist")
            if row["state"] != "active":
                raise NotFound(f"snapshot {sid!r} has been deleted")
            return SnapshotInfo(
                id=row["id"],
                volume_id=row["volume_id"],
                root_id=row["root_id"],
                state=row["state"],
                created_at=row["created_at"],
                deleted_at=row["deleted_at"],
                project=row["project"] or DEFAULT_PROJECT,
            )
        finally:
            conn.close()

    def list_snapshots(self, vid: Optional[str] = None) -> list[SnapshotInfo]:
        conn = self._connect()
        try:
            if vid:
                rows = conn.execute(
                    "SELECT * FROM snapshots WHERE volume_id=? AND state='active'"
                    " ORDER BY created_at",
                    (vid,),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM snapshots WHERE state='active' ORDER BY created_at"
                ).fetchall()
            return [
                SnapshotInfo(
                    id=r["id"],
                    volume_id=r["volume_id"],
                    root_id=r["root_id"],
                    state=r["state"],
                    created_at=r["created_at"],
                    deleted_at=r["deleted_at"],
                    project=r["project"] or DEFAULT_PROJECT,
                )
                for r in rows
            ]
        finally:
            conn.close()

    def delete_snapshot(self, sid: str) -> None:
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute(
                "SELECT * FROM snapshots WHERE id=?", (sid,)
            ).fetchone()
            if row is None:
                raise NotFound(f"snapshot {sid!r} does not exist")
            if row["state"] != "active":
                raise NotFound(f"snapshot {sid!r} has been deleted")
            # Drop this snapshot's billing view.  Clones keep working and keep
            # their own billing: their roots reference the snapshot root via
            # their own parent chains, which GC keeps reachable.
            view = self._effective_view(conn, row["root_id"])
            self._billing_drop(
                conn,
                row["project"] or DEFAULT_PROJECT,
                self._view_data_hashes(view),
            )
            conn.execute(
                "UPDATE snapshots SET state='deleted', deleted_at=? WHERE id=?",
                (time.time(), sid),
            )
            conn.execute("INSERT INTO gc_jobs(started_at) VALUES (?)", (time.time(),))
            conn.commit()
        finally:
            conn.close()

    def clone_snapshot(
        self,
        sid: str,
        name: str,
        clone_id: Optional[str] = None,
    ) -> VolumeInfo:
        if not NAME_RE.match(name or ""):
            raise BadRequest("invalid clone volume name")
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            snap = conn.execute(
                "SELECT * FROM snapshots WHERE id=?", (sid,)
            ).fetchone()
            if snap is None or snap["state"] != "active":
                raise NotFound(f"snapshot {sid!r} does not exist or was deleted")
            parent_vol = conn.execute(
                "SELECT * FROM volumes WHERE id=?", (snap["volume_id"],)
            ).fetchone()
            if parent_vol is None:
                raise NotFound("parent volume of snapshot no longer exists")
            if conn.execute(
                "SELECT 1 FROM volumes WHERE name=? AND state='active'", (name,)
            ).fetchone():
                conn.rollback()
                raise Conflict(f"volume name {name!r} already exists")
            cid = clone_id or uuid.uuid4().hex
            now = time.time()
            project = snap["project"] or parent_vol["project"] or DEFAULT_PROJECT
            # New empty root whose parent is the frozen snapshot root:
            # clone starts byte-identical to the snapshot, payload not copied.
            conn.execute(
                "INSERT INTO roots(id, volume_id, parent_id, created_at)"
                " VALUES (?, ?, ?, ?)",
                (cid, cid, snap["root_id"], now),
            )
            conn.execute(
                "INSERT INTO volumes(id, name, block_size, size, state, head_root_id,"
                " created_at, project) VALUES (?, ?, ?, ?, 'active', ?, ?, ?)",
                (
                    cid,
                    name,
                    parent_vol["block_size"],
                    parent_vol["size"],
                    cid,
                    now,
                    project,
                ),
            )
            # The clone's head is initially byte-identical to its parent
            # snapshot, so every block it exposes already has a billing
            # reference in the project: adding the head view only raises
            # refcounts and never the byte usage.  The clone inherits the
            # snapshot's project for its whole lifetime.
            view = self._effective_view(conn, cid)
            self._billing_add(
                conn, project, self._view_data_hashes(view),
                parent_vol["block_size"],
            )
            conn.commit()
            return self.get_volume(cid)
        finally:
            conn.close()

    # ------------------------------------------------------------------ #
    # Mapping resolution
    # ------------------------------------------------------------------ #
    def _resolve_entries(
        self, conn: sqlite3.Connection, root_id: Optional[str], lbas: list[int]
    ) -> dict[int, tuple[str, str]]:
        """
        Walk each root's parent chain until every requested lba resolves.
        Returns {lba: (state, hash)}; missing lbas read as implicit zeros.
        """
        result: dict[int, tuple[str, str]] = {}
        remaining = set(lbas)
        cur = root_id
        while cur and remaining:
            marks = ",".join("?" for _ in remaining)
            rows = conn.execute(
                f"SELECT lba, state, hash FROM entries WHERE root_id=? AND lba IN ({marks})",
                (cur, *remaining),
            ).fetchall()
            for r in rows:
                result[r["lba"]] = (r["state"], r["hash"])
                remaining.discard(r["lba"])
            if cur is None:
                break
            prow = conn.execute(
                "SELECT parent_id FROM roots WHERE id=?", (cur,)
            ).fetchone()
            cur = prow["parent_id"] if prow is not None else None
        for lba in lbas:
            result.setdefault(lba, ("zero", ""))
        return result

    # ------------------------------------------------------------------ #
    # Project quotas and the per-project billing ledger
    # ------------------------------------------------------------------ #
    #
    # Billing model
    # -------------
    # A project is billed for the distinct non-zero content blocks that the
    # *billing views* in this store directory can currently read:
    #   * every active volume's current head;
    #   * every still-usable ordinary snapshot's frozen root.
    # The same content block is charged once per project no matter how many
    # views share it (the ledger keeps a refcount), and charged independently in
    # every project/directory that references it.  Explicit zero tombstones,
    # implicit zeros, private CoW history, recovery-point anchors, migration
    # staging, reader pins and in-flight blocks never enter the ledger, so the
    # last billing reference disappearing releases the quota immediately -
    # disk reclamation by GC is irrelevant to billing.
    def _effective_view(
        self, conn: sqlite3.Connection, root_id: Optional[str]
    ) -> dict[int, tuple[str, str]]:
        """Nearest-first effective (lba -> (state, hash)) map of a whole root.

        Mirrors read resolution: the first definition of an lba along the
        parent chain wins, so blocks masked by a nearer zero/data entry are not
        counted.  Used only by structural operations (snapshot create/delete,
        clone, volume delete, migration publish, group-restore flips and the
        one-time ledger rebuild) - never by the ordinary write/discard hot
        path, which settles only the blocks it actually changes.
        """
        effective: dict[int, tuple[str, str]] = {}
        cur = root_id
        while cur:
            for r in conn.execute(
                "SELECT lba, state, hash FROM entries WHERE root_id=?", (cur,)
            ):
                if r["lba"] not in effective:
                    effective[r["lba"]] = (r["state"], r["hash"])
            if cur == "__empty__":
                break
            prow = conn.execute(
                "SELECT parent_id FROM roots WHERE id=?", (cur,)
            ).fetchone()
            cur = prow["parent_id"] if prow is not None else None
        return effective

    @staticmethod
    def _view_data_hashes(view: dict[int, tuple[str, str]]) -> set[str]:
        return {h for (st, h) in view.values() if st == "data" and h}

    def _billing_add(
        self,
        conn: sqlite3.Connection,
        project: str,
        hashes: set[str],
        block_size: int,
    ) -> None:
        """Register one more billing view reference per content block."""
        for h in hashes:
            conn.execute(
                "INSERT INTO project_usage(project, block_hash, block_size,"
                " refcount) VALUES (?, ?, ?, 1)"
                " ON CONFLICT(project, block_hash) DO UPDATE SET"
                " refcount = project_usage.refcount + 1",
                (project, h, block_size),
            )

    def _billing_drop(
        self, conn: sqlite3.Connection, project: str, hashes: set[str]
    ) -> None:
        """Release one billing view reference per content block; a block that
        loses its last reference leaves the ledger at once, freeing quota."""
        for h in hashes:
            conn.execute(
                "UPDATE project_usage SET refcount = refcount - 1"
                " WHERE project=? AND block_hash=?",
                (project, h),
            )
            conn.execute(
                "DELETE FROM project_usage WHERE project=? AND block_hash=?"
                " AND refcount <= 0",
                (project, h),
            )

    def _project_used_bytes(
        self, conn: sqlite3.Connection, project: str
    ) -> int:
        row = conn.execute(
            "SELECT COALESCE(SUM(block_size), 0) AS b FROM project_usage"
            " WHERE project=?",
            (project,),
        ).fetchone()
        return int(row["b"])

    def _project_reserved_bytes(
        self, conn: sqlite3.Connection, project: str
    ) -> int:
        row = conn.execute(
            "SELECT COALESCE(SUM(bytes), 0) AS b FROM quota_reservations"
            " WHERE project=?",
            (project,),
        ).fetchone()
        return int(row["b"])

    def _project_hashes(
        self, hashes: set[str], project: str
    ) -> set[str]:
        """Subset of ``hashes`` already carrying a billing reference in
        ``project`` on this store (hash-indexed lookup only)."""
        if not hashes:
            return set()
        conn = self._connect()
        try:
            marks = ",".join("?" for _ in hashes)
            rows = conn.execute(
                f"SELECT block_hash FROM project_usage WHERE project=?"
                f" AND block_hash IN ({marks})",
                (project, *hashes),
            ).fetchall()
            return {r["block_hash"] for r in rows}
        finally:
            conn.close()

    def _check_headroom(
        self,
        conn: sqlite3.Connection,
        project: str,
        add_hashes: set[str],
        block_size: int,
    ) -> None:
        """Reject (413) if admitting these *new* blocks would pass the limit.

        Only the to-be-added blocks and this project's ledger/reservation rows
        are touched; no volume, snapshot or logical address space is scanned.
        Blocks already referenced by the project grow the usage by zero.
        """
        prow = conn.execute(
            "SELECT quota_bytes FROM projects WHERE name=?", (project,)
        ).fetchone()
        if prow is None or prow["quota_bytes"] is None:
            return  # unlimited (default project, or no explicit limit)
        growth = 0
        if add_hashes:
            marks = ",".join("?" for _ in add_hashes)
            row = conn.execute(
                f"SELECT COUNT(*) c FROM project_usage WHERE project=?"
                f" AND block_hash IN ({marks})",
                (project, *add_hashes),
            ).fetchone()
            growth = (len(add_hashes) - int(row["c"])) * block_size
        if growth <= 0:
            return
        used = self._project_used_bytes(conn, project)
        reserved = self._project_reserved_bytes(conn, project)
        limit = int(prow["quota_bytes"])
        if used + reserved + growth > limit:
            raise QuotaExceeded(
                f"project {project!r} quota {limit} bytes would be exceeded:"
                f" used={used} reserved={reserved} additional={growth}"
            )

    def _rebuild_project_usage(self, conn: sqlite3.Connection) -> None:
        """Reconstruct the whole ledger from current billing views.

        Runs once, inside the v1 -> v2 schema upgrade transaction.  Ordinary
        operation keeps the ledger incrementally, so no hot path ever scans.
        """
        conn.execute("DELETE FROM project_usage")
        views = []
        for r in conn.execute(
            "SELECT id, project, block_size, head_root_id FROM volumes"
            " WHERE state='active' AND head_root_id IS NOT NULL"
        ):
            views.append((r["project"], r["block_size"], r["head_root_id"]))
        for r in conn.execute(
            "SELECT s.root_id, s.project, v.block_size FROM snapshots s"
            " JOIN volumes v ON v.id = s.volume_id"
            " WHERE s.state='active'"
        ):
            views.append((r["project"], r["block_size"], r["root_id"]))
        for project, block_size, root_id in views:
            hashes = self._view_data_hashes(self._effective_view(conn, root_id))
            self._billing_add(conn, project, hashes, block_size)

    # -- project configuration / introspection (public API) -------------- #
    def set_project_limit(
        self, name: str, quota_bytes: Optional[int]
    ) -> dict:
        """Create a project or change its byte limit (None = unlimited).

        The limit can never be lowered below the current usage; while a
        cutover/restore holds a reservation on the project the limit is briefly
        unmodifiable (503, retry) so an admitted switch can never be starved.
        """
        if not NAME_RE.match(name or ""):
            raise BadRequest(
                "project name must be 1-128 chars of [A-Za-z0-9_.-],"
                " starting alphanumeric"
            )
        if quota_bytes is not None and (
            not isinstance(quota_bytes, int)
            or isinstance(quota_bytes, bool)
            or quota_bytes < 0
        ):
            raise BadRequest("quota_bytes must be a non-negative integer or null")
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            reserved = self._project_reserved_bytes(conn, name)
            if reserved:
                conn.rollback()
                raise QuotaUnavailable(
                    f"project {name!r} is inside a migration/restore switch"
                    f" ({reserved} bytes reserved); retry shortly"
                )
            now = time.time()
            existing = conn.execute(
                "SELECT quota_bytes FROM projects WHERE name=?", (name,)
            ).fetchone()
            if existing is None:
                conn.execute(
                    "INSERT INTO projects(name, quota_bytes, created_at,"
                    " updated_at) VALUES (?, ?, ?, ?)",
                    (name, quota_bytes, now, now),
                )
            else:
                conn.execute(
                    "UPDATE projects SET quota_bytes=?, updated_at=?"
                    " WHERE name=?",
                    (quota_bytes, now, name),
                )
            if quota_bytes is not None:
                used = self._project_used_bytes(conn, name)
                if quota_bytes < used:
                    conn.rollback()
                    raise Conflict(
                        f"cannot set quota for project {name!r} to"
                        f" {quota_bytes} bytes: current usage is {used} bytes"
                    )
            conn.commit()
        except Exception:
            if conn.in_transaction:
                conn.rollback()
            raise
        finally:
            conn.close()
        return self.get_project(name)

    def get_project(self, name: str) -> dict:
        conn = self._connect()
        try:
            row = conn.execute(
                "SELECT name, quota_bytes FROM projects WHERE name=?", (name,)
            ).fetchone()
            if row is None:
                raise NotFound(f"project {name!r} is not configured on this store")
            return {
                "name": row["name"],
                "quota_bytes": row["quota_bytes"],
                "used_bytes": self._project_used_bytes(conn, name),
                "reserved_bytes": self._project_reserved_bytes(conn, name),
            }
        finally:
            conn.close()

    def list_projects(self) -> list[dict]:
        conn = self._connect()
        try:
            rows = conn.execute(
                "SELECT name FROM projects ORDER BY name"
            ).fetchall()
            return [
                self.get_project(r["name"]) for r in rows
            ]
        finally:
            conn.close()

    def assert_project_exists(self, conn: sqlite3.Connection, name: str) -> None:
        row = conn.execute(
            "SELECT 1 FROM projects WHERE name=?", (name,)
        ).fetchone()
        if row is None:
            raise BadRequest(
                f"project {name!r} is not configured on this store; set a"
                " quota for it first or omit the project to use the unlimited"
                f" {DEFAULT_PROJECT!r} project"
            )

    # -- durable switch reservations (migration cutover / group restore) - #
    def admit_reservation(
        self,
        request_id: str,
        project: str,
        kind: str,
        bytes_delta: int,
    ) -> None:
        """Durably admit the net byte growth a switch will need.

        Idempotent per (request_id, project).  A positive delta beyond the
        remaining headroom raises QuotaExceeded *before* any content moves, so
        the source volume / every group member keeps serving its original
        bytes and the operation can be retried once capacity frees up.  The
        row then pins the headroom until the switch publishes or withdraws.
        """
        if kind not in ("migration", "recovery"):
            raise BadRequest("reservation kind must be 'migration' or 'recovery'")
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            already = conn.execute(
                "SELECT 1 FROM quota_reservations WHERE request_id=?"
                " AND project=?",
                (request_id, project),
            ).fetchone()
            if already is not None:
                conn.commit()
                return
            self.assert_project_exists(conn, project)
            if bytes_delta > 0:
                prow = conn.execute(
                    "SELECT quota_bytes FROM projects WHERE name=?", (project,)
                ).fetchone()
                if prow["quota_bytes"] is not None:
                    used = self._project_used_bytes(conn, project)
                    reserved = self._project_reserved_bytes(conn, project)
                    limit = int(prow["quota_bytes"])
                    if used + reserved + bytes_delta > limit:
                        conn.rollback()
                        raise QuotaExceeded(
                            f"project {project!r} cannot admit {bytes_delta}"
                            f" bytes for {kind} {request_id!r}: used={used}"
                            f" reserved={reserved} limit={limit}"
                        )
                conn.execute(
                    "INSERT INTO quota_reservations(request_id, project, kind,"
                    " bytes, created_at) VALUES (?, ?, ?, ?, ?)",
                    (request_id, project, kind, bytes_delta, time.time()),
                )
            conn.commit()
        except Exception:
            if conn.in_transaction:
                conn.rollback()
            raise
        finally:
            conn.close()

    def release_reservations(self, request_id: str) -> None:
        """Withdraw every reservation of one switch (finalize or rollback)."""
        conn = self._connect()
        try:
            conn.execute(
                "DELETE FROM quota_reservations WHERE request_id=?",
                (request_id,),
            )
        finally:
            conn.close()

    def verify_project_ledger(self) -> dict:
        """Test/diagnostic helper: recompute expected billing from the current
        views and compare it with the maintained ledger."""
        conn = self._connect()
        try:
            expected: dict[str, dict[str, int]] = {}
            sizes: dict[tuple[str, str], int] = {}
            views = []
            for r in conn.execute(
                "SELECT project, block_size, head_root_id FROM volumes"
                " WHERE state='active' AND head_root_id IS NOT NULL"
            ):
                views.append((r["project"], r["block_size"], r["head_root_id"]))
            for r in conn.execute(
                "SELECT s.project, v.block_size, s.root_id FROM snapshots s"
                " JOIN volumes v ON v.id = s.volume_id"
                " WHERE s.state='active'"
            ):
                views.append((r["project"], r["block_size"], r["root_id"]))
            for project, block_size, root_id in views:
                for h in self._view_data_hashes(
                    self._effective_view(conn, root_id)
                ):
                    expected.setdefault(project, {})
                    expected[project][h] = expected[project].get(h, 0) + 1
                    sizes[(project, h)] = block_size
            actual = {
                (r["project"], r["block_hash"]): (r["refcount"], r["block_size"])
                for r in conn.execute(
                    "SELECT project, block_hash, refcount, block_size"
                    " FROM project_usage"
                )
            }
            exp_flat = {
                (p, h): (rc, sizes[(p, h)])
                for p, hs in expected.items()
                for h, rc in hs.items()
            }
            ok = exp_flat == actual
            return {
                "ok": ok,
                "expected_views": len(views),
                "expected_rows": len(exp_flat),
                "actual_rows": len(actual),
            }
        finally:
            conn.close()

    # ------------------------------------------------------------------ #
    # Reads
    # ------------------------------------------------------------------ #
    def _head_still_exposes(
        self,
        conn: sqlite3.Connection,
        head_root_id: Optional[str],
        block_hash: str,
        exclude_lbas: set[int],
    ) -> bool:
        """
        True iff ``head_root_id`` still effectively reads ``block_hash`` at an
        lba outside ``exclude_lbas`` (the blocks a pending write changes).

        Only rows indexed by the content hash (``ix_entries_hash``) and the
        parent chain of the one changed head are touched; the volume's logical
        address space and the other volumes/snapshots are never scanned.  This
        is what lets the write path settle billing per changed block even when
        the same content block is mapped at several lbas of the same view.
        """
        rows = conn.execute(
            "SELECT lba FROM entries WHERE hash=? AND state='data'",
            (block_hash,),
        ).fetchall()
        candidate_lbas = [r["lba"] for r in rows if r["lba"] not in exclude_lbas]
        if not candidate_lbas:
            return False
        resolved = self._resolve_entries(conn, head_root_id, candidate_lbas)
        return any(
            st == "data" and h == block_hash for st, h in resolved.values()
        )

    def _head_billing_delta(
        self,
        conn: sqlite3.Connection,
        head_root_id: Optional[str],
        changed_lbas: set[int],
        old_hashes: set[str],
        new_hashes: set[str],
    ) -> tuple[set[str], set[str]]:
        """
        Compute (hashes this head view stops exposing, hashes it starts
        exposing) for one write/discard, honouring content shared with
        unchanged lbas of the same view.
        """
        drops: set[str] = set()
        for h in old_hashes - new_hashes:
            if not self._head_still_exposes(
                conn, head_root_id, h, changed_lbas
            ):
                drops.add(h)
        adds: set[str] = set()
        for h in new_hashes - old_hashes:
            if not self._head_still_exposes(
                conn, head_root_id, h, changed_lbas
            ):
                adds.add(h)
        return drops, adds

    def _check_range(self, vol: VolumeInfo, offset: int, length: int) -> None:
        if offset < 0 or length < 0:
            raise BadRequest("offset and length must be non-negative")
        if offset > vol.size or offset + length > vol.size:
            raise BadRequest(
                f"range [{offset}, {offset + length}) exceeds volume size {vol.size}"
            )

    def read(self, vid: str, offset: int, length: int) -> bytes:
        self._guard_migration(vid, write_op=False)
        if length == 0:
            self.get_volume(vid)  # existence/deleted check
            return b""
        vol = self.get_volume(vid)
        self._check_range(vol, offset, length)
        bs = vol.block_size
        first = offset // bs
        last = (offset + length - 1) // bs
        lbas = list(range(first, last + 1))

        # Read protocol, protected by a process-wide shared flock barrier:
        #   1. resolve the mapping inside a read-only transaction on one
        #      consistent WAL snapshot, so a concurrent GC can never expose a
        #      half-compacted parent chain;
        #   2. open every payload under its per-block shared flock.
        # GC cannot run its compaction while any reader holds the shared
        # barrier, so a read that has started always finishes against data
        # that still exists (the requirement that in-flight reads complete
        # even when the object is concurrently deleted).  This is flock-only
        # and never blocks the SQLite writer.
        for attempt in range(3):
            with self.read_barrier():
                conn = self._connect()
                try:
                    conn.execute("BEGIN")
                    resolved = self._resolve_entries(
                        conn, vol.head_root_id, lbas
                    )
                    needed = sorted(
                        {h for (state, h) in resolved.values() if state == "data"}
                    )
                    conn.commit()
                finally:
                    if conn.in_transaction:
                        conn.rollback()
                    conn.close()

                if not needed:
                    return self._assemble(
                        {}, offset, length, bs, first, last, resolved
                    )
                try:
                    blocks: dict[str, bytes] = {}
                    for h in set(needed):
                        blocks[h] = self._read_block_pinned(h)
                except FileNotFoundError:
                    if attempt < 2:
                        continue
                    raise Conflict("block vanished during read; retry")
                return self._assemble(
                    blocks, offset, length, bs, first, last, resolved
                )
        raise Conflict("read failed after retry")

    def _read_block_pinned(self, block_hash: str) -> bytes:
        path = self.block_path(block_hash)
        lock_fd = os.open(
            self.lock_path(f"block-{block_hash}.lock"),
            os.O_RDWR | os.O_CREAT,
            0o600,
        )
        try:
            fcntl.flock(lock_fd, fcntl.LOCK_SH)
            with open(path, "rb") as f:
                data = f.read()
            if hashlib.sha256(data).hexdigest() != block_hash:
                raise Conflict(f"checksum mismatch for block {block_hash}")
            return data
        finally:
            fcntl.flock(lock_fd, fcntl.LOCK_UN)
            os.close(lock_fd)

    @staticmethod
    def _assemble(
        blocks: dict[str, bytes],
        offset: int,
        length: int,
        bs: int,
        first: int,
        last: int,
        resolved: dict[int, tuple[str, str]],
    ) -> bytes:
        out = bytearray(length)
        for lba in range(first, last + 1):
            state, h = resolved[lba]
            block_start = lba * bs
            s = max(offset, block_start) - block_start
            e = min(offset + length, block_start + bs) - block_start
            if state == "data":
                data = blocks[h]
                out[
                    block_start + s - offset: block_start + e - offset
                ] = data[s:e]
            # zero state / implicit zero: leave the zero bytes
        return bytes(out)

    # ------------------------------------------------------------------ #
    # Writes (atomic, possibly multi-block)
    # ------------------------------------------------------------------ #
    def write(self, vid: str, offset: int, data: bytes) -> int:
        self._guard_migration(vid, write_op=True)
        vol = self.get_volume(vid)
        length = len(data)
        self._check_range(vol, offset, length)
        if length == 0:
            return 0
        bs = vol.block_size
        first = offset // bs
        last = (offset + length - 1) // bs
        lbas = list(range(first, last + 1))

        with self.lease("write") as rid, self.volume_lock(vid):
            conn = self._connect()
            staged_hashes: list[str] = []
            try:
                conn.execute("BEGIN IMMEDIATE")
                row = self._get_volume_row(conn, vid)
                head = row["head_root_id"]
                project = row["project"] or DEFAULT_PROJECT
                old = self._resolve_entries(conn, head, lbas)
                # Read old payloads needed for partial-block overwrites.
                old_payload: dict[int, bytes] = {}
                needed = sorted({h for (s, h) in old.values() if s == "data"})
                if needed:
                    self._pin_blocks(conn, rid, needed)
                    for h in needed:
                        payload = self._read_block_pinned(h)
                        for lba, (s, hh) in old.items():
                            if s == "data" and hh == h:
                                old_payload[lba] = payload
                    self._unpin_blocks(conn, rid, needed)

                # Build new block contents (in memory; nothing is billed or
                # durably referenced yet).
                new_entries: list[tuple[int, str, str]] = []
                new_payloads: dict[str, bytes] = {}
                for lba in lbas:
                    block_start = lba * bs
                    buf = bytearray(old_payload.get(lba, b"\x00" * bs))
                    s = max(offset, block_start) - block_start
                    e = min(offset + length, block_start + bs) - block_start
                    src_s = block_start + s - offset
                    buf[s:e] = data[src_s: src_s + (e - s)]
                    payload = bytes(buf)
                    if not any(payload):
                        new_entries.append((lba, "zero", ""))
                        continue
                    h = hashlib.sha256(payload).hexdigest()
                    new_entries.append((lba, "data", h))
                    new_payloads[h] = payload

                # Quota settlement touches only the changed blocks' hashes and
                # this project's ledger/reservation rows - never the other
                # volumes, snapshots or the logical address space.  The whole
                # write is judged on its fully-computed net effect: a
                # QuotaExceeded rolls the transaction back, so bytes and
                # billing both stay exactly as they were.
                old_hashes = {h for (st, h) in old.values() if st == "data"}
                new_hashes = set(new_payloads)
                drops, adds = self._head_billing_delta(
                    conn, head, set(lbas), old_hashes, new_hashes
                )
                self._billing_drop(conn, project, drops)
                self._check_headroom(conn, project, adds, bs)
                # Admitted: stage only the blocks not already on disk.
                for h, payload in new_payloads.items():
                    target = self.block_path(h)
                    if not os.path.exists(target):
                        # Pin first: GC must not reap a staged file before the
                        # metadata transaction below commits.
                        self._pin_blocks(conn, rid, [h])
                        staged_hashes.append(h)
                        tmp_path = os.path.join(
                            self.tmp_dir,
                            f"{rid}-staging-{h}-{uuid.uuid4().hex}",
                        )
                        fd = os.open(
                            tmp_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600
                        )
                        try:
                            os.write(fd, payload)
                            fsync_file(fd)
                        finally:
                            os.close(fd)
                        os.makedirs(os.path.dirname(target), exist_ok=True)
                        os.rename(tmp_path, target)
                        fsync_dir(os.path.dirname(target))
                self._billing_add(conn, project, adds, bs)

                # Single metadata transaction: new root version + entries +
                # head flip.  Commit makes the whole write visible atomically.
                new_root = uuid.uuid4().hex
                conn.execute(
                    "INSERT INTO roots(id, volume_id, parent_id, created_at)"
                    " VALUES (?, ?, ?, ?)",
                    (new_root, vid, head, time.time()),
                )
                conn.executemany(
                    "INSERT INTO entries(root_id, lba, state, hash) VALUES (?, ?, ?, ?)",
                    [(new_root, lba, state, h) for lba, state, h in new_entries],
                )
                conn.execute(
                    "UPDATE volumes SET head_root_id=? WHERE id=?", (new_root, vid)
                )
                # Drop staging pins inside the same transaction so the write
                # never needs a second writer connection (no lock contention).
                if staged_hashes:
                    self._unpin_blocks(conn, rid, staged_hashes)
                conn.commit()
                return length
            except Exception:
                conn.rollback()
                # Rollback also removes the pin rows and every ledger change.
                # Staged payload files stay on disk as unreferenced garbage,
                # reaped by GC or by startup reconciliation (the write lease is
                # dead on crash); they were never billed.
                raise
            finally:
                conn.close()

    # ------------------------------------------------------------------ #
    # Discard (whole-block zeroing that masks parent data)
    # ------------------------------------------------------------------ #
    def discard(self, vid: str, offset: int, length: int) -> int:
        self._guard_migration(vid, write_op=True)
        vol = self.get_volume(vid)
        self._check_range(vol, offset, length)
        bs = vol.block_size
        if offset % bs != 0 or length % bs != 0:
            raise BadRequest("discard offset and length must be block-aligned")
        if length == 0:
            return 0
        first = offset // bs
        last = (offset + length - 1) // bs
        lbas = list(range(first, last + 1))

        with self.volume_lock(vid):
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                row = self._get_volume_row(conn, vid)
                head = row["head_root_id"]
                project = row["project"] or DEFAULT_PROJECT
                # Zeroing can only free billing: release the data blocks the
                # masked lbas were effectively reading unless the same content
                # stays visible at an unchanged lba of this head.  A discard
                # never grows usage, so it is admitted even at/over the limit.
                old = self._resolve_entries(conn, head, lbas)
                old_hashes = {h for (st, h) in old.values() if st == "data"}
                if old_hashes:
                    drops, _adds = self._head_billing_delta(
                        conn, head, set(lbas), old_hashes, set()
                    )
                    self._billing_drop(conn, project, drops)
                new_root = uuid.uuid4().hex
                conn.execute(
                    "INSERT INTO roots(id, volume_id, parent_id, created_at)"
                    " VALUES (?, ?, ?, ?)",
                    (new_root, vid, head, time.time()),
                )
                # Explicit zero tombstones: parent chain lookup stops here,
                # so parent data can never reappear.
                conn.executemany(
                    "INSERT INTO entries(root_id, lba, state, hash) VALUES (?, ?, 'zero', '')",
                    [(new_root, lba) for lba in lbas],
                )
                conn.execute(
                    "UPDATE volumes SET head_root_id=? WHERE id=?", (new_root, vid)
                )
                conn.commit()
                return length
            except Exception:
                conn.rollback()
                raise
            finally:
                conn.close()

    # ------------------------------------------------------------------ #
    # Garbage collection
    # ------------------------------------------------------------------ #
    def _prune_dead_leases(self, conn: sqlite3.Connection) -> tuple[int, int]:
        dead_reads = 0
        dead_writes = 0
        rows = conn.execute("SELECT id, lease_kind FROM readers").fetchall()
        for r in rows:
            if not self._lease_alive(r["id"]):
                conn.execute("DELETE FROM pins WHERE reader_id=?", (r["id"],))
                conn.execute("DELETE FROM readers WHERE id=?", (r["id"],))
                with contextlib.suppress(OSError):
                    os.unlink(self.lock_path(f"reader-{r['id']}.lock"))
                if r["lease_kind"] == "write":
                    dead_writes += 1
                else:
                    dead_reads += 1
        return dead_reads, dead_writes

    def _reachable_closure(
        self, conn: sqlite3.Connection
    ) -> tuple[set[str], set[str], set[str]]:
        """
        Return (reachable root ids, reachable data-block hashes, pin hashes).

        Two kinds of frontier:
          * snapshot roots are frozen point-in-time anchors: their whole
            parent chain is retained, because a clone may be created from them
            at any moment;
          * live volume heads only need *themselves*: older versions along the
            chain that are not pinned by a snapshot boundary are private
            history and may be compacted away.  Traversal stops descending as
            soon as a snapshot-anchored subtree is entered (it is covered by
            the snapshot frontier anyway).
        """
        snap_roots = {
            r["root_id"] for r in conn.execute(
                "SELECT root_id FROM snapshots WHERE state='active'"
            )
        }
        # Volume-group recovery point anchors behave exactly like snapshot
        # anchors: their frozen root's whole parent subtree must survive, even
        # after the volume head moves on, snapshots are deleted or GC runs.
        recovery_roots = {
            r["root_id"] for r in conn.execute(
                "SELECT root_id FROM recovery_roots"
            )
        }
        # Every root that is itself a snapshot root (clones' parents) is an
        # explicit anchor: its full parent subtree must be retained.
        anchors = set(snap_roots) | recovery_roots
        head_roots = [
            r["head_root_id"]
            for r in conn.execute(
                "SELECT head_root_id FROM volumes"
                " WHERE state='active' AND head_root_id IS NOT NULL"
            )
        ]
        reachable_roots: set[str] = {"__empty__"}

        # Phase 1: anchors retain their complete parent subtree.
        stack = list(anchors)
        while stack:
            cur = stack.pop()
            if cur in reachable_roots:
                continue
            reachable_roots.add(cur)
            parent = conn.execute(
                "SELECT parent_id FROM roots WHERE id=?", (cur,)
            ).fetchone()
            if parent and parent["parent_id"]:
                stack.append(parent["parent_id"])

        # Phase 2: a live volume retains exactly its current head root.
        # Ancestors not pinned by an anchor are private history.  Before they
        # are deleted, _compact_roots materialises into the head every entry
        # the head still needs from that chain, so reads stay byte-identical.
        for head in head_roots:
            reachable_roots.add(head)
        hashes: set[str] = set()
        if reachable_roots:
            marks = ",".join("?" for _ in reachable_roots)
            for r in conn.execute(
                f"SELECT DISTINCT hash FROM entries WHERE state='data' AND root_id IN ({marks})",
                tuple(reachable_roots),
            ):
                hashes.add(r["hash"])
        pins = {
            r["hash"]
            for r in conn.execute("SELECT DISTINCT hash FROM pins WHERE hash != ''")
        }
        # Blocks staged for an in-flight migration are not referenced by any
        # entry yet (the hidden volume is only published at cutover), so the
        # durable migration pins keep them reachable for GC purposes.
        migration_pins = {
            r["hash"]
            for r in conn.execute(
                "SELECT DISTINCT hash FROM migration_pins WHERE hash != ''"
            )
        }
        return reachable_roots, hashes, pins | migration_pins

    def _scan_block_files(self) -> set[str]:
        found: set[str] = set()
        for shard in sorted(os.listdir(self.blocks_dir)):
            d = os.path.join(self.blocks_dir, shard)
            if not os.path.isdir(d) or len(shard) != 2:
                continue
            for name in os.listdir(d):
                if len(name) == 64:
                    found.add(name)
        return found

    def _reap_block(self, block_hash: str) -> str:
        """'reaped', 'busy' (live reader), 'referenced' or 'missing'."""
        lock_fd = os.open(
            self.lock_path(f"block-{block_hash}.lock"),
            os.O_RDWR | os.O_CREAT,
            0o600,
        )
        try:
            try:
                fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError as exc:
                if exc.errno in (errno.EAGAIN, errno.EACCES):
                    return "busy"
                raise
            # Under the exclusive lock no reader can be opening this file.
            # Re-check live metadata: a concurrent writer may have referenced
            # this content-addressed block after the GC snapshot was taken,
            # or an in-flight migration may be staging it.
            conn = self._connect()
            try:
                referenced = conn.execute(
                    "SELECT 1 FROM entries WHERE hash=? LIMIT 1",
                    (block_hash,),
                ).fetchone()
                if not referenced:
                    referenced = conn.execute(
                        "SELECT 1 FROM migration_pins WHERE hash=? LIMIT 1",
                        (block_hash,),
                    ).fetchone()
            finally:
                conn.close()
            if referenced:
                return "referenced"
            src = self.block_path(block_hash)
            try:
                trash_path = os.path.join(self.trash_dir, f"{block_hash}-{uuid.uuid4().hex}")
                os.rename(src, trash_path)
                fsync_dir(os.path.dirname(src))
                fsync_dir(self.trash_dir)
            except FileNotFoundError:
                return "missing"
            try:
                os.unlink(trash_path)
                fsync_dir(self.trash_dir)
            except FileNotFoundError:
                pass
            with contextlib.suppress(OSError):
                os.unlink(self.lock_path(f"block-{block_hash}.lock"))
            return "reaped"
        finally:
            with contextlib.suppress(OSError):
                fcntl.flock(lock_fd, fcntl.LOCK_UN)
            os.close(lock_fd)

    def gc(self) -> GcReport:
        """Run garbage collection, serialising across processes via gc.lock."""
        with self.gc_lock(blocking=True):
            return self._gc_locked()

    def _gc_locked(self) -> GcReport:
        """GC body.  Caller MUST already hold gc_lock (a single flock fd);
        this method never re-acquires it, avoiding a same-process flock
        self-deadlock across different file descriptors."""
        # Exclusive read barrier: wait for every in-flight read to finish
        # its resolution+open before mutating the root DAG, and keep new
        # readers out for this short metadata transaction.  File reaping
        # below still uses per-block locks, so reads resume immediately.
        with self._flock(self.read_barrier_path, exclusive=True):
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                stale_reads, stale_writes = self._prune_dead_leases(conn)
                reachable_roots, reachable_hashes, pin_hashes = (
                    self._reachable_closure(conn)
                )
                reachable_roots.add("__empty__")

                all_roots = {r["id"] for r in conn.execute("SELECT id FROM roots")}
                dead_roots = all_roots - reachable_roots
                compacted = self._compact_roots(
                    conn, dead_roots, reachable_roots
                )

                # Recompute reachability after compaction: folded entries
                # now live on retained roots, so any hash only carried by
                # removed roots drops out of the reachable set.
                reachable_roots2, reachable_hashes, pin_hashes = (
                    self._reachable_closure(conn)
                )
                conn.commit()
            finally:
                conn.close()

        on_disk = self._scan_block_files()
        # pin_hashes includes both write-lease pins and durable migration
        # pins, so blocks staged for an in-flight migration are never reaped
        # before the hidden target volume references them.
        unreachable = on_disk - reachable_hashes - pin_hashes
        reaped = busy = 0
        for h in sorted(unreachable):
            outcome = self._reap_block(h)
            if outcome == "reaped":
                reaped += 1
            elif outcome in ("busy", "referenced"):
                busy += 1

        tmp_reaped = self._reap_tmp()
        migration_tmp_reaped = self._reap_migration_tmp()
        trash_reaped = self._empty_trash()

        conn = self._connect()
        try:
            conn.execute(
                "INSERT INTO gc_jobs(started_at, finished_at, reaped, detail)"
                " VALUES (?, ?, ?, ?)",
                (
                    time.time(),
                    time.time(),
                    reaped,
                    f"unreachable={len(unreachable)} pinned={len(pin_hashes)} "
                    f"roots_removed={len(dead_roots)} compacted={compacted} "
                    f"tmp={tmp_reaped} trash={trash_reaped}",
                ),
            )
        finally:
            conn.close()

        return GcReport(
            scanned=len(on_disk),
            unreachable=len(unreachable),
            reaped=reaped,
            busy=busy,
            pinned=len(pin_hashes),
            stale_readers=stale_reads,
            stale_leases=stale_writes,
            tmp_reaped=tmp_reaped,
            trash_reaped=trash_reaped,
        )

    def _compact_roots(
        self,
        conn: sqlite3.Connection,
        dead_roots: set[str],
        reachable_roots: set[str],
    ) -> int:
        """
        Remove unreachable roots while preserving every retained root's read
        semantics.

        For each retained root R, walk its parent chain across consecutive
        dead roots, collecting the *effective* entries those dead ancestors
        provided (an ancestor contributes only lbas that R and every nearer
        ancestor leave undefined).  Materialise those entries directly on R,
        then repoint R at the nearest surviving ancestor.  Afterwards every
        dead root can be deleted; resolution of (R, lba) is byte-identical.
        """
        if not dead_roots:
            return 0
        compacted = 0
        # Retained roots that have (or may have) a dead parent.
        candidates = conn.execute(
            "SELECT id, parent_id FROM roots WHERE parent_id IS NOT NULL"
        ).fetchall()
        for cand in candidates:
            child = cand["id"]
            if child in dead_roots:
                continue
            # Walk the dead-ancestor chain nearest-first.
            cur = cand["parent_id"]
            defined = {
                r["lba"]
                for r in conn.execute(
                    "SELECT lba FROM entries WHERE root_id=?", (child,)
                )
            }
            new_parent = None
            while cur is not None:
                if cur not in dead_roots:
                    new_parent = cur  # nearest surviving ancestor
                    break
                for r in conn.execute(
                    "SELECT lba, state, hash FROM entries WHERE root_id=?",
                    (cur,),
                ):
                    if r["lba"] not in defined:
                        conn.execute(
                            "INSERT INTO entries(root_id, lba, state, hash)"
                            " VALUES (?, ?, ?, ?)",
                            (child, r["lba"], r["state"], r["hash"]),
                        )
                        defined.add(r["lba"])
                prow = conn.execute(
                    "SELECT parent_id FROM roots WHERE id=?", (cur,)
                ).fetchone()
                cur = prow["parent_id"] if prow else None
            # A chain that runs out of ancestors terminates at the shared
            # empty anchor, never at a dangling NULL pointer.
            if new_parent is None:
                new_parent = "__empty__"
            if cand["parent_id"] != new_parent:
                conn.execute(
                    "UPDATE roots SET parent_id=? WHERE id=?",
                    (new_parent, child),
                )
                compacted += 1

        for d in dead_roots:
            conn.execute("DELETE FROM entries WHERE root_id=?", (d,))
            conn.execute("DELETE FROM roots WHERE id=?", (d,))
        return compacted

    def _reap_tmp(self, max_age: float = 3600.0) -> int:
        """Remove staged files. Young files of live writers are lease-pinned
        via the pins table; anything older than max_age is from a dead writer
        regardless of age bookkeeping.  Migration staging files live in the
        tmp/migration subdirectory and are handled separately."""
        now = time.time()
        count = 0
        conn = self._connect()
        try:
            live_writers = {
                r["id"]
                for r in conn.execute(
                    "SELECT id FROM readers WHERE lease_kind='write'"
                )
            }
            pin_hashes = {r["hash"] for r in conn.execute("SELECT DISTINCT hash FROM pins")}
        finally:
            conn.close()
        for name in os.listdir(self.tmp_dir):
            path = os.path.join(self.tmp_dir, name)
            if not os.path.isfile(path):
                # subdirectories (e.g. tmp/migration) are not write staging
                continue
            try:
                age = now - os.stat(path).st_mtime
                parts = name.split("-")
                owner = parts[0] if parts else ""
                h = parts[2] if len(parts) >= 3 else ""
                protected = owner in live_writers and (h in pin_hashes or age < max_age)
                if protected:
                    continue
                os.unlink(path)
                count += 1
            except FileNotFoundError:
                continue
        if count:
            fsync_dir(self.tmp_dir)
        return count

    def _reap_migration_tmp(self) -> int:
        """
        Remove orphaned migration staging files.

        A staging file is garbage only when its block hash is referenced by no
        live migration pin and no metadata entry — i.e. the migration that
        created it was cancelled or died before publishing.  Files still
        protected by migration_pins are always retained.
        """
        if not os.path.isdir(self.migration_tmp_dir):
            return 0
        conn = self._connect()
        try:
            pinned = {
                r["hash"]
                for r in conn.execute(
                    "SELECT DISTINCT hash FROM migration_pins"
                )
            }
            referenced = {
                r["hash"]
                for r in conn.execute(
                    "SELECT DISTINCT hash FROM entries WHERE state='data'"
                )
            }
        finally:
            conn.close()
        count = 0
        for name in os.listdir(self.migration_tmp_dir):
            # name format: <request_id>-<hash>-<uuid>; the hash is the middle
            # token, but derive defensively by matching a 64-hex substring.
            hashes = [p for p in name.split("-") if len(p) == 64]
            h = hashes[0] if hashes else ""
            if h and (h in pinned or h in referenced):
                continue
            try:
                os.unlink(os.path.join(self.migration_tmp_dir, name))
                count += 1
            except FileNotFoundError:
                continue
        if count:
            fsync_dir(self.migration_tmp_dir)
        return count

    def _empty_trash(self) -> int:
        count = 0
        for name in os.listdir(self.trash_dir):
            try:
                os.unlink(os.path.join(self.trash_dir, name))
                count += 1
            except FileNotFoundError:
                continue
        if count:
            fsync_dir(self.trash_dir)
        return count

    # ------------------------------------------------------------------ #
    # Startup reconciliation (crash recovery)
    # ------------------------------------------------------------------ #
    def reconcile(self) -> None:
        """
        Re-establish invariants after an unclean shutdown:
        * dead leases lose their pins (their lock files are not held);
        * tmp/ files with no live writer are garbage;
        * trash/ files are leftovers of interrupted reaps and are removed;
        * block files referenced by metadata but missing would be a bug —
          verify() reports them; unreferenced block files wait for GC.
        """
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            self._prune_dead_leases(conn)
            conn.commit()
        finally:
            conn.close()
        self._reap_tmp(max_age=0.0)
        self._reap_migration_tmp()
        self._empty_trash()
        fsync_dir(self.tmp_dir)
        fsync_dir(self.migration_tmp_dir)
        fsync_dir(self.trash_dir)

    # ------------------------------------------------------------------ #
    # Introspection / verification
    # ------------------------------------------------------------------ #
    def stats(self) -> dict:
        conn = self._connect()
        try:
            vol = conn.execute(
                "SELECT COUNT(*) c FROM volumes WHERE state='active'"
            ).fetchone()["c"]
            snap = conn.execute(
                "SELECT COUNT(*) c FROM snapshots WHERE state='active'"
            ).fetchone()["c"]
            roots = conn.execute("SELECT COUNT(*) c FROM roots").fetchone()["c"]
            entries = conn.execute("SELECT COUNT(*) c FROM entries").fetchone()["c"]
            readers = conn.execute("SELECT COUNT(*) c FROM readers").fetchone()["c"]
            recovery_anchors = conn.execute(
                "SELECT COUNT(*) c FROM recovery_roots"
            ).fetchone()["c"]
            recovery_switches = conn.execute(
                "SELECT COUNT(*) c FROM recovery_switches"
            ).fetchone()["c"]
            block_files = len(self._scan_block_files())
            tmp_files = sum(
                1 for n in os.listdir(self.tmp_dir)
                if os.path.isfile(os.path.join(self.tmp_dir, n))
            )
            migration_tmp_files = (
                len(os.listdir(self.migration_tmp_dir))
                if os.path.isdir(self.migration_tmp_dir)
                else 0
            )
            trash_files = len(os.listdir(self.trash_dir))
            return {
                "active_volumes": vol,
                "active_snapshots": snap,
                "roots": roots,
                "entries": entries,
                "live_readers": readers,
                "recovery_anchors": recovery_anchors,
                "recovery_switches": recovery_switches,
                "block_files": block_files,
                "tmp_files": tmp_files,
                "migration_tmp_files": migration_tmp_files,
                "trash_files": trash_files,
            }
        finally:
            conn.close()

    def verify(self) -> dict:
        """Check every reachable entry's payload exists and matches its hash."""
        conn = self._connect()
        try:
            reachable_roots, hashes, _ = self._reachable_closure(conn)
        finally:
            conn.close()
        missing: list[str] = []
        corrupt: list[str] = []
        for h in sorted(hashes):
            path = self.block_path(h)
            if not os.path.exists(path):
                missing.append(h)
                continue
            with open(path, "rb") as f:
                if hashlib.sha256(f.read()).hexdigest() != h:
                    corrupt.append(h)
        return {
            "ok": not missing and not corrupt,
            "reachable_blocks": len(hashes),
            "missing": missing,
            "corrupt": corrupt,
        }

    def close(self) -> None:
        """Release per-process resources.

        A Store currently holds no persistent connection (every operation
        opens and closes its own SQLite connection), so closing is a no-op;
        keeping the method lets migration code treat stores uniformly and
        future connection pooling slot in here.
        """
        return None

    # ------------------------------------------------------------------ #
    # Online migration support (driven by blockvault.migration)
    # ------------------------------------------------------------------ #
    def create_hidden_volume(
        self,
        volume_id: str,
        name: str,
        size: int,
        block_size: int,
        project: str = DEFAULT_PROJECT,
    ) -> None:
        """Create the target-side, API-invisible 'migrating' volume row.

        The hidden copy keeps the source volume's project so the cutover is
        admitted against that project's quota in the target directory.  A
        hidden volume has no head and therefore no billing of its own until
        cutover publishes it.
        """
        now = time.time()
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            self.assert_project_exists(conn, project)
            conn.execute(
                "INSERT INTO volumes(id, name, block_size, size, state,"
                " head_root_id, created_at, project) VALUES (?, ?, ?, ?, ?,"
                " NULL, ?, ?)",
                (
                    volume_id,
                    name,
                    block_size,
                    size,
                    VOL_STATE_MIGRATING,
                    now,
                    project,
                ),
            )
            conn.commit()
        except Exception:
            if conn.in_transaction:
                conn.rollback()
            raise
        finally:
            conn.close()

    def delete_hidden_volume(self, volume_id: str) -> None:
        """Remove a hidden migration copy and its private roots/entries."""
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute(
                "SELECT state, head_root_id FROM volumes WHERE id=?",
                (volume_id,),
            ).fetchone()
            if row is None:
                conn.rollback()
                return
            if row["state"] != VOL_STATE_MIGRATING:
                conn.rollback()
                raise Conflict(
                    f"volume {volume_id!r} is not a hidden migration copy"
                )
            # The hidden volume owns a private root chain (created at publish
            # time); remove it explicitly.  Before publish head_root_id is
            # NULL and there is nothing beyond the volume row.
            head = row["head_root_id"]
            if head is not None:
                stack = [head]
                seen: set[str] = set()
                while stack:
                    cur = stack.pop()
                    if cur in seen or cur == "__empty__":
                        continue
                    seen.add(cur)
                    conn.execute(
                        "DELETE FROM entries WHERE root_id=?", (cur,)
                    )
                    prow = conn.execute(
                        "SELECT parent_id FROM roots WHERE id=?", (cur,)
                    ).fetchone()
                    conn.execute("DELETE FROM roots WHERE id=?", (cur,))
                    if prow is not None and prow["parent_id"]:
                        stack.append(prow["parent_id"])
            conn.execute("DELETE FROM volumes WHERE id=?", (volume_id,))
            conn.execute(
                "INSERT INTO gc_jobs(started_at) VALUES (?)", (time.time(),)
            )
            conn.commit()
        except Exception:
            if conn.in_transaction:
                conn.rollback()
            raise
        finally:
            conn.close()

    def add_migration_pin(self, request_id: str, block_hash: str) -> None:
        conn = self._connect()
        try:
            conn.execute(
                "INSERT OR IGNORE INTO migration_pins(request_id, hash,"
                " created_at) VALUES (?, ?, ?)",
                (request_id, block_hash, time.time()),
            )
        finally:
            conn.close()

    def clear_migration_pins(self, request_id: str) -> None:
        conn = self._connect()
        try:
            conn.execute(
                "DELETE FROM migration_pins WHERE request_id=?", (request_id,)
            )
        finally:
            conn.close()

    def block_present_and_valid(self, block_hash: str) -> bool:
        """True iff the immutable block exists locally and matches its hash."""
        if not block_hash:
            return False
        path = self.block_path(block_hash)
        if not os.path.exists(path):
            return False
        try:
            with open(path, "rb") as f:
                return hashlib.sha256(f.read()).hexdigest() == block_hash
        except OSError:
            return False

    def ingest_block(self, request_id: str, block_hash: str, payload: bytes) -> None:
        """
        Durably stage one transferred block, idempotently.

        The payload is verified against its content hash, written through
        tmp/ + fsync + atomic rename exactly like a local write, and protected
        by a durable migration pin until the volume is published.  A retry
        after a crash re-validates the existing file and moves no payload.
        """
        if hashlib.sha256(payload).hexdigest() != block_hash:
            raise BadRequest(
                f"transferred block checksum mismatch (want {block_hash})"
            )
        if self._ingest_delay:
            time.sleep(self._ingest_delay)
        target = self.block_path(block_hash)
        if not self.block_present_and_valid(block_hash):
            # Pin before any byte lands in tmp/migration: GC's migration-tmp
            # sweep treats a staging file whose hash is migration-pinned as
            # protected, so there is no unprotected window at all.
            self.add_migration_pin(request_id, block_hash)
            tmp_path = os.path.join(
                self.migration_tmp_dir,
                f"{request_id}-{block_hash}-{uuid.uuid4().hex}",
            )
            fd = os.open(
                tmp_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600
            )
            try:
                os.write(fd, payload)
                fsync_file(fd)
            finally:
                os.close(fd)
            os.makedirs(os.path.dirname(target), exist_ok=True)
            os.rename(tmp_path, target)
            fsync_dir(os.path.dirname(target))
        # Re-assert the durable pin on every ingest (including the
        # already-present fast path) so a concurrent GC can never observe the
        # block file without its protection, even when this block was first
        # staged by an earlier pass whose pin insert raced with GC.
        self.add_migration_pin(request_id, block_hash)

    def assert_migration_pins(self, request_id: str, hashes: list[str]) -> None:
        """Idempotently (re)assert durable pins for a whole transfer set."""
        if not hashes:
            return
        now = time.time()
        conn = self._connect()
        try:
            conn.executemany(
                "INSERT OR IGNORE INTO migration_pins(request_id, hash,"
                " created_at) VALUES (?, ?, ?)",
                [(request_id, h, now) for h in hashes],
            )
        finally:
            conn.close()

    def publish_migrated_volume(
        self,
        request_id: str,
        volume_id: str,
        name: str,
        size: int,
        block_size: int,
        entries: list[tuple[int, str, str]],
    ) -> None:
        """
        Turn the hidden copy into a normal active volume.

        A single self-contained root holds the *effective* content of the
        source head (every lba materialised, explicit zeros included), so the
        target never needs a cross-store parent chain.  The whole flip is one
        SQLite transaction; its block payloads are already crash-safe on disk
        and migration-pinned.
        """
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute(
                "SELECT * FROM volumes WHERE id=?", (volume_id,)
            ).fetchone()
            if row is None:
                raise NotFound(
                    f"hidden volume {volume_id!r} vanished before publish"
                )
            if row["state"] == VOL_STATE_ACTIVE:
                # Idempotent retry of an already-finished cutover: do not
                # overwrite anything written after the takeover.  A crash could
                # have left this request's target reservation in place between
                # the publish commit and its cleanup, so withdraw it now.
                conn.execute(
                    "DELETE FROM quota_reservations WHERE request_id=?",
                    (request_id,),
                )
                conn.commit()
                return
            if row["state"] != VOL_STATE_MIGRATING:
                conn.rollback()
                raise Conflict(
                    f"volume {volume_id!r} in unexpected state {row['state']!r}"
                )
            project = (
                row["project"]
                if "project" in row.keys() and row["project"]
                else DEFAULT_PROJECT
            )
            # Every data hash must be locally present and valid before the
            # metadata can reference it (same ordering rule as local writes).
            data_hashes = set()
            for lba, state, h in entries:
                if state == "data":
                    data_hashes.add(h)
                    if not self.block_present_and_valid(h):
                        raise BadRequest(
                            f"block {h} for lba {lba} missing at publish"
                        )
            new_root = uuid.uuid4().hex
            conn.execute(
                "INSERT INTO roots(id, volume_id, parent_id, created_at)"
                " VALUES (?, ?, '__empty__', ?)",
                (new_root, volume_id, time.time()),
            )
            conn.executemany(
                "INSERT INTO entries(root_id, lba, state, hash)"
                " VALUES (?, ?, ?, ?)",
                [(new_root, lba, state, h) for lba, state, h in entries],
            )
            conn.execute(
                "UPDATE volumes SET state='active', head_root_id=? WHERE id=?",
                (new_root, volume_id),
            )
            # The takeover becomes a real billing view in the target project.
            # Blocks deduped against existing target views only gain a
            # refcount (zero extra bytes); genuinely new blocks were admitted
            # up front by the cutover reservation, which is consumed here so
            # other switches/writers cannot have stolen the headroom.
            self._billing_add(conn, project, data_hashes, block_size)
            prow = conn.execute(
                "SELECT quota_bytes FROM projects WHERE name=?", (project,)
            ).fetchone()
            if prow is not None and prow["quota_bytes"] is not None:
                used = self._project_used_bytes(conn, project)
                other_reserved = conn.execute(
                    "SELECT COALESCE(SUM(bytes), 0) AS b FROM quota_reservations"
                    " WHERE project=? AND request_id<>?",
                    (project, request_id),
                ).fetchone()["b"]
                if used + int(other_reserved) > int(prow["quota_bytes"]):
                    # Defensive: admission was durable before any content moved,
                    # so this should be unreachable unless the ledger was
                    # hand-edited.  Withdraw safely instead of overcommitting.
                    raise QuotaExceeded(
                        f"publishing migration {request_id!r} would exceed"
                        f" project {project!r} quota"
                    )
            conn.execute(
                "DELETE FROM quota_reservations WHERE request_id=? AND project=?",
                (request_id, project),
            )
            # The pins have served their purpose: the entries now anchor the
            # blocks through normal reachability.
            conn.execute(
                "DELETE FROM migration_pins WHERE request_id=?", (request_id,)
            )
            conn.commit()
        except Exception:
            if conn.in_transaction:
                conn.rollback()
            raise
        finally:
            conn.close()

    def mark_volume_migrated_away(self, volume_id: str) -> None:
        """Source-side handover: the bytes now live in the target store."""
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute(
                "SELECT * FROM volumes WHERE id=?", (volume_id,)
            ).fetchone()
            if row is None:
                raise NotFound(f"volume {volume_id!r} does not exist")
            if row["state"] == VOL_STATE_MIGRATED:
                conn.rollback()
                return
            if row["state"] != VOL_STATE_ACTIVE:
                conn.rollback()
                raise Conflict(
                    f"volume {volume_id!r} cannot migrate from state "
                    f"{row['state']!r}"
                )
            # The source stops billing this head view.  Its surviving snapshots
            # keep their own references, so blocks they still expose stay
            # charged in the same project and directory.  The migration's
            # source-side reservation (if any) is withdrawn with the handover.
            if row["head_root_id"] is not None:
                project = row["project"] or DEFAULT_PROJECT
                view = self._effective_view(conn, row["head_root_id"])
                self._billing_drop(
                    conn, project, self._view_data_hashes(view)
                )
            conn.execute(
                "UPDATE volumes SET state=?, deleted_at=?, head_root_id=NULL"
                " WHERE id=?",
                (VOL_STATE_MIGRATED, time.time(), volume_id),
            )
            # Its private history becomes GC-able; snapshot anchors stay.
            conn.execute(
                "INSERT INTO gc_jobs(started_at) VALUES (?)", (time.time(),)
            )
            conn.commit()
        except Exception:
            if conn.in_transaction:
                conn.rollback()
            raise
        finally:
            conn.close()

    # ------------------------------------------------------------------ #
    # Volume-group recovery support (driven by blockvault.recovery)
    # ------------------------------------------------------------------ #
    def recovery_guard_path(self, volume_id: str) -> str:
        return self.lock_path(f"recovery-vol-{volume_id}.lock")

    def acquire_recovery_guard(self, volume_id: str, blocking: bool = True) -> int:
        """
        Cross-process qualification lock for group operations on one volume.

        Migration cutover/preparation and group restore take the same per-volume
        flock, so whichever side qualifies first proceeds and the other gets a
        conflict instead of interleaving with the switch.
        """
        fd = os.open(self.recovery_guard_path(volume_id), os.O_RDWR | os.O_CREAT, 0o600)
        flags = fcntl.LOCK_EX if blocking else fcntl.LOCK_EX | fcntl.LOCK_NB
        try:
            fcntl.flock(fd, flags)
        except OSError as exc:
            os.close(fd)
            if not blocking and exc.errno in (errno.EAGAIN, errno.EACCES):
                raise Conflict(
                    f"volume {volume_id!r} is currently qualified by another "
                    "group operation (migration or restore)"
                )
            raise
        return fd

    def release_recovery_guard(self, fd: int) -> None:
        with contextlib.suppress(OSError):
            fcntl.flock(fd, fcntl.LOCK_UN)
        with contextlib.suppress(OSError):
            os.close(fd)

    def add_recovery_anchor(self, point_id: str, volume_id: str) -> str:
        """
        Freeze the volume's current committed head under a group point id.

        Runs under the per-volume write lock so the frozen root is always a
        fully committed state: group-point creation can never land inside a
        multi-block write transaction.  No payload is copied — the anchor only
        names an existing root, exactly like an O(1) snapshot.
        """
        conn = self._connect()
        try:
            with self.volume_lock(volume_id):
                conn.execute("BEGIN IMMEDIATE")
                row = self._get_volume_row(conn, volume_id)
                existing = conn.execute(
                    "SELECT 1 FROM recovery_roots WHERE point_id=? AND volume_id=?",
                    (point_id, volume_id),
                ).fetchone()
                if existing is not None:
                    conn.rollback()
                    raise Conflict(
                        f"recovery point {point_id!r} already anchors volume "
                        f"{volume_id!r} on this store"
                    )
                root_id = row["head_root_id"] or "__empty__"
                conn.execute(
                    "INSERT INTO recovery_roots(point_id, volume_id, root_id,"
                    " created_at) VALUES (?, ?, ?, ?)",
                    (point_id, volume_id, root_id, time.time()),
                )
                conn.commit()
                return root_id
        except Exception:
            if conn.in_transaction:
                conn.rollback()
            raise
        finally:
            conn.close()

    def get_recovery_anchor(self, point_id: str, volume_id: str) -> Optional[str]:
        conn = self._connect()
        try:
            row = conn.execute(
                "SELECT root_id FROM recovery_roots WHERE point_id=? AND volume_id=?",
                (point_id, volume_id),
            ).fetchone()
            return row["root_id"] if row is not None else None
        finally:
            conn.close()

    def list_recovery_anchors(self, point_id: Optional[str] = None) -> list[dict]:
        conn = self._connect()
        try:
            if point_id is None:
                rows = conn.execute(
                    "SELECT point_id, volume_id, root_id, created_at"
                    " FROM recovery_roots ORDER BY created_at"
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT point_id, volume_id, root_id, created_at"
                    " FROM recovery_roots WHERE point_id=? ORDER BY created_at",
                    (point_id,),
                ).fetchall()
            return [dict(r) for r in rows]
        finally:
            conn.close()

    def remove_recovery_anchor(self, point_id: str, volume_id: str) -> bool:
        """Drop one member anchor.  Its blocks become GC-able once nothing else
        references them."""
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            cur = conn.execute(
                "DELETE FROM recovery_roots WHERE point_id=? AND volume_id=?",
                (point_id, volume_id),
            )
            conn.execute(
                "INSERT INTO gc_jobs(started_at) VALUES (?)", (time.time(),)
            )
            conn.commit()
            return cur.rowcount > 0
        except Exception:
            if conn.in_transaction:
                conn.rollback()
            raise
        finally:
            conn.close()

    def has_recovery_switch(self, volume_id: str) -> Optional[dict]:
        conn = self._connect()
        try:
            row = conn.execute(
                "SELECT request_id, state FROM recovery_switches"
                " WHERE volume_id=? LIMIT 1",
                (volume_id,),
            ).fetchone()
            return dict(row) if row is not None else None
        finally:
            conn.close()

    def insert_recovery_switch(
        self, request_id: str, volume_id: str, state: str = SWITCH_PREPARING
    ) -> None:
        now = time.time()
        conn = self._connect()
        try:
            conn.execute(
                "INSERT OR IGNORE INTO recovery_switches(request_id, volume_id,"
                " state, created_at, updated_at) VALUES (?, ?, ?, ?, ?)",
                (request_id, volume_id, state, now, now),
            )
        finally:
            conn.close()

    def mark_recovery_switch_committed(
        self, request_id: str, volume_id: str
    ) -> None:
        conn = self._connect()
        try:
            conn.execute(
                "UPDATE recovery_switches SET state=?, updated_at=?"
                " WHERE request_id=? AND volume_id=?",
                (SWITCH_COMMITTED, time.time(), request_id, volume_id),
            )
        finally:
            conn.close()

    def clear_recovery_switch(self, request_id: str, volume_id: str) -> None:
        conn = self._connect()
        try:
            conn.execute(
                "DELETE FROM recovery_switches WHERE request_id=? AND volume_id=?",
                (request_id, volume_id),
            )
        finally:
            conn.close()

    def list_recovery_switches(self) -> list[dict]:
        conn = self._connect()
        try:
            return [
                dict(r)
                for r in conn.execute(
                    "SELECT request_id, volume_id, state, created_at, updated_at"
                    " FROM recovery_switches ORDER BY created_at"
                )
            ]
        finally:
            conn.close()

    def materialize_recovery_root(
        self, volume_id: str, anchor_root_id: str, new_root_id: str
    ) -> list[str]:
        """
        Build a self-contained root holding the *effective* content the anchor
        root resolves to (explicit zero tombstones included), then verify every
        referenced payload exists locally and matches its hash.

        Only roots/entries on the anchor's parent chain are touched (the same
        indexed resolution ordinary reads use); the logical address space is
        never scanned block by block, and no payload is copied.  Unwritten
        lbas simply stay undefined and keep reading as implicit zeros.
        Returns the list of verified data-block hashes.
        """
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            if anchor_root_id != "__empty__":
                anchor = conn.execute(
                    "SELECT 1 FROM roots WHERE id=?", (anchor_root_id,)
                ).fetchone()
                if anchor is None:
                    conn.rollback()
                    raise NotFound(
                        f"recovery anchor root {anchor_root_id!r} no longer"
                        " exists; group restore must fail"
                    )
            # Nearest-first chain walk: first definition of an lba wins, which
            # is exactly read-resolution semantics.
            effective: dict[int, tuple[str, str]] = {}
            cur: Optional[str] = anchor_root_id
            while cur:
                for r in conn.execute(
                    "SELECT lba, state, hash FROM entries WHERE root_id=?",
                    (cur,),
                ):
                    if r["lba"] not in effective:
                        effective[r["lba"]] = (r["state"], r["hash"])
                if cur == "__empty__":
                    break
                prow = conn.execute(
                    "SELECT parent_id FROM roots WHERE id=?", (cur,)
                ).fetchone()
                cur = prow["parent_id"] if prow is not None else None

            hashes = sorted({h for (st, h) in effective.values() if st == "data"})
            missing: list[str] = []
            corrupt: list[str] = []
            for h in hashes:
                if not os.path.exists(self.block_path(h)):
                    missing.append(h)
                elif not self.block_present_and_valid(h):
                    corrupt.append(h)
            if missing or corrupt:
                conn.rollback()
                raise Conflict(
                    "recovery point references unusable blocks: "
                    f"{len(missing)} missing, {len(corrupt)} corrupt"
                )

            # Idempotent for crash resume: a repeated call replaces any stale
            # staging root left by a previous attempt, re-verifying every block.
            conn.execute("DELETE FROM entries WHERE root_id=?", (new_root_id,))
            conn.execute("DELETE FROM roots WHERE id=?", (new_root_id,))
            conn.execute(
                "INSERT INTO roots(id, volume_id, parent_id, created_at)"
                " VALUES (?, ?, '__empty__', ?)",
                (new_root_id, volume_id, time.time()),
            )
            conn.executemany(
                "INSERT INTO entries(root_id, lba, state, hash)"
                " VALUES (?, ?, ?, ?)",
                [
                    (new_root_id, lba, st, h)
                    for lba, (st, h) in sorted(effective.items())
                ],
            )
            conn.commit()
            return hashes
        except Exception:
            if conn.in_transaction:
                conn.rollback()
            raise
        finally:
            conn.close()

    def flip_volume_head(
        self,
        volume_id: str,
        new_root_id: str,
        request_id: Optional[str] = None,
    ) -> None:
        """Atomically point an active volume at the materialized restore root.

        Volume id, name, capacity, snapshots and every other volume are
        untouched; only the head pointer moves, so subsequent reads resolve
        exactly the recovery point's committed bytes (sparse and zeroed blocks
        included).

        The billing ledger is settled for the net change of this one head in
        the volume's project.  When ``request_id`` names the group-restore
        switch, its durable reservation (admitted up front for the whole group's
        net change) covers this flip, and ordinary limit checks cannot reject a
        switch that was already qualified; without a request id the strict
        current-limit rule applies.
        """
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            row = self._get_volume_row(conn, volume_id)
            # Idempotent retry: a head already at the restore root means this
            # flip (and its billing settlement) already committed, so do not
            # touch the ledger a second time.
            if row["head_root_id"] == new_root_id:
                conn.commit()
                return
            project = row["project"] or DEFAULT_PROJECT
            old_view = self._effective_view(conn, row["head_root_id"])
            new_view = self._effective_view(conn, new_root_id)
            old_hashes = self._view_data_hashes(old_view)
            new_hashes = self._view_data_hashes(new_view)
            self._billing_drop(conn, project, old_hashes - new_hashes)
            if request_id is not None:
                # Reservation-guaranteed path: the group was admitted before
                # any head moved.  Only blocks genuinely new to the project are
                # charged; refcounts cover everything already referenced.
                self._billing_add(
                    conn, project, new_hashes - old_hashes, row["block_size"]
                )
            else:
                self._check_headroom(
                    conn, project, new_hashes - old_hashes, row["block_size"]
                )
                self._billing_add(
                    conn, project, new_hashes - old_hashes, row["block_size"]
                )
            conn.execute(
                "UPDATE volumes SET head_root_id=? WHERE id=?",
                (new_root_id, volume_id),
            )
            conn.commit()
        except Exception:
            if conn.in_transaction:
                conn.rollback()
            raise
        finally:
            conn.close()
