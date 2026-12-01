"""
blockvault.migration
====================

Online volume migration between two BlockVault store directories that live on
the same host (each directory may be served by several web processes keeping
their own SQLite metadata and block files).

A migration copies one *active* volume from a source store into a target store
while the source keeps serving reads, writes, discards and snapshots.  After a
background bulk copy and one or more catch-up passes, a short final cutover
quiesces the source volume, transfers only the blocks still missing on the
target and flips ownership: the target takes over the original volume id,
name, size and byte content; the source marks its copy as migrated away and
answers old-address requests with an explicit redirect to the new location.

Key properties (see docs/MIGRATION.md for the full argument):

* Content-addressed, immutable blocks make the copy idempotent and resumable:
  a block whose hash is already present and checksum-verified on the target is
  never transferred again, so an unchanged volume carries no payload on retry
  and a crashed migration keeps all validated transfer progress.
* The target side of an in-flight migration is a *hidden* volume: regular
  volume listing/IO never exposes it, so the half-finished copy is never
  accessible and a name/id collision check can reject the migration up front
  while leaving every pre-existing target byte untouched.
* Only the current volume migrates.  Its snapshots stay on the source and no
  snapshot/clone metadata crosses stores; the target receives a single
  self-contained root.
* Cutover is coordinated through a coordination directory on the shared host
  filesystem (flock + durable state files).  Both endpoints can never accept
  writes for the volume at the same time, and the state survives SIGKILL of
  any participating process: on restart the same request id resolves to the
  same migration, which any process can query or continue.
* Source blocks that a transfer pass still needs are pinned through the
  regular lease/pin machinery, and blocks staged on the target before the
  volume is published are protected by durable migration pins, so GC on both
  stores reclaims normally but never removes content the migration is using.
"""

from __future__ import annotations

import contextlib
import errno
import fcntl
import json
import os
import time
import uuid
from dataclasses import dataclass
from typing import Iterator, Optional

from .store import (
    Conflict,
    BadRequest,
    NotFound,
    QuotaExceeded,
    Store,
    StoreError,
    fsync_dir,
)

# Migration coordination states.
ST_INIT = "initializing"
ST_COPYING = "copying"          # bulk/catch-up passes, source fully writable
ST_CUTOVER = "cutover"          # source quiesced, final delta transfer
ST_COMPLETED = "completed"
ST_CANCELLED = "cancelled"
ST_FAILED = "failed"

TERMINAL_STATES = {ST_COMPLETED, ST_CANCELLED, ST_FAILED}

COORD_DIRNAME = "migration-coord"
JOBDIR_PREFIX = "job-"
STATE_FILENAME = "state.json"
CANCEL_FILENAME = "cancel.flag"
SOURCE_LOCK = "source.flock"
TARGET_LOCK = "target.flock"

# Volume states introduced by migration, stored in the existing volumes table.
VOL_MIGRATING = "migrating"        # target-side hidden half-finished copy
VOL_MIGRATED_AWAY = "migrated"     # source-side volume after cutover


class MigrationError(StoreError):
    status = 400


class MigrationUnavailable(StoreError):
    """The volume is quiescing/cut over; the client should retry or redirect."""

    status = 503

    def __init__(self, message: str, volume_id: Optional[str] = None) -> None:
        super().__init__(message)
        self.volume_id = volume_id


# --------------------------------------------------------------------------- #
# Value objects
# --------------------------------------------------------------------------- #
@dataclass(frozen=True)
class MigrationInfo:
    request_id: str
    state: str
    source_store: str
    target_store: str
    volume_id: str
    volume_name: str
    bytes_total: int
    bytes_copied: int
    blocks_total: int
    blocks_copied: int
    blocks_verified: int
    error: Optional[str]
    created_at: float
    updated_at: float
    new_location: Optional[str]

    def to_dict(self) -> dict:
        return {
            "request_id": self.request_id,
            "state": self.state,
            "source_store": self.source_store,
            "target_store": self.target_store,
            "volume_id": self.volume_id,
            "volume_name": self.volume_name,
            "bytes_total": self.bytes_total,
            "bytes_copied": self.bytes_copied,
            "blocks_total": self.blocks_total,
            "blocks_copied": self.blocks_copied,
            "blocks_verified": self.blocks_verified,
            "error": self.error,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
            "new_location": self.new_location,
            "done": self.state in TERMINAL_STATES,
        }


# --------------------------------------------------------------------------- #
# Coordination directory (shared host filesystem)
# --------------------------------------------------------------------------- #
class Coordinator:
    """
    Durable, flock-serialised coordination state for one migration.

    The coordinator owns no per-process state: every open of a Store rebuilds
    its view from these files, so a SIGKILL of any participant loses nothing.
    Every state mutation happens under an exclusive flock and is followed by
    an fsync + atomic rename, hence crash-atomic.
    """

    def __init__(self, source: Store, target_path: str) -> None:
        if os.path.abspath(target_path) == source.path:
            raise BadRequest("target store must be a different directory")
        self.source = source
        self.target_path = os.path.abspath(target_path)
        # The coordination directory lives inside the source store so that a
        # store and the migration records describing it move together.
        self.coord_dir = os.path.join(source.path, COORD_DIRNAME)
        os.makedirs(self.coord_dir, exist_ok=True)

    def job_dir(self, request_id: str) -> str:
        return os.path.join(self.coord_dir, JOBDIR_PREFIX + request_id)

    def state_path(self, request_id: str) -> str:
        return os.path.join(self.job_dir(request_id), STATE_FILENAME)

    def cancel_path(self, request_id: str) -> str:
        return os.path.join(self.job_dir(request_id), CANCEL_FILENAME)

    def request_cancel(self, request_id: str) -> None:
        """
        Cooperative, lock-free cancellation signal.

        A separate marker file lets a canceller interrupt a worker that is
        holding the per-job flock (e.g. mid multi-block copy) without waiting
        for the whole pass to finish.  The worker polls the marker at every
        block boundary.  Creation is crash-atomic and survives a SIGKILL.
        """
        job_dir = self.job_dir(request_id)
        os.makedirs(job_dir, exist_ok=True)
        path = self.cancel_path(request_id)
        if not os.path.exists(path):
            fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            os.write(fd, str(time.time()).encode())
            os.close(fd)
            fsync_dir(job_dir)

    def cancel_requested(self, request_id: str) -> bool:
        return os.path.exists(self.cancel_path(request_id))

    def clear_cancel(self, request_id: str) -> None:
        with contextlib.suppress(FileNotFoundError):
            os.unlink(self.cancel_path(request_id))

    @contextlib.contextmanager
    def job_lock(self, request_id: str, exclusive: bool = True) -> Iterator[None]:
        job_dir = self.job_dir(request_id)
        os.makedirs(job_dir, exist_ok=True)
        lock = os.path.join(job_dir, "job.flock")
        fd = os.open(lock, os.O_RDWR | os.O_CREAT, 0o600)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX if exclusive else fcntl.LOCK_SH)
            yield
        finally:
            fcntl.flock(fd, fcntl.LOCK_UN)
            os.close(fd)

    @contextlib.contextmanager
    def try_job_lock(self, request_id: str) -> Iterator[bool]:
        """Non-blocking job lock; yields False if another worker owns it."""
        job_dir = self.job_dir(request_id)
        os.makedirs(job_dir, exist_ok=True)
        lock = os.path.join(job_dir, "job.flock")
        fd = os.open(lock, os.O_RDWR | os.O_CREAT, 0o600)
        acquired = False
        try:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                acquired = True
            except OSError as exc:
                if exc.errno not in (errno.EAGAIN, errno.EACCES):
                    raise
            yield acquired
        finally:
            if acquired:
                fcntl.flock(fd, fcntl.LOCK_UN)
            os.close(fd)

    @contextlib.contextmanager
    def endpoint_locks(self) -> Iterator[None]:
        """
        Take the source-side then target-side migration lock.

        These are distinct files in the coordination directory and are the
        only locks taken across stores; ordinary per-volume flocks are never
        held while opening the other store, so no cross-store lock-ordering
        hazard exists.  Callers always hold the per-job lock first, so the
        global ordering is: job lock -> endpoint locks.
        """
        os.makedirs(self.coord_dir, exist_ok=True)
        src_fd = os.open(
            os.path.join(self.coord_dir, SOURCE_LOCK),
            os.O_RDWR | os.O_CREAT,
            0o600,
        )
        try:
            fcntl.flock(src_fd, fcntl.LOCK_EX)
            tgt_fd = os.open(
                os.path.join(self.coord_dir, TARGET_LOCK),
                os.O_RDWR | os.O_CREAT,
                0o600,
            )
            try:
                fcntl.flock(tgt_fd, fcntl.LOCK_EX)
                yield
            finally:
                fcntl.flock(tgt_fd, fcntl.LOCK_UN)
                os.close(tgt_fd)
        finally:
            fcntl.flock(src_fd, fcntl.LOCK_UN)
            os.close(src_fd)

    def exists(self, request_id: str) -> bool:
        return os.path.exists(self.state_path(request_id))

    def read(self, request_id: str) -> dict:
        with open(self.state_path(request_id), "r", encoding="utf-8") as f:
            return json.load(f)

    def write(self, request_id: str, state: dict) -> None:
        job_dir = self.job_dir(request_id)
        os.makedirs(job_dir, exist_ok=True)
        tmp = os.path.join(job_dir, f"{STATE_FILENAME}.tmp-{uuid.uuid4().hex}")
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(state, f, indent=2, sort_keys=True)
            f.flush()
            os.fsync(f.fileno())
        os.rename(tmp, self.state_path(request_id))
        fsync_dir(job_dir)


# --------------------------------------------------------------------------- #
# Migration manager
# --------------------------------------------------------------------------- #
class MigrationManager:
    def __init__(self, source: Store) -> None:
        self.source = source

    # ------------------------------------------------------------------ #
    # Job lookup
    # ------------------------------------------------------------------ #
    def _coord_root(self) -> str:
        return os.path.join(self.source.path, COORD_DIRNAME)

    def get_job(self, request_id: str) -> Optional[dict]:
        path = os.path.join(
            self._coord_root(), JOBDIR_PREFIX + request_id, STATE_FILENAME
        )
        if not os.path.exists(path):
            return None
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)

    def list_jobs(self) -> list[dict]:
        root = self._coord_root()
        if not os.path.isdir(root):
            return []
        out = []
        for name in sorted(os.listdir(root)):
            if not name.startswith(JOBDIR_PREFIX):
                continue
            path = os.path.join(root, name, STATE_FILENAME)
            if os.path.exists(path):
                with open(path, "r", encoding="utf-8") as f:
                    out.append(json.load(f))
        return out

    def find_job_for_volume(self, volume_id: str) -> Optional[dict]:
        """Newest job describing a volume (any state, including completed)."""
        jobs = [
            j for j in self.list_jobs() if j.get("volume_id") == volume_id
        ]
        if not jobs:
            return None
        jobs.sort(key=lambda s: s.get("created_at", 0.0))
        return jobs[-1]

    @staticmethod
    def _info(state: dict) -> MigrationInfo:
        return MigrationInfo(
            request_id=state["request_id"],
            state=state["state"],
            source_store=state["source_store"],
            target_store=state["target_store"],
            volume_id=state["volume_id"],
            volume_name=state["volume_name"],
            bytes_total=state.get("bytes_total", 0),
            bytes_copied=state.get("bytes_copied", 0),
            blocks_total=state.get("blocks_total", 0),
            blocks_copied=state.get("blocks_copied", 0),
            blocks_verified=state.get("blocks_verified", 0),
            error=state.get("error"),
            created_at=state.get("created_at", 0.0),
            updated_at=state.get("updated_at", 0.0),
            new_location=state.get("new_location"),
        )

    # ------------------------------------------------------------------ #
    # Source-side admission control used by the regular IO path
    # ------------------------------------------------------------------ #
    def check_volume_access(self, volume_id: str, write_op: bool) -> None:
        """
        Refuse IO while the volume is quiescing / migrated.

        Reads and writes stay available throughout copying; during cutover
        every new request is briefly refused with a retry hint; after
        completion every old-address request gets an explicit redirect to the
        new store location.  ``write_op`` only affects error wording.
        """
        del write_op  # same policy for reads and writes
        job = self.find_job_for_volume(volume_id)
        if job is None:
            return
        state = job["state"]
        if state == ST_COMPLETED:
            raise MigrationUnavailable(
                f"volume {volume_id} has migrated to store "
                f"{job['target_store']} (request_id={job['request_id']}); "
                "re-issue the request against the new location",
                volume_id=volume_id,
            )
        if state == ST_CUTOVER:
            raise MigrationUnavailable(
                f"volume {volume_id} is being cut over "
                f"(request_id={job['request_id']}); retry shortly",
                volume_id=volume_id,
            )

    # ------------------------------------------------------------------ #
    # Start (prepare only; the background scheduler advances the copy)
    # ------------------------------------------------------------------ #
    def start(
        self,
        volume_id: str,
        target_path: str,
        request_id: Optional[str] = None,
    ) -> MigrationInfo:
        rid = request_id or uuid.uuid4().hex
        if not rid or not all(c.isalnum() or c in "._-" for c in rid):
            raise BadRequest("invalid request_id")
        coord = Coordinator(self.source, target_path)

        with coord.job_lock(rid):
            existing = self.get_job(rid)
            if existing is not None:
                # Idempotent retry: the same request id never creates a
                # second volume nor overwrites post-takeover target writes.
                if existing["volume_id"] != volume_id or os.path.abspath(
                    existing["target_store"]
                ) != os.path.abspath(target_path):
                    raise Conflict(
                        f"request_id {rid!r} already identifies a different "
                        "migration"
                    )
                return self._info(existing)

            with coord.endpoint_locks():
                # A durable restore switch quiesces the volume; starting a
                # migration into such a volume is refused.  The flock-level
                # arbitration with an in-progress restore happens at cutover,
                # where the two operations would otherwise interleave.
                if self.source.has_recovery_switch(volume_id) is not None:
                    raise Conflict(
                        f"volume {volume_id!r} is inside a group restore"
                        " switch; migration refused"
                    )
                return self._prepare_locked(
                    coord, rid, volume_id, target_path
                )

    def _prepare_locked(
        self, coord: Coordinator, rid: str, volume_id: str, target_path: str
    ) -> MigrationInfo:
        source = self.source
        vol = source.get_volume(volume_id, check_migration=False)
        prior = self.find_job_for_volume(volume_id)
        if prior is not None and prior["state"] not in (
            ST_CANCELLED,
            ST_FAILED,
        ):
            raise Conflict(
                f"volume {volume_id} already has migration "
                f"{prior['request_id']} in state {prior['state']}"
            )

        # Require an explicitly configured target directory rather than
        # silently creating a stray store somewhere.
        if not os.path.isdir(target_path):
            raise BadRequest(
                f"target store directory {target_path!r} does not exist"
            )
        target = Store(target_path)
        try:
            # Reject target-side name/id collision before modifying anything,
            # so pre-existing target data is never touched.
            self._assert_target_accepts(target, vol)

            now = time.time()
            state = {
                "request_id": rid,
                "state": ST_INIT,
                "source_store": source.path,
                "target_store": target.path,
                "volume_id": vol.id,
                "volume_name": vol.name,
                "block_size": vol.block_size,
                "size": vol.size,
                # Project ownership travels with the volume: the target bills
                # the takeover against this project's *target-directory* limit.
                "project": vol.project,
                "bytes_total": 0,
                "bytes_copied": 0,
                "blocks_total": 0,
                "blocks_copied": 0,
                "blocks_verified": 0,
                "error": None,
                "created_at": now,
                "updated_at": now,
                "new_location": None,
                "cancel_requested": False,
            }
            coord.write(rid, state)

            # Hidden target volume with the original id/name/size; regular
            # APIs never expose it while state='migrating'.  This is also where
            # a target directory that has no such configured project refuses
            # the migration before any payload moves: the source keeps serving
            # and the job can be retried once the project is configured.
            target.create_hidden_volume(
                volume_id=vol.id,
                name=vol.name,
                size=vol.size,
                block_size=vol.block_size,
                project=vol.project,
            )
        finally:
            target.close()
        return self._info(self.get_job(rid))

    @staticmethod
    def _assert_target_accepts(target: Store, vol) -> None:
        conn = target._connect()
        try:
            id_row = conn.execute(
                "SELECT state FROM volumes WHERE id=?", (vol.id,)
            ).fetchone()
            if id_row is not None:
                raise Conflict(
                    f"target store already has volume id {vol.id!r} "
                    f"(state={id_row['state']}); migration refused"
                )
            name_row = conn.execute(
                "SELECT state FROM volumes WHERE name=?", (vol.name,)
            ).fetchone()
            if name_row is not None:
                raise Conflict(
                    f"target store already has volume name {vol.name!r} "
                    f"(state={name_row['state']}); migration refused"
                )
        finally:
            conn.close()

    # ------------------------------------------------------------------ #
    # Progress / cancellation
    # ------------------------------------------------------------------ #
    def progress(self, request_id: str) -> MigrationInfo:
        state = self.get_job(request_id)
        if state is None:
            raise NotFound(f"migration {request_id!r} not found")
        return self._info(state)

    def cancel(self, request_id: str) -> MigrationInfo:
        state = self.get_job(request_id)
        if state is None:
            raise NotFound(f"migration {request_id!r} not found")
    def cancel(self, request_id: str) -> MigrationInfo:
        state = self.get_job(request_id)
        if state is None:
            raise NotFound(f"migration {request_id!r} not found")
        coord = Coordinator(self.source, state["target_store"])

        if state["state"] == ST_COMPLETED:
            raise Conflict(
                "migration already completed; the volume now lives at "
                f"{state['target_store']} and cannot be cancelled"
            )
        if state["state"] == ST_CANCELLED:
            return self._info(state)
        if state["state"] == ST_CUTOVER:
            raise Conflict(
                "migration is already in cutover and cannot be cancelled; "
                "wait for completion"
            )

        # Cooperative signal first: this never blocks on a worker that holds
        # the job lock mid-pass; it stops at the next block boundary.
        coord.request_cancel(request_id)
        state["cancel_requested"] = True
        state["updated_at"] = time.time()
        coord.write(request_id, state)

        # Roll back immediately if no worker is active.  Otherwise the worker
        # performs the rollback when it observes the marker; a later cancel
        # call or the recover() path also finishes it idempotently.
        with coord.try_job_lock(request_id) as got:
            if got:
                cur = self.get_job(request_id)
                if cur["state"] not in (ST_CUTOVER, ST_COMPLETED, ST_CANCELLED):
                    self._cancel_rollback(request_id)
        return self.progress(request_id)

    def _cancel_rollback(self, request_id: str) -> None:
        """Remove the hidden target volume and finish the job as cancelled."""
        state = self.get_job(request_id)
        if state is None or state["state"] in TERMINAL_STATES:
            return
        if state["state"] == ST_CUTOVER:
            return
        coord = Coordinator(self.source, state["target_store"])
        with coord.endpoint_locks():
            state = self.get_job(request_id)
            if state["state"] in TERMINAL_STATES or state["state"] == ST_CUTOVER:
                return
            target = Store(state["target_store"])
            try:
                target.clear_migration_pins(request_id)
                target.release_reservations(request_id)
                target.delete_hidden_volume(state["volume_id"])
            finally:
                target.close()
            state["state"] = ST_CANCELLED
            state["cancel_requested"] = True
            state["error"] = "cancelled by operator"
            state["updated_at"] = time.time()
            coord.write(request_id, state)
            coord.clear_cancel(request_id)

    # ------------------------------------------------------------------ #
    # The transfer state machine
    # ------------------------------------------------------------------ #
    def _is_cancel_pending(self, coord: Coordinator, request_id: str) -> bool:
        return coord.cancel_requested(request_id) or bool(
            self.get_job(request_id).get("cancel_requested")
        )

    def run(self, request_id: str) -> MigrationInfo:
        """
        Advance the migration one step.  Safe to call from any process and
        repeatedly; every step is idempotent and resumable.
        """
        state = self.get_job(request_id)
        if state is None:
            raise NotFound(f"migration {request_id!r} not found")
        coord = Coordinator(self.source, state["target_store"])
        with coord.job_lock(request_id):
            state = self.get_job(request_id)
            if state["state"] in TERMINAL_STATES:
                return self._info(state)
            try:
                if state["state"] in (ST_INIT, ST_COPYING, ST_FAILED):
                    if self._is_cancel_pending(coord, request_id):
                        self._cancel_rollback(request_id)
                        return self.progress(request_id)
                    self._copy_pass(request_id)
                    state = self.get_job(request_id)
                    if state["state"] in TERMINAL_STATES:
                        return self._info(state)
                    # A cancellation may have landed at a block boundary while
                    # the pass was running: honour it instead of cutting over.
                    if self._is_cancel_pending(coord, request_id):
                        self._cancel_rollback(request_id)
                        return self.progress(request_id)
                    self._cutover(request_id)
                elif state["state"] == ST_CUTOVER:
                    self._cutover(request_id)
                return self.progress(request_id)
            except QuotaExceeded as exc:
                # A target quota refusal is an operational condition, not a
                # protocol error: record the durable 'failed' job (the source
                # keeps serving and the target stays without an accessible
                # copy) and return it so callers poll/resume instead of having
                # to treat a normal capacity outcome as an exception.
                self._mark_failed(request_id, exc)
                return self.progress(request_id)
            except Exception as exc:
                self._mark_failed(request_id, exc)
                raise

    def _mark_failed(self, request_id: str, exc: Exception) -> None:
        state = self.get_job(request_id)
        if state is None or state["state"] in TERMINAL_STATES:
            return
        coord = Coordinator(self.source, state["target_store"])
        state["state"] = ST_FAILED
        state["error"] = f"{type(exc).__name__}: {exc}"
        state["updated_at"] = time.time()
        coord.write(request_id, state)
        # A quota refusal before publish never created a reservation (the
        # admit transaction rolled back); any reservation from a cutover that
        # failed after admission is withdrawn so the capacity is free again.
        with contextlib.suppress(Exception):
            Store(state["target_store"]).release_reservations(request_id)

    # ------------------------------------------------------------------ #
    # Bulk / catch-up copy
    # ------------------------------------------------------------------ #
    def _copy_pass(self, request_id: str) -> None:
        """
        One resumable bulk/catch-up pass.  The source stays fully online:
        blocks are read under the normal read barrier + per-block shared
        locks, and every needed hash is lease-pinned so source GC cannot
        reclaim it mid-transfer.
        """
        state = self.get_job(request_id)
        coord = Coordinator(self.source, state["target_store"])
        vid = state["volume_id"]
        source = self.source

        with source.lease("migration") as rid:
            # Resolve a whole committed state under the per-volume lock, so
            # the pass never observes a half write transaction.
            with source.volume_lock(vid):
                vol = source.get_volume(vid, check_migration=False)
                head = vol.head_root_id
                conn = source._connect()
                try:
                    lbas = list(range(vol.size // vol.block_size))
                    resolved = source._resolve_entries(conn, head, lbas)
                finally:
                    conn.close()
                needed = sorted(
                    {h for (st, h) in resolved.values() if st == "data"}
                )
                # Pin every required block for the duration of the pass.
                source.pin_blocks(rid, needed)

            state["state"] = ST_COPYING
            state["bytes_total"] = vol.size
            state["blocks_total"] = len(needed)
            state["updated_at"] = time.time()
            coord.write(request_id, state)

            target = Store(state["target_store"])
            try:
                # Protect the whole transfer set up front, including blocks
                # already staged by earlier passes, so target GC never reaps
                # one before/while this pass re-validates it.
                target.assert_migration_pins(request_id, needed)
                for h in needed:
                    # Cooperative cancellation at block boundaries: check the
                    # lock-free marker so a cancel from another process/thread
                    # is honoured even while we hold the job flock.
                    if coord.cancel_requested(request_id) or self.get_job(
                        request_id
                    ).get("cancel_requested"):
                        state["cancel_requested"] = True
                        coord.write(request_id, state)
                        return
                    if target.block_present_and_valid(h):
                        # Already transferred (this pass, an earlier pass, or
                        # deduped against other target volumes): no payload.
                        state["blocks_verified"] = (
                            state.get("blocks_verified", 0) + 1
                        )
                        state["updated_at"] = time.time()
                        coord.write(request_id, state)
                        continue
                    payload = source._read_block_pinned(h)
                    target.ingest_block(request_id, h, payload)
                    # Persist progress per block: a SIGKILL keeps every
                    # validated transfer step.
                    state["blocks_copied"] = state.get("blocks_copied", 0) + 1
                    state["blocks_verified"] = (
                        state.get("blocks_verified", 0) + 1
                    )
                    state["bytes_copied"] = (
                        state.get("bytes_copied", 0) + len(payload)
                    )
                    state["updated_at"] = time.time()
                    coord.write(request_id, state)

                # Re-assert pins and re-verify the complete target set at pass
                # end against a fresh GC-safe snapshot.
                target.assert_migration_pins(request_id, needed)
                missing = [
                    h for h in needed if not target.block_present_and_valid(h)
                ]
                if missing:
                    raise MigrationError(
                        f"{len(missing)} blocks missing after copy pass"
                    )
            finally:
                target.close()
                with contextlib.suppress(Exception):
                    source.unpin_blocks(rid, needed)

    # ------------------------------------------------------------------ #
    # Cutover
    # ------------------------------------------------------------------ #
    def _cutover(self, request_id: str) -> None:
        """
        Quiesce the source, transfer only the final delta and flip ownership
        on both stores inside coordinated durable state transitions.
        """
        state = self.get_job(request_id)
        # The qualification guard is shared with group restore/delete: once a
        # restore has quiesced the volume, cutover gets a conflict instead of
        # interleaving with the restore switch.  Taken before the job enters
        # 'cutover', so a lost race leaves the migration in 'copying' and the
        # background scheduler simply retries the cutover later.
        guard = self.source.acquire_recovery_guard(
            state["volume_id"], blocking=False
        )
        try:
            if state["state"] != ST_CUTOVER:
                self.enter_cutover(request_id)
            self._complete_cutover(request_id)
        finally:
            self.source.release_recovery_guard(guard)

    def enter_cutover(self, request_id: str) -> dict:
        """
        Durably move the job into the cutover state.

        From this point on the source rejects new requests for the volume
        with a retry hint; the actual delta transfer happens in
        ``_complete_cutover`` and is fully idempotent.
        """
        state = self.get_job(request_id)
        coord = Coordinator(self.source, state["target_store"])
        vid = state["volume_id"]
        with coord.endpoint_locks():
            state = self.get_job(request_id)
            if state["state"] in (ST_CUTOVER, ST_COMPLETED):
                return state
            if self._is_cancel_pending(coord, request_id):
                # A cancellation won the race with the cutover; do not quiesce.
                return state
            with self.source.volume_lock(vid):
                state["state"] = ST_CUTOVER
                state["updated_at"] = time.time()
                coord.write(request_id, state)
            return self.get_job(request_id)

    def _complete_cutover(self, request_id: str) -> None:
        state = self.get_job(request_id)
        coord = Coordinator(self.source, state["target_store"])
        with coord.endpoint_locks():
            state = self.get_job(request_id)
            if state["state"] == ST_COMPLETED:
                return
            if state["state"] != ST_CUTOVER:
                raise MigrationError(
                    f"cannot complete cutover from state {state['state']!r}"
                )
            with self.source.volume_lock(state["volume_id"]):
                if self.get_job(request_id)["state"] == ST_COMPLETED:
                    return
                self._cutover_locked(request_id)

    def _cutover_locked(self, request_id: str) -> None:
        """The actual delta transfer + ownership flip.

        Caller already holds the endpoint locks, the source volume lock and
        has durably moved the job into the ``cutover`` state.  Split out so a
        crash between quiescing and flipping is indistinguishable from a
        crash inside cutover: a resumed run() simply re-enters here, and every
        step is idempotent.
        """
        state = self.get_job(request_id)
        coord = Coordinator(self.source, state["target_store"])
        vid = state["volume_id"]
        source = self.source

        vol = source.get_volume(vid, check_migration=False)
        head = vol.head_root_id
        lbas = list(range(vol.size // vol.block_size))
        conn = source._connect()
        try:
            resolved = source._resolve_entries(conn, head, lbas)
        finally:
            conn.close()

        target = Store(state["target_store"])
        try:
            # Delta only: blocks already validated on the target are skipped,
            # so an unchanged volume moves zero payload here.
            with source.lease("migration") as lease_id:
                needed = sorted(
                    {h for (st, h) in resolved.values() if st == "data"}
                )
                source.pin_blocks(lease_id, needed)
                # GC-safe the target set before any presence check skips a
                # block that still needs protection.
                target.assert_migration_pins(request_id, needed)
                try:
                    for h in needed:
                        if target.block_present_and_valid(h):
                            continue
                        payload = source._read_block_pinned(h)
                        target.ingest_block(request_id, h, payload)
                finally:
                    with contextlib.suppress(Exception):
                        source.unpin_blocks(lease_id, needed)

            # Publish the final committed state as one self-contained root
            # (no cross-store parent pointers) and make the hidden volume a
            # normal active volume, keeping id/name.
            #
            # Project quota is decided on the target against its own limit and
            # its own actual billing references: only content blocks not
            # already referenced by the target project need new headroom.  The
            # decision is a durable reservation, so once admitted neither a
            # concurrent writer nor a limit change can take the bytes, and a
            # crash between here and the flip still finds the admission.  A
            # missing project or insufficient quota fails the cutover while the
            # source keeps serving; the job stays resumable once capacity frees.
            project = state.get("project", "default")
            target_info = target.get_project(project)
            final_hashes = {
                h for (st, h) in resolved.values() if st == "data"
            }
            already_billed = target._project_hashes(final_hashes, project)
            net_new_bytes = (
                len(final_hashes - already_billed) * vol.block_size
            )
            target.admit_reservation(
                request_id, project, "migration", net_new_bytes
            )
            target.publish_migrated_volume(
                request_id=request_id,
                volume_id=vid,
                name=vol.name,
                size=vol.size,
                block_size=vol.block_size,
                entries=[
                    (lba, st, h) for lba, (st, h) in sorted(resolved.items())
                ],
            )
        finally:
            target.close()

        # Source hands over.  Its snapshots and other volumes stay; only this
        # volume's row becomes 'migrated'.
        source.mark_volume_migrated_away(vid)

        state = self.get_job(request_id)
        state["state"] = ST_COMPLETED
        state["new_location"] = state["target_store"]
        state["blocks_total"] = len(
            [1 for (st, _) in resolved.values() if st == "data"]
        )
        state["updated_at"] = time.time()
        coord.write(request_id, state)

    # ------------------------------------------------------------------ #
    # Resume / recovery
    # ------------------------------------------------------------------ #
    def continue_failed(self, request_id: str) -> MigrationInfo:
        """Resume a failed migration, reusing every validated block."""
        state = self.get_job(request_id)
        if state is None:
            raise NotFound(f"migration {request_id!r} not found")
        if state["state"] != ST_FAILED:
            raise Conflict(
                f"migration is in state {state['state']!r}, not 'failed'"
            )
        coord = Coordinator(self.source, state["target_store"])
        with coord.job_lock(request_id):
            state = self.get_job(request_id)
            state["state"] = ST_COPYING
            state["error"] = None
            state["cancel_requested"] = False
            state["updated_at"] = time.time()
            coord.write(request_id, state)
            coord.clear_cancel(request_id)
        return self.run(request_id)

    def recover(self) -> int:
        """
        Reconcile migration state after a process restart.

        Jobs interrupted mid-copy/cutover stay queryable and are simply
        resumed by the next run()/scheduler tick; this method only repairs
        housekeeping that the crash could leave half-done.
        """
        fixed = 0
        for job in self.list_jobs():
            rid = job["request_id"]
            coord = Coordinator(self.source, job["target_store"])
            with coord.job_lock(rid):
                st = self.get_job(rid)
                if st is None:
                    continue
                # A crash between requesting cancellation and rolling back
                # the hidden target volume (marker file or state flag).
                if (
                    (st.get("cancel_requested") or coord.cancel_requested(rid))
                    and st["state"] not in (ST_CANCELLED, ST_CUTOVER, ST_COMPLETED)
                ):
                    self._cancel_rollback(rid)
                    fixed += 1
                    continue
                # Cutover may have flipped both stores but died before the
                # job state reached 'completed'.
                if st["state"] == ST_CUTOVER:
                    conn = self.source._connect()
                    try:
                        row = conn.execute(
                            "SELECT state FROM volumes WHERE id=?",
                            (st["volume_id"],),
                        ).fetchone()
                    finally:
                        conn.close()
                    if row is not None and row["state"] == VOL_MIGRATED_AWAY:
                        st = self.get_job(rid)
                        st["state"] = ST_COMPLETED
                        st["new_location"] = st["target_store"]
                        st["updated_at"] = time.time()
                        coord.write(rid, st)
                        # The target publish already consumed the billing view;
                        # make sure no cutover reservation survived the crash.
                        with contextlib.suppress(Exception):
                            Store(st["target_store"]).release_reservations(rid)
                        fixed += 1
                # A terminal job must never keep target headroom reserved.
                if st["state"] in TERMINAL_STATES and os.path.isdir(
                    st["target_store"]
                ):
                    with contextlib.suppress(Exception):
                        Store(st["target_store"]).release_reservations(rid)
                # The target directory itself is gone: nothing to resume.
                if st["state"] in (ST_INIT, ST_COPYING) and not os.path.isdir(
                    st["target_store"]
                ):
                    st = self.get_job(rid)
                    st["state"] = ST_FAILED
                    st["error"] = "target store directory disappeared"
                    st["updated_at"] = time.time()
                    coord.write(rid, st)
                    fixed += 1
        return fixed
