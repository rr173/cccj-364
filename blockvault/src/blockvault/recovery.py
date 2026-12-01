"""
blockvault.recovery
====================

Volume-group recovery points spanning several BlockVault store directories on
the same host.

A *recovery point* freezes, in one operation, the currently committed content
of a fixed set of *active* volumes that live in at least two different
configured store directories.  Every member is addressed by
``(store directory id, volume id)``; the member set is immutable once the
point exists.  Each member store keeps an O(1) anchor row naming the volume's
head root at creation time (``recovery_roots``), so:

* no volume payload is copied and the logical address space is never scanned;
* the point observes one whole committed state per member — anchors are taken
  under the per-volume write lock, so a point can never see half a write
  transaction, and the application need not stop or pause its writes;
* blocks referenced by the point stay content-addressed and immutable: they
  survive overwrite, zeroing, ordinary snapshot deletion and GC, because the
  anchor participates in the GC reachability closure exactly like a snapshot
  anchor.

A *restore request* (idempotent, request-id addressed, bound to one point)
restores every member's bytes in place to the point's content.  Volume id,
name, capacity, existing snapshots and all other volumes stay untouched.  The
whole group either restores or fails together:

* each member is first quiesced through a durable ``recovery_switches`` row
  plus a cross-process qualification ``flock`` shared with online migration,
  so new member requests are briefly refused (HTTP 503 + retry hint) while
  unrelated volumes keep serving;
* the qualification flock arbitrates concurrent migration / deletion /
  restore: whoever acquires it first continues, the other receives 409;
* all members are quiesced and pre-verified *before* any head flips, so a
  missing/corrupt block or a deleted/moved member fails the whole group with
  no member changed;
* every per-member flip is one SQLite transaction.  The durable switch rows
  make a SIGKILLed restore safe across multiple web processes: no process can
  expose a mixture of restored and pre-restore content, and on restart the
  same request id resumes and finishes the group;
* a completed request retried with the same id returns the original result
  and never overwrites writes the application confirmed after the restore.

All group-level state lives in crash-atomic JSON files (tmp + fsync + atomic
rename) under the coordinating store's ``recovery-coord/`` directory, while
per-member durability lives in the member stores' SQLite metadata.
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
    BadRequest,
    Conflict,
    NotFound,
    QuotaExceeded,
    Store,
    StoreError,
    SWITCH_PREPARING,
    fsync_dir,
)

# Restore request states.
RQ_PREPARING = "preparing"    # members being quiesced / verified, no flips yet
RQ_FLIPPING = "flipping"      # all members quiesced; head flips in progress
RQ_COMPLETED = "completed"
RQ_FAILED = "failed"

RQ_TERMINAL = {RQ_COMPLETED, RQ_FAILED}

COORD_DIRNAME = "recovery-coord"
POINTDIR_PREFIX = "point-"
JOBDIR_PREFIX = "request-"
POINT_FILENAME = "point.json"
REQUEST_FILENAME = "request.json"
GROUP_LOCK = "group.flock"

ID_RE = __import__("re").compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$")


class RecoveryUnavailable(StoreError):
    """The member volume is inside a restore switch window; retry shortly."""

    status = 503

    def __init__(self, message: str, request_id: Optional[str] = None) -> None:
        super().__init__(message)
        self.request_id = request_id


@dataclass(frozen=True)
class Member:
    store_id: str
    store_path: str
    volume_id: str
    root_id: Optional[str] = None

    def key(self) -> tuple[str, str]:
        return self.store_id, self.volume_id

    def to_dict(self) -> dict:
        out = {"store_id": self.store_id, "store_path": self.store_path,
               "volume_id": self.volume_id}
        if self.root_id is not None:
            out["root_id"] = self.root_id
        return out


@dataclass(frozen=True)
class PointInfo:
    point_id: str
    created_at: float
    members: tuple[Member, ...]

    def to_dict(self) -> dict:
        return {
            "point_id": self.point_id,
            "created_at": self.created_at,
            "member_count": len(self.members),
            "members": [m.to_dict() for m in self.members],
        }


@dataclass(frozen=True)
class RequestInfo:
    request_id: str
    point_id: str
    state: str
    created_at: float
    updated_at: float
    error: Optional[str]
    members: tuple[Member, ...]
    finished_at: Optional[float]

    @property
    def done(self) -> bool:
        return self.state in RQ_TERMINAL

    def to_dict(self) -> dict:
        return {
            "request_id": self.request_id,
            "point_id": self.point_id,
            "state": self.state,
            "done": self.done,
            "created_at": self.created_at,
            "updated_at": self.updated_at,
            "finished_at": self.finished_at,
            "error": self.error,
            "members": [m.to_dict() for m in self.members],
        }


class RecoveryCoordinator:
    """Crash-atomic JSON state for one group of stores."""

    def __init__(
        self, store: Store, peer_dirs: Optional[dict[str, str]] = None
    ) -> None:
        self.store = store
        self.peer_dirs = peer_dirs or {"local": store.path}
        self.coord_dir = os.path.join(store.path, COORD_DIRNAME)
        os.makedirs(self.coord_dir, exist_ok=True)

    def _flock_file(self, name: str) -> str:
        return os.path.join(self.coord_dir, name)

    @contextlib.contextmanager
    def group_lock(self, blocking: bool = True) -> Iterator[bool]:
        """Serialise point create/delete and restore start for the whole group."""
        fd = os.open(self._flock_file(GROUP_LOCK), os.O_RDWR | os.O_CREAT, 0o600)
        acquired = False
        try:
            flags = fcntl.LOCK_EX if blocking else fcntl.LOCK_EX | fcntl.LOCK_NB
            try:
                fcntl.flock(fd, flags)
                acquired = True
            except OSError as exc:
                if not blocking and exc.errno in (errno.EAGAIN, errno.EACCES):
                    yield False
                    return
                raise
            yield True
        finally:
            if acquired:
                with contextlib.suppress(OSError):
                    fcntl.flock(fd, fcntl.LOCK_UN)
            os.close(fd)

    @contextlib.contextmanager
    def point_lock(self, point_id: str, blocking: bool = True) -> Iterator[bool]:
        """Per-point lock: point deletion cannot race a restore of the point."""
        point_dir = os.path.join(self.coord_dir, POINTDIR_PREFIX + point_id)
        os.makedirs(point_dir, exist_ok=True)
        fd = os.open(os.path.join(point_dir, "point.flock"),
                     os.O_RDWR | os.O_CREAT, 0o600)
        acquired = False
        try:
            flags = fcntl.LOCK_EX if blocking else fcntl.LOCK_EX | fcntl.LOCK_NB
            try:
                fcntl.flock(fd, flags)
                acquired = True
            except OSError as exc:
                if not blocking and exc.errno in (errno.EAGAIN, errno.EACCES):
                    yield False
                    return
                raise
            yield True
        finally:
            if acquired:
                with contextlib.suppress(OSError):
                    fcntl.flock(fd, fcntl.LOCK_UN)
            os.close(fd)

    @contextlib.contextmanager
    def request_lock(self, request_id: str) -> Iterator[None]:
        job_dir = os.path.join(self.coord_dir, JOBDIR_PREFIX + request_id)
        os.makedirs(job_dir, exist_ok=True)
        fd = os.open(os.path.join(job_dir, "request.flock"),
                     os.O_RDWR | os.O_CREAT, 0o600)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX)
            yield
        finally:
            fcntl.flock(fd, fcntl.LOCK_UN)
            os.close(fd)

    def point_path(self, point_id: str) -> str:
        return os.path.join(
            self.coord_dir, POINTDIR_PREFIX + point_id, POINT_FILENAME
        )

    def _find_point_path(self, point_id: str) -> Optional[str]:
        # The authoritative copy usually sits in this coordinator's directory,
        # but a point whose members include the local store may have been
        # created from another member's coordinator; the mirrored descriptor is
        # equally valid.
        local = self.point_path(point_id)
        if os.path.exists(local):
            return local
        name = os.path.join(POINTDIR_PREFIX + point_id, POINT_FILENAME)
        for path in self.peer_dirs.values():
            candidate = os.path.join(path, COORD_DIRNAME, name)
            if os.path.exists(candidate):
                return candidate
        return None

    def request_path(self, request_id: str) -> str:
        return os.path.join(
            self.coord_dir, JOBDIR_PREFIX + request_id, REQUEST_FILENAME
        )

    def _find_request_path(self, request_id: str) -> Optional[str]:
        local = self.request_path(request_id)
        if os.path.exists(local):
            return local
        name = os.path.join(JOBDIR_PREFIX + request_id, REQUEST_FILENAME)
        for path in self.peer_dirs.values():
            candidate = os.path.join(path, COORD_DIRNAME, name)
            if os.path.exists(candidate):
                return candidate
        return None

    def point_exists(self, point_id: str) -> bool:
        return self._find_point_path(point_id) is not None

    def request_exists(self, request_id: str) -> bool:
        return self._find_request_path(request_id) is not None

    def read_point(self, point_id: str) -> dict:
        path = self._find_point_path(point_id)
        if path is None:
            raise FileNotFoundError(point_id)
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)

    def read_request(self, request_id: str) -> dict:
        path = self._find_request_path(request_id)
        if path is None:
            raise FileNotFoundError(request_id)
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)

    def write_point(self, point_id: str, state: dict) -> None:
        point_dir = os.path.join(self.coord_dir, POINTDIR_PREFIX + point_id)
        os.makedirs(point_dir, exist_ok=True)
        self._atomic_write(self.point_path(point_id), point_dir, state)

    def write_request(self, request_id: str, state: dict) -> None:
        job_dir = os.path.join(self.coord_dir, JOBDIR_PREFIX + request_id)
        os.makedirs(job_dir, exist_ok=True)
        self._atomic_write(self.request_path(request_id), job_dir, state)

    @classmethod
    def write_point_at(cls, store_path: str, point_id: str, state: dict) -> None:
        point_dir = os.path.join(store_path, COORD_DIRNAME, POINTDIR_PREFIX + point_id)
        os.makedirs(point_dir, exist_ok=True)
        cls._atomic_write(
            os.path.join(point_dir, POINT_FILENAME), point_dir, state
        )

    @classmethod
    def write_request_at(
        cls, store_path: str, request_id: str, state: dict
    ) -> None:
        job_dir = os.path.join(store_path, COORD_DIRNAME, JOBDIR_PREFIX + request_id)
        os.makedirs(job_dir, exist_ok=True)
        cls._atomic_write(
            os.path.join(job_dir, REQUEST_FILENAME), job_dir, state
        )

    @classmethod
    def remove_point_at(cls, store_path: str, point_id: str) -> None:
        point_dir = os.path.join(store_path, COORD_DIRNAME, POINTDIR_PREFIX + point_id)
        with contextlib.suppress(FileNotFoundError):
            os.unlink(os.path.join(point_dir, POINT_FILENAME))
        with contextlib.suppress(OSError):
            os.unlink(os.path.join(point_dir, "point.flock"))
        with contextlib.suppress(OSError):
            os.rmdir(point_dir)

    @staticmethod
    def _atomic_write(path: str, directory: str, state: dict) -> None:
        tmp = os.path.join(directory, f".{os.path.basename(path)}.tmp-{uuid.uuid4().hex}")
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(state, f, indent=2, sort_keys=True)
            f.flush()
            os.fsync(f.fileno())
        os.rename(tmp, path)
        fsync_dir(directory)

    def list_points(self) -> list[dict]:
        out: dict[str, dict] = {}
        for base in self.peer_dirs.values():
            root = os.path.join(base, COORD_DIRNAME)
            if not os.path.isdir(root):
                continue
            for name in sorted(os.listdir(root)):
                if not name.startswith(POINTDIR_PREFIX):
                    continue
                path = os.path.join(root, name, POINT_FILENAME)
                if os.path.exists(path):
                    with open(path, "r", encoding="utf-8") as f:
                        state = json.load(f)
                    out.setdefault(state["point_id"], state)
        return list(out.values())

    def list_requests(self) -> list[dict]:
        out: dict[str, dict] = {}
        for base in self.peer_dirs.values():
            root = os.path.join(base, COORD_DIRNAME)
            if not os.path.isdir(root):
                continue
            for name in sorted(os.listdir(root)):
                if not name.startswith(JOBDIR_PREFIX):
                    continue
                path = os.path.join(root, name, REQUEST_FILENAME)
                if os.path.exists(path):
                    with open(path, "r", encoding="utf-8") as f:
                        state = json.load(f)
                    # Prefer the newest mirror by updated_at.
                    prev = out.get(state["request_id"])
                    if prev is None or state["updated_at"] >= prev["updated_at"]:
                        out[state["request_id"]] = state
        return list(out.values())


class RecoveryManager:
    """
    Group recovery points and idempotent group restores.

    ``peer_dirs`` maps the directory ids configured at process start-up to
    absolute store paths.  Only directories present in this map may take part
    in a point or be touched by a restore, so a typo can never create a stray
    store or mutate an unmanaged directory.
    """

    def __init__(self, store: Store, peer_dirs: Optional[dict[str, str]] = None) -> None:
        self.store = store
        # The local store always participates under the fixed id 'local';
        # additional configured directories are peers on the same host.
        self.peer_dirs = {
            "local": store.path,
            **{k: os.path.abspath(v) for k, v in (peer_dirs or {}).items()},
        }
        # Stores are intentionally NOT cached: every Store operation opens its
        # own short-lived SQLite connection, and a cached Store could keep a
        # stale WAL snapshot after another process/manager changes switch rows
        # or anchors.  Opening is cheap (mkdir + pragma + reconcile).
        self.coord = RecoveryCoordinator(store, self.peer_dirs)
        # Qualification flocks held by this process for in-flight requests.
        # On SIGKILL the kernel releases them; durable switch rows keep every
        # member quiesced until another process resumes the request.
        self._held_guards: dict[str, list[tuple[Store, str, int]]] = {}
        # Test hook: artificial delay inside the per-member materialisation,
        # used to make a SIGKILL land deterministically mid-restore.
        self._restore_delay = float(
            os.environ.get("BLOCKVAULT_RESTORE_DELAY", "0")
        )

    # ------------------------------------------------------------------ #
    # Descriptor mirroring across member stores
    # ------------------------------------------------------------------ #
    @staticmethod
    def _paths_of(raw_members: list[dict]) -> list[str]:
        return sorted({m["store_path"] for m in raw_members})

    def _write_point_everywhere(self, state: dict) -> None:
        """Durably mirror the point descriptor into every member store.

        A member process restarted without the coordinator still recognises
        the point and its requests, so it never mistakes a live switch row for
        an orphan and reopens the volume mid-group-restore.
        """
        pid = state["point_id"]
        for path in self._paths_of(state["members"]):
            RecoveryCoordinator.write_point_at(path, pid, state)

    def _write_request_everywhere(self, state: dict) -> None:
        rid = state["request_id"]
        for path in self._paths_of(state["members"]):
            RecoveryCoordinator.write_request_at(path, rid, state)

    def _persist_request(self, state: dict) -> None:
        """Update the descriptor on the coordinator and every member store."""
        self._write_request_everywhere(state)

    # ------------------------------------------------------------------ #
    # Admission control used by the regular IO path
    # ------------------------------------------------------------------ #
    def check_volume_access(self, volume_id: str) -> None:
        """503 while this store has an open restore switch for the volume."""
        switch = self.store.has_recovery_switch(volume_id)
        if switch is not None:
            raise RecoveryUnavailable(
                f"volume {volume_id} is being group-restored"
                f" (request_id={switch['request_id']}); retry shortly",
                request_id=switch["request_id"],
            )

    # ------------------------------------------------------------------ #
    # Store helpers
    # ------------------------------------------------------------------ #
    def _peer_store(self, store_id: str) -> Store:
        path = self.peer_dirs.get(store_id)
        if path is None:
            raise BadRequest(
                f"store directory id {store_id!r} is not configured on this"
                " server; configured ids: "
                f"{sorted(self.peer_dirs)}"
            )
        if not os.path.isdir(path):
            raise BadRequest(f"store directory {path!r} does not exist")
        if store_id == "local":
            return self.store
        return Store(path)

    def _all_members(self, raw: list[dict]) -> list[Member]:
        if not isinstance(raw, list) or not raw:
            raise BadRequest("members must be a non-empty list")
        members: list[Member] = []
        seen: set[tuple[str, str]] = set()
        for item in raw:
            if not isinstance(item, dict):
                raise BadRequest("each member must be an object")
            sid = item.get("store_id")
            vid = item.get("volume_id")
            if not isinstance(sid, str) or not ID_RE.match(sid):
                raise BadRequest("member.store_id must be 1-128 [A-Za-z0-9_.-]")
            if not isinstance(vid, str) or not ID_RE.match(vid):
                raise BadRequest("member.volume_id must be 1-128 [A-Za-z0-9_.-]")
            key = (sid, vid)
            if key in seen:
                raise BadRequest(f"duplicate member {sid}/{vid}")
            seen.add(key)
            # Validates configuration and existence of the directory.
            self._peer_store(sid)
            members.append(Member(store_id=sid, store_path=self.peer_dirs[sid],
                                  volume_id=vid))
        dirs = {m.store_id for m in members}
        if len(dirs) < 2:
            raise BadRequest(
                "a recovery point must span at least two different store"
                " directories"
            )
        return members

    @staticmethod
    def _member_from_raw(raw: dict) -> Member:
        # Request descriptors gain a transient 'staging_root' field once
        # preparation is done; strip anything the Member value object lacks.
        fields = {k: raw[k] for k in Member.__dataclass_fields__ if k in raw}
        return Member(**fields)

    @staticmethod
    def _point_info(state: dict) -> PointInfo:
        return PointInfo(
            point_id=state["point_id"],
            created_at=state["created_at"],
            members=tuple(Member(**m) for m in state["members"]),
        )

    @staticmethod
    def _request_info(state: dict) -> RequestInfo:
        return RequestInfo(
            request_id=state["request_id"],
            point_id=state["point_id"],
            state=state["state"],
            created_at=state["created_at"],
            updated_at=state["updated_at"],
            error=state.get("error"),
            members=tuple(
                RecoveryManager._member_from_raw(m) for m in state["members"]
            ),
            finished_at=state.get("finished_at"),
        )

    # ------------------------------------------------------------------ #
    # Recovery point create / query / delete
    # ------------------------------------------------------------------ #
    def create_point(
        self, raw_members: list[dict], point_id: Optional[str] = None
    ) -> PointInfo:
        members = self._all_members(raw_members)
        pid = point_id or uuid.uuid4().hex
        if not ID_RE.match(pid):
            raise BadRequest("invalid point_id")

        # Stable cross-store lock ordering (path, volume) prevents deadlock
        # when two point creations overlap; the group flock additionally
        # serialises point-level operations within this coordinating store.
        with self.coord.group_lock():
            if self.coord.point_exists(pid):
                raise Conflict(f"recovery point {pid!r} already exists")
            ordered = sorted(members, key=lambda m: (m.store_path, m.volume_id))
            guards: list[tuple[Store, int]] = []
            anchored: list[tuple[Member, str]] = []
            try:
                for m in ordered:
                    peer = self._peer_store(m.store_id)
                    # Same qualification lock migration/restore use: a member
                    # that is migrating or being switched cannot be frozen.
                    fd = peer.acquire_recovery_guard(m.volume_id, blocking=False)
                    guards.append((peer, fd))
                    # Must be an existing, locally active volume (not deleted,
                    # migrated away or a hidden migration copy).
                    vol = peer.get_volume(m.volume_id, check_migration=False)
                    if vol.state != "active":
                        raise Conflict(
                            f"member {m.store_id}/{m.volume_id} is not active"
                            f" (state={vol.state})"
                        )
                    if peer.has_recovery_switch(m.volume_id) is not None:
                        raise Conflict(
                            f"member {m.store_id}/{m.volume_id} is inside a"
                            " restore switch"
                        )
                    root_id = peer.add_recovery_anchor(pid, m.volume_id)
                    anchored.append((m, root_id))
            except Exception:
                # Roll back any anchors already taken so a failed creation
                # leaves no partial point behind.
                for m, _root in anchored:
                    with contextlib.suppress(Exception):
                        self._peer_store(m.store_id).remove_recovery_anchor(
                            pid, m.volume_id
                        )
                raise
            finally:
                for peer, fd in guards:
                    peer.release_recovery_guard(fd)

            now = time.time()
            state = {
                "point_id": pid,
                "created_at": now,
                "members": [
                    Member(
                        store_id=m.store_id,
                        store_path=m.store_path,
                        volume_id=m.volume_id,
                        root_id=root,
                    ).to_dict()
                    for m, root in anchored
                ],
            }
            self._write_point_everywhere(state)
            return self._point_info(state)

    def get_point(self, point_id: str) -> PointInfo:
        if not self.coord.point_exists(point_id):
            raise NotFound(f"recovery point {point_id!r} not found")
        return self._point_info(self.coord.read_point(point_id))

    def list_points(self) -> list[PointInfo]:
        return [self._point_info(s) for s in self.coord.list_points()]

    def delete_point(self, point_id: str) -> None:
        if not self.coord.point_exists(point_id):
            raise NotFound(f"recovery point {point_id!r} not found")
        with self.coord.point_lock(point_id):
            # A restore in progress keeps the point and its blocks in use.
            for req in self.coord.list_requests():
                if req["point_id"] == point_id and req["state"] not in RQ_TERMINAL:
                    raise Conflict(
                        f"recovery point {point_id!r} is used by in-flight"
                        f" restore request {req['request_id']!r}"
                    )
            point = self.coord.read_point(point_id)
            # Remove every member anchor; blocks retained only by this point
            # become ordinary GC garbage on the respective stores.
            for raw in point["members"]:
                m = Member(**raw)
                with contextlib.suppress(NotFound, BadRequest):
                    peer = self._peer_store(m.store_id)
                    peer.remove_recovery_anchor(point_id, m.volume_id)
            # Drop the mirrored descriptors in every member store, then the
            # coordinator's own copy last.
            for path in self._paths_of(point["members"]):
                with contextlib.suppress(Exception):
                    RecoveryCoordinator.remove_point_at(path, point_id)
            point_dir = os.path.join(
                self.coord.coord_dir, POINTDIR_PREFIX + point_id
            )
            with contextlib.suppress(FileNotFoundError):
                os.unlink(self.coord.point_path(point_id))
            with contextlib.suppress(OSError):
                os.unlink(os.path.join(point_dir, "point.flock"))
            with contextlib.suppress(OSError):
                os.rmdir(point_dir)

    # ------------------------------------------------------------------ #
    # Restore requests
    # ------------------------------------------------------------------ #
    def _can_drive(self, state: dict) -> bool:
        """
        True only when this manager understands every member's store id.

        A request is created and driven by the group coordinator whose peer
        configuration covers the whole member set.  A server that merely hosts
        one member (and therefore receives the mirrored descriptor) must not
        run the state machine: its 'local' id names a different directory and
        the other ids are unconfigured, so it could only misresolve members and
        clobber the shared descriptor.  Such a host still honours the durable
        switch rows for admission control (check_volume_access), it just never
        drives flips.
        """
        return all(
            m.get("store_id") in self.peer_dirs for m in state["members"]
        )

    def get_request(self, request_id: str) -> RequestInfo:
        if not self.coord.request_exists(request_id):
            raise NotFound(f"recovery request {request_id!r} not found")
        return self._request_info(self.coord.read_request(request_id))

    def list_requests(self) -> list[RequestInfo]:
        return [self._request_info(s) for s in self.coord.list_requests()]

    def start_restore(
        self, point_id: str, request_id: Optional[str] = None
    ) -> RequestInfo:
        rid = request_id or uuid.uuid4().hex
        if not ID_RE.match(rid):
            raise BadRequest("invalid request_id")
        point = self.get_point(point_id)  # 404 if absent
        # The group flock arbitrates concurrent restores across web processes;
        # the per-request flock below then serialises workers of one request.
        with self.coord.group_lock():
            with self.coord.request_lock(rid):
                if self.coord.request_exists(rid):
                    existing = self.coord.read_request(rid)
                    if existing["point_id"] != point_id:
                        raise Conflict(
                            f"request_id {rid!r} is bound to recovery point "
                            f"{existing['point_id']!r}, not {point_id!r}"
                        )
                    return self._request_info(existing)

                # Refuse concurrent restores touching any of the same members.
                members = point.members
                member_keys = {(m.store_id, m.volume_id) for m in members}
                for other in self.coord.list_requests():
                    if other["state"] in RQ_TERMINAL:
                        continue
                    other_keys = {
                        (m["store_id"], m["volume_id"])
                        for m in other["members"]
                    }
                    if member_keys & other_keys:
                        raise Conflict(
                            f"restore request {other['request_id']!r} already"
                            " involves one or more of the same members"
                        )

                now = time.time()
                state = {
                    "request_id": rid,
                    "point_id": point_id,
                    "state": RQ_PREPARING,
                    "created_at": now,
                    "updated_at": now,
                    "finished_at": None,
                    "error": None,
                    "members": [m.to_dict() for m in members],
                }
                self._write_request_everywhere(state)
        return self._request_info(self.coord.read_request(rid))

    def run_restore(self, request_id: str) -> RequestInfo:
        """
        Drive one restore request to a terminal state.  Idempotent and
        resumable: any web process may call this, the per-request flock
        serialises workers, and every per-member step tolerates repetition.
        """
        with self.coord.request_lock(request_id):
            return self._drive(request_id)

    def _drive(self, request_id: str) -> RequestInfo:
        """Restore state machine; caller MUST hold the per-request flock."""
        state = self.coord.read_request(request_id)
        if state["state"] in RQ_TERMINAL:
            return self._request_info(state)
        try:
            if state["state"] == RQ_PREPARING:
                self._prepare_all(request_id)
                state = self.coord.read_request(request_id)
            if state["state"] == RQ_FLIPPING:
                self._flip_all(request_id)
                state = self.coord.read_request(request_id)
            return self._request_info(state)
        except Exception as exc:
            if state["state"] == RQ_PREPARING:
                # No head has moved: fail durably and reopen the members.
                self._mark_failed(request_id, exc)
            # During flipping a failure leaves the durable state exactly
            # where it was; the switch rows keep members quiesced and a
            # retry (same request id) resumes the remaining flips.
            raise

    def _mark_failed(self, request_id: str, exc: Exception) -> None:
        state = self.coord.read_request(request_id)
        if state["state"] in RQ_TERMINAL:
            return
        state["state"] = RQ_FAILED
        state["error"] = f"{type(exc).__name__}: {exc}"
        state["updated_at"] = time.time()
        self._persist_request(state)
        # Release every quiesced member so service resumes; no head was or will
        # be flipped for a failed prepare (flips only start after all members
        # qualified and verified).
        self._release_all(request_id, state["members"])

    def _release_all(self, request_id: str, raw_members: list[dict]) -> None:
        for raw in raw_members:
            m = self._member_from_raw(raw)
            with contextlib.suppress(Exception):
                peer = self._peer_store(m.store_id)
                peer.clear_recovery_switch(request_id, m.volume_id)
                # Withdraw any quota admission a failed/withdrawn switch held,
                # so the capacity returns to the projects immediately.
                peer.release_reservations(request_id)
        # Drop this process' qualification flocks for the request.
        for peer, _vid, fd in self._held_guards.pop(request_id, []):
            with contextlib.suppress(Exception):
                peer.release_recovery_guard(fd)

    def _prepare_all(self, request_id: str) -> None:
        """
        Qualify and verify every member before any flip can happen.

        Order: per-member durable switch row + qualification flock, then
        liveness/migration checks, then anchor existence and block
        verification through materialisation into a private staging root.
        Only when *all* members pass does the request enter 'flipping', so a
        failure leaves every volume head exactly where it was.
        """
        state = self.coord.read_request(request_id)
        point = self.get_point(state["point_id"])
        point_members = {m.key(): m for m in point.members}
        members = [self._member_from_raw(raw) for raw in state["members"]]
        ordered = sorted(members, key=lambda m: (m.store_path, m.volume_id))

        prepared: list[dict] = []
        held: list[tuple[Store, str, int]] = []

        def _release_local_guards() -> None:
            # Return the qualification flocks acquired in this call.  Only run
            # on a failed prepare: on success the fds are handed to
            # _held_guards for the flips and must stay locked.  Releasing
            # explicitly (rather than relying on frame/GC lifetime) matters
            # when the caller retains the raised exception's traceback, which
            # would otherwise keep the fds and the cross-process flock alive
            # and deadlock the next attempt on the same volumes.
            for peer, _vid, fd in held:
                with contextlib.suppress(Exception):
                    peer.release_recovery_guard(fd)
            held.clear()

        try:
            for m in ordered:
                if m.key() not in point_members:
                    raise Conflict(
                        f"request member {m.store_id}/{m.volume_id} is not part"
                        f" of point {state['point_id']}"
                    )
                anchor = point_members[m.key()]
                peer = self._peer_store(m.store_id)

                # Qualify with a blocking flock: if another process currently
                # holds the qualification (a live switch or a concurrent
                # migration finishing) we wait for it rather than failing the
                # durable group request.  The durable switch row below is what
                # keeps members quiesced across a SIGKILL of the guard holder.
                already = next(
                    (p for p in held if p[0] is peer and p[1] == m.volume_id),
                    None,
                )
                if already is None:
                    fd = peer.acquire_recovery_guard(
                        m.volume_id, blocking=True
                    )
                    held.append((peer, m.volume_id, fd))
                existing_switch = peer.has_recovery_switch(m.volume_id)
                if (
                    existing_switch is not None
                    and existing_switch["request_id"] != request_id
                ):
                    raise Conflict(
                        f"member {m.store_id}/{m.volume_id} is inside restore"
                        f" switch {existing_switch['request_id']!r}"
                    )
                peer.insert_recovery_switch(
                    request_id, m.volume_id, SWITCH_PREPARING
                )

                # Deleted, migrated away, hidden copy or an in-flight migration
                # makes the whole group restore fail, per the contract.
                from .migration import MigrationManager

                mig = MigrationManager(peer).find_job_for_volume(m.volume_id)
                if mig is not None and mig["state"] not in (
                    "completed", "cancelled", "failed"
                ):
                    raise Conflict(
                        f"member {m.store_id}/{m.volume_id} is migrating"
                        f" ({mig['state']}); group restore refused"
                    )
                vol = peer.get_volume(m.volume_id, check_migration=False)
                if vol.state != "active":
                    raise Conflict(
                        f"member {m.store_id}/{m.volume_id} is not active"
                        f" (state={vol.state})"
                    )
                anchor_root = peer.get_recovery_anchor(
                    state["point_id"], m.volume_id
                )
                if anchor_root is None or anchor_root != anchor.root_id:
                    raise NotFound(
                        f"recovery anchor for {m.store_id}/{m.volume_id} is"
                        " missing; group restore cannot proceed"
                    )

                # Materialise into a private, unreferenced staging root and
                # verify every referenced block exists and matches its hash.
                # No head moves yet; a crash leaves GC-able staging metadata.
                staging_root = f"__restore_{request_id}_{m.volume_id}"
                peer.materialize_recovery_root(
                    m.volume_id, anchor_root, staging_root
                )
                if self._restore_delay:
                    time.sleep(self._restore_delay)
                # Compute this member's net billing change from the current
                # head view to the verified restore view.  Snapshot views and
                # the other members/volumes are irrelevant to the head delta.
                conn = peer._connect()
                try:
                    old_hashes = peer._view_data_hashes(
                        peer._effective_view(conn, vol.head_root_id)
                    )
                    new_hashes = peer._view_data_hashes(
                        peer._effective_view(conn, staging_root)
                    )
                finally:
                    conn.close()
                prepared.append(
                    {
                        **m.to_dict(),
                        "root_id": anchor_root,
                        "staging_root": staging_root,
                        "project": vol.project,
                        "add_hashes": sorted(new_hashes - old_hashes),
                        "drop_hashes": sorted(old_hashes - new_hashes),
                    }
                )
        except Exception:
            # Whole-group failure: drop staging roots and reopen the members.
            for raw in prepared:
                with contextlib.suppress(Exception):
                    peer = self._peer_store(raw["store_id"])
                    self._delete_staging_root(peer, raw["staging_root"])
            self._release_all(request_id, state["members"])
            _release_local_guards()
            raise

        # Quota is judged per store directory and per project on the whole
        # group's *net* change: sum each member's genuinely-new blocks for a
        # (store, project) and admit them together.  If any project anywhere
        # lacks the headroom the whole restore stays failed with no head moved
        # (the except branch above already handles earlier failures; here a
        # quota refusal cleans up the same way).
        admission: dict[tuple[str, str, str], int] = {}
        block_sizes: dict[tuple[str, str], int] = {}
        for raw in prepared:
            key = (raw["store_id"], raw["store_path"], raw["project"])
            admission[key] = admission.get(key, 0) + len(raw["add_hashes"])
            conn = self._peer_store(raw["store_id"])._connect()
            try:
                bs_row = conn.execute(
                    "SELECT block_size FROM volumes WHERE id=?",
                    (raw["volume_id"],),
                ).fetchone()
                block_sizes[(raw["store_id"], raw["project"])] = bs_row["block_size"]
            finally:
                conn.close()
        try:
            for (store_id, _store_path, project), new_blocks in admission.items():
                peer = self._peer_store(store_id)
                peer.admit_reservation(
                    request_id,
                    project,
                    "recovery",
                    new_blocks * block_sizes[(store_id, project)],
                )
        except Exception:
            for raw in prepared:
                with contextlib.suppress(Exception):
                    peer = self._peer_store(raw["store_id"])
                    self._delete_staging_root(peer, raw["staging_root"])
                    # Withdraw this switch's admission on every touched store.
                    with contextlib.suppress(Exception):
                        peer.release_reservations(request_id)
            self._release_all(request_id, state["members"])
            _release_local_guards()
            raise

        # All members qualified, verified and quota-admitted: durably enter the
        # flip phase.  The guard fds stay held in this process for the flips; on
        # crash the kernel releases them while the durable switch rows keep
        # members quiesced for the resuming process.
        self._held_guards[request_id] = held
        state["state"] = RQ_FLIPPING
        state["updated_at"] = time.time()
        state["members"] = prepared
        self._persist_request(state)

    @staticmethod
    def _delete_staging_root(peer: Store, staging_root: str) -> None:
        conn = peer._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            conn.execute("DELETE FROM entries WHERE root_id=?", (staging_root,))
            conn.execute("DELETE FROM roots WHERE id=?", (staging_root,))
            conn.commit()
        except Exception:
            if conn.in_transaction:
                conn.rollback()
            raise
        finally:
            conn.close()

    def _flip_all(self, request_id: str) -> None:
        """Flip each member's head to its verified staging root, idempotently."""
        state = self.coord.read_request(request_id)
        held = {
            (peer.path, vid): fd for peer, vid, fd in
            self._held_guards.get(request_id, [])
        }
        for raw in state["members"]:
            staging_root = raw["staging_root"]
            m = self._member_from_raw(raw)
            peer = self._peer_store(m.store_id)

            # Use the guard this process already qualified with; after a crash
            # resume the durable switch row kept the volume quiesced and we
            # re-qualify here (non-blocking: a live conflicting holder means a
            # genuine group-level conflict, and the request stays resumable).
            fd = held.get((peer.path, m.volume_id))
            if fd is None:
                fd = peer.acquire_recovery_guard(m.volume_id, blocking=False)
                held[(peer.path, m.volume_id)] = fd
            try:
                vol = peer.get_volume(m.volume_id, check_migration=False)
                if vol.state != "active":
                    raise Conflict(
                        f"member {m.store_id}/{m.volume_id} vanished or moved"
                        " during restore; group restore failed"
                    )
                if vol.head_root_id == staging_root:
                    # Idempotent retry (or a previous process that flipped and
                    # died): keep post-restore confirmed writes untouched.
                    peer.mark_recovery_switch_committed(
                        request_id, m.volume_id
                    )
                    continue
                conn = peer._connect()
                try:
                    exists = conn.execute(
                        "SELECT 1 FROM roots WHERE id=?", (staging_root,)
                    ).fetchone()
                finally:
                    conn.close()
                if not exists:
                    # The staging root was lost (e.g. a crash before the
                    # flipping state was durable): rebuild and verify.
                    anchor_root = raw["root_id"]
                    peer.materialize_recovery_root(
                        m.volume_id, anchor_root, staging_root
                    )
                # The request's durable reservation covers this flip's net
                # growth, so it settles the ledger without an ordinary limit
                # check that another switch could otherwise be failed by.
                peer.flip_volume_head(
                    m.volume_id, staging_root, request_id=request_id
                )
                peer.mark_recovery_switch_committed(
                    request_id, m.volume_id
                )
            except Exception:
                # Keep the qualification for the resuming attempt; only the
                # durable request state (still 'flipping') drives what is left.
                raise
        self._finalize(request_id)

    def _finalize(self, request_id: str) -> None:
        state = self.coord.read_request(request_id)
        if state["state"] == RQ_COMPLETED:
            return
        member_stores: dict[str, Store] = {}
        for raw in state["members"]:
            m = self._member_from_raw(raw)
            with contextlib.suppress(Exception):
                peer = self._peer_store(m.store_id)
                member_stores[m.store_id] = peer
                peer.clear_recovery_switch(request_id, m.volume_id)
        # Every member flipped (or was already at the restore root): the
        # admitted headroom is now fully part of ordinary project usage, so the
        # reservations are withdrawn on every member store.
        for peer in member_stores.values():
            with contextlib.suppress(Exception):
                peer.release_reservations(request_id)
        state["state"] = RQ_COMPLETED
        state["error"] = None
        state["finished_at"] = time.time()
        state["updated_at"] = time.time()
        self._persist_request(state)
        for peer, _vid, fd in self._held_guards.pop(request_id, []):
            with contextlib.suppress(Exception):
                peer.release_recovery_guard(fd)

    # ------------------------------------------------------------------ #
    # Restart reconciliation
    # ------------------------------------------------------------------ #
    def recover(self) -> int:
        """
        Rebuild restore state after a process restart.

        Durable switch rows keep members quiesced even though the old worker's
        flocks were released by the kernel.  Interrupted requests are simply
        resumed; orphan switch rows (request descriptor lost) are cleared so
        they cannot wedge a volume forever.
        """
        fixed = 0
        requests = {r["request_id"]: r for r in self.coord.list_requests()}
        # Orphan switch rows on this local store first.
        for sw in self.store.list_recovery_switches():
            if sw["request_id"] not in requests:
                self.store.clear_recovery_switch(
                    sw["request_id"], sw["volume_id"]
                )
                fixed += 1
        for rid, state in requests.items():
            if state["state"] in RQ_TERMINAL:
                continue
            # A passive member host does not drive foreign-coordinator
            # requests; it only keeps their switch rows enforced locally.
            if not self._can_drive(state):
                continue
            with self.coord.request_lock(rid):
                cur = self.coord.read_request(rid)
                if cur["state"] in RQ_TERMINAL:
                    continue
                try:
                    self._drive(rid)
                    fixed += 1
                except Exception:
                    # Stays durably 'failed' (or 'flipping' awaiting the
                    # underlying fix) with a detail message; operators retry
                    # with the same request id.
                    continue
        return fixed
