"""
blockvault.api — FastAPI HTTP interface for the block volume store.
"""

from __future__ import annotations

import contextlib
import threading
from typing import Optional

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response
from pydantic import BaseModel, Field

from .migration import (
    MigrationManager,
    MigrationUnavailable,
    ST_COMPLETED,
    TERMINAL_STATES,
)
from .recovery import (
    RecoveryManager,
    RecoveryUnavailable,
    RQ_TERMINAL,
)
from .store import (
    BadRequest,
    QuotaExceeded,
    QuotaUnavailable,
    Store,
    StoreError,
)

MAX_BODY = 64 * 1024 * 1024  # cap a single request body at 64 MiB


class VolumeCreate(BaseModel):
    name: str = Field(..., min_length=1, max_length=128)
    size: int = Field(..., gt=0)
    block_size: int = 4096
    project: Optional[str] = Field(None, min_length=1, max_length=128)


class ProjectBody(BaseModel):
    # null removes the limit (the project stays configured and unlimited);
    # a non-negative integer sets the byte ceiling.
    quota_bytes: Optional[int] = Field(None, ge=0)


class SnapshotCreate(BaseModel):
    pass


class CloneCreate(BaseModel):
    name: str = Field(..., min_length=1, max_length=128)


class RangeBody(BaseModel):
    offset: int = Field(..., ge=0)
    length: int = Field(..., ge=0)


class DiscardBody(BaseModel):
    offset: int = Field(..., ge=0)
    length: int = Field(..., ge=0)


class MigrationStart(BaseModel):
    volume_id: str = Field(..., min_length=1, max_length=128)
    target_store: str = Field(..., min_length=1, max_length=4096)
    request_id: Optional[str] = Field(None, min_length=1, max_length=128)


class RecoveryMember(BaseModel):
    store_id: str = Field(..., min_length=1, max_length=128)
    volume_id: str = Field(..., min_length=1, max_length=128)


class RecoveryPointCreate(BaseModel):
    members: list[RecoveryMember] = Field(..., min_length=1)
    point_id: Optional[str] = Field(None, min_length=1, max_length=128)


class RecoveryRestoreStart(BaseModel):
    request_id: Optional[str] = Field(None, min_length=1, max_length=128)


def _volume_dict(v) -> dict:
    return {
        "id": v.id,
        "name": v.name,
        "block_size": v.block_size,
        "size": v.size,
        "state": v.state,
        "head_root_id": v.head_root_id,
        "created_at": v.created_at,
        "deleted_at": v.deleted_at,
        "project": v.project,
    }


def _snapshot_dict(s) -> dict:
    return {
        "id": s.id,
        "volume_id": s.volume_id,
        "root_id": s.root_id,
        "state": s.state,
        "created_at": s.created_at,
        "deleted_at": s.deleted_at,
        "project": s.project,
    }


class GcScheduler:
    """Runs GC periodically in a background thread (one process' worth).

    Every web worker may start a scheduler, but the engine's gc.lock ensures
    only one GC runs at a time across the whole shared directory.
    """

    def __init__(self, store: Store, interval: float) -> None:
        self.store = store
        self.interval = interval
        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None

    def start(self) -> None:
        if self.interval <= 0 or self._thread is not None:
            return
        self._thread = threading.Thread(
            target=self._run, name="blockvault-gc", daemon=True
        )
        self._thread.start()

    def _run(self) -> None:
        # Stagger starts a little so co-located workers don't pile up.
        self._stop.wait(min(self.interval, 5.0))
        while not self._stop.is_set():
            try:
                # One non-blocking attempt to own gc.lock; the GC body must
                # run inside this single lock acquisition (never re-lock),
                # otherwise a second flock fd self-deadlocks in this process.
                with self.store.gc_lock(blocking=False) as got:
                    if got:
                        self.store._gc_locked()
            except Exception:  # pragma: no cover - background resilience
                pass
            self._stop.wait(self.interval)

    def stop(self) -> None:
        self._stop.set()


class MigrationScheduler:
    """Drives in-flight migrations in background threads.

    Every web worker may run one of these; per-job flocks guarantee that a
    single worker advances any given migration at a time, while query and
    cancel requests stay served by every worker.  After a SIGKILL the durable
    coordination files still describe the job, so a restarted process simply
    picks it up on the next tick — no in-memory bookkeeping is required.
    """

    def __init__(
        self,
        migrations: MigrationManager,
        interval: float,
        run_async: bool = True,
    ) -> None:
        self.migrations = migrations
        self.interval = interval
        self.run_async = run_async
        self._stop = threading.Event()
        self._threads: dict[str, threading.Thread] = {}
        self._guard = threading.Lock()
        self._thread: Optional[threading.Thread] = None

    def start(self) -> None:
        if self._thread is not None:
            return
        self._thread = threading.Thread(
            target=self._run, name="blockvault-migration", daemon=True
        )
        self._thread.start()

    def _run(self) -> None:
        self._stop.wait(min(self.interval, 1.0))
        while not self._stop.is_set():
            try:
                self.pump()
            except Exception:  # pragma: no cover - background resilience
                pass
            self._stop.wait(self.interval)

    def pump(self) -> None:
        """
        Ensure every non-terminal job has a live worker thread.

        A worker that dies (an unexpected exception, an interpreter error or
        a hard process kill that is later restarted) must not strand the job:
        each tick re-evaluates liveness and adopts any job whose previous
        worker is gone.  The per-job flock inside run() makes adoption safe —
        a job still owned by a live worker is simply skipped by the newcomer.
        """
        for job in self.migrations.list_jobs():
            rid = job["request_id"]
            if job["state"] in TERMINAL_STATES:
                with self._guard:
                    self._threads.pop(rid, None)
                continue
            with self._guard:
                t = self._threads.get(rid)
                if t is not None and t.is_alive():
                    continue
                t = threading.Thread(
                    target=self._worker,
                    args=(rid,),
                    name=f"migration-{rid[:8]}",
                    daemon=True,
                )
                self._threads[rid] = t
                t.start()

    def _worker(self, rid: str) -> None:
        # The per-job flock inside run() makes a losing worker a no-op; a
        # failed pass is durably recorded and awaits explicit continuation.
        try:
            self.migrations.run(rid)
        except Exception:
            pass

    def advance(self, rid: str) -> None:
        """Run one state-machine step, synchronously or via a worker."""
        if not self.run_async:
            self.migrations.run(rid)
            return
        with self._guard:
            t = self._threads.get(rid)
            if t is not None and t.is_alive():
                return
            t = threading.Thread(
                target=self._worker,
                args=(rid,),
                name=f"migration-{rid[:8]}",
                daemon=True,
            )
            self._threads[rid] = t
            t.start()

    def stop(self) -> None:
        self._stop.set()


class RecoveryScheduler:
    """Drives in-flight group restore requests in background threads.

    Every web worker may run one; the per-request flock in the engine makes a
    losing worker a no-op.  After a SIGKILL the durable request descriptors and
    per-member switch rows still describe the restore, so a restarted process
    resumes it on the next tick — no in-memory bookkeeping is required.
    """

    def __init__(
        self,
        recovery: RecoveryManager,
        interval: float,
        run_async: bool = True,
    ) -> None:
        self.recovery = recovery
        self.interval = interval
        self.run_async = run_async
        self._stop = threading.Event()
        self._guard = threading.Lock()
        self._threads: dict[str, threading.Thread] = {}
        self._thread: Optional[threading.Thread] = None

    def start(self) -> None:
        if self._thread is not None or self.interval <= 0:
            return
        self._thread = threading.Thread(
            target=self._run, name="blockvault-recovery", daemon=True
        )
        self._thread.start()

    def _run(self) -> None:
        self._stop.wait(min(self.interval, 1.0))
        while not self._stop.is_set():
            try:
                self.pump()
            except Exception:  # pragma: no cover - background resilience
                pass
            self._stop.wait(self.interval)

    def pump(self) -> None:
        for req in self.recovery.list_requests():
            if req.state in RQ_TERMINAL:
                with self._guard:
                    self._threads.pop(req.request_id, None)
                continue
            # Only the coordinator that understands every member store drives
            # the request; passive member hosts merely enforce switch rows.
            if not self.recovery._can_drive(
                {"members": [m.to_dict() for m in req.members]}
            ):
                continue
            with self._guard:
                t = self._threads.get(req.request_id)
                if t is not None and t.is_alive():
                    continue
                t = threading.Thread(
                    target=self._worker,
                    args=(req.request_id,),
                    name=f"recovery-{req.request_id[:8]}",
                    daemon=True,
                )
                self._threads[req.request_id] = t
                t.start()

    def _worker(self, rid: str) -> None:
        try:
            self.recovery.run_restore(rid)
        except Exception:
            pass

    def advance(self, rid: str) -> None:
        if not self.run_async:
            self.recovery.run_restore(rid)
            return
        with self._guard:
            t = self._threads.get(rid)
            if t is not None and t.is_alive():
                return
            t = threading.Thread(
                target=self._worker,
                args=(rid,),
                name=f"recovery-{rid[:8]}",
                daemon=True,
            )
            self._threads[rid] = t
            t.start()

    def stop(self) -> None:
        self._stop.set()


def create_app(
    store_path: str,
    gc_interval: float = 30.0,
    migration_interval: float = 0.5,
    migration_async: bool = True,
    peer_dirs: Optional[dict[str, str]] = None,
    recovery_interval: float = 0.5,
    recovery_async: Optional[bool] = None,
) -> FastAPI:
    store = Store(store_path)
    migrations = MigrationManager(store)
    # Rebuild/repair migration housekeeping after an unclean shutdown.
    migrations.recover()
    # Directories allowed to participate in volume-group recovery points.
    recovery = RecoveryManager(store, peer_dirs)
    # Reopen interrupted group restores; durable switch rows keep members
    # quiesced until the same request id finishes across any web process.
    recovery.recover()
    scheduler = GcScheduler(store, gc_interval)
    migration_scheduler = MigrationScheduler(
        migrations, migration_interval, run_async=migration_async
    )
    recovery_scheduler = RecoveryScheduler(
        recovery,
        recovery_interval,
        run_async=migration_async if recovery_async is None else recovery_async,
    )

    @contextlib.asynccontextmanager
    async def lifespan(app: FastAPI):
        scheduler.start()
        migration_scheduler.start()
        recovery_scheduler.start()
        try:
            yield
        finally:
            scheduler.stop()
            migration_scheduler.stop()
            recovery_scheduler.stop()

    app = FastAPI(title="blockvault", version="1.2.0", lifespan=lifespan)
    app.state.store = store
    app.state.migrations = migrations
    app.state.recovery = recovery
    app.state.gc_scheduler = scheduler
    app.state.migration_scheduler = migration_scheduler
    app.state.recovery_scheduler = recovery_scheduler

    @app.exception_handler(StoreError)
    async def _store_error_handler(_: Request, exc: StoreError):
        return JSONResponse(
            status_code=exc.status,
            content={"error": type(exc).__name__, "detail": str(exc)},
        )

    @app.exception_handler(QuotaUnavailable)
    async def _quota_unavailable_handler(_: Request, exc: QuotaUnavailable):
        # 503 + Retry-After: the project's limit is briefly frozen while a
        # migration cutover or group-restore switch holds its reservation.
        return JSONResponse(
            status_code=exc.status,
            content={"error": type(exc).__name__, "detail": str(exc)},
            headers={"Retry-After": "1"},
        )

    @app.exception_handler(QuotaExceeded)
    async def _quota_exceeded_handler(_: Request, exc: QuotaExceeded):
        # 413: the fully-computed net change would pass the project's limit;
        # the whole operation was rolled back, bytes and billing unchanged.
        return JSONResponse(
            status_code=exc.status,
            content={"error": type(exc).__name__, "detail": str(exc)},
        )

    @app.exception_handler(RecoveryUnavailable)
    async def _recovery_unavailable_handler(_: Request, exc: RecoveryUnavailable):
        # 503 + Retry-After: the member is inside a restore switch window.
        body = {
            "error": type(exc).__name__,
            "detail": str(exc),
            "request_id": getattr(exc, "request_id", None),
        }
        return JSONResponse(
            status_code=exc.status, content=body, headers={"Retry-After": "1"}
        )

    @app.exception_handler(MigrationUnavailable)
    async def _migration_unavailable_handler(_: Request, exc: MigrationUnavailable):
        # 503 + Retry-After: clients are told to retry the cutover window or
        # to re-issue the request at the advertised new location afterwards.
        body = {"error": type(exc).__name__, "detail": str(exc)}
        # The message always names the volume id; look its newest job up
        # directly rather than parsing the human-readable string.
        vid = getattr(exc, "volume_id", None)
        job = migrations.find_job_for_volume(vid) if vid else None
        if job is not None:
            body["request_id"] = job["request_id"]
            body["state"] = job["state"]
            if job["state"] == ST_COMPLETED:
                body["new_location"] = job["target_store"]
                body["volume_id"] = job["volume_id"]
        return JSONResponse(
            status_code=exc.status, content=body, headers={"Retry-After": "1"}
        )

    # --------------------------------------------------------------- #
    # Health / admin
    # --------------------------------------------------------------- #
    @app.get("/health")
    async def health():
        return {"status": "ok"}

    @app.get("/api/v1/stats")
    async def stats():
        return store.stats()

    @app.post("/api/v1/gc")
    async def run_gc():
        return store.gc().__dict__

    @app.get("/api/v1/verify")
    async def verify():
        return store.verify()

    # --------------------------------------------------------------- #
    # Project quotas (per store directory, independent billing)
    # --------------------------------------------------------------- #
    @app.put("/api/v1/projects/{name}")
    async def set_project_limit(name: str, body: ProjectBody):
        # Body present (even {}) means "configure/update"; an omitted
        # quota_bytes removes the limit while keeping the project.
        return store.set_project_limit(name, body.quota_bytes)

    @app.get("/api/v1/projects")
    async def list_projects():
        return store.list_projects()

    @app.get("/api/v1/projects/{name}")
    async def get_project(name: str):
        return store.get_project(name)

    # --------------------------------------------------------------- #
    # Volumes
    # --------------------------------------------------------------- #
    @app.post("/api/v1/volumes", status_code=201)
    async def create_volume(body: VolumeCreate):
        project = body.project or "default"
        v = store.create_volume(
            body.name, body.size, body.block_size, project=project
        )
        return _volume_dict(v)

    @app.get("/api/v1/volumes")
    async def list_volumes():
        return [_volume_dict(v) for v in store.list_volumes()]

    @app.get("/api/v1/volumes/{vid}")
    async def get_volume(vid: str):
        return _volume_dict(store.get_volume(vid))

    @app.delete("/api/v1/volumes/{vid}", status_code=204)
    async def delete_volume(vid: str):
        store.delete_volume(vid)
        return Response(status_code=204)

    # --------------------------------------------------------------- #
    # Block IO (raw bodies, ranges in headers so payloads stay binary)
    # --------------------------------------------------------------- #
    @app.get("/api/v1/volumes/{vid}/blocks")
    async def read_blocks(vid: str, offset: int, length: int):
        data = store.read(vid, offset, length)
        return Response(content=data, media_type="application/octet-stream")

    @app.put("/api/v1/volumes/{vid}/blocks")
    async def write_blocks(vid: str, request: Request, offset: int):
        body = await request.body()
        if len(body) > MAX_BODY:
            raise BadRequest(f"write body exceeds {MAX_BODY} bytes")
        written = store.write(vid, offset, body)
        return {"written": written}

    @app.post("/api/v1/volumes/{vid}/discard", status_code=200)
    async def discard(vid: str, body: DiscardBody):
        n = store.discard(vid, body.offset, body.length)
        return {"discarded": n}

    # --------------------------------------------------------------- #
    # Snapshots
    # --------------------------------------------------------------- #
    @app.post("/api/v1/volumes/{vid}/snapshots", status_code=201)
    async def create_snapshot(vid: str):
        return _snapshot_dict(store.create_snapshot(vid))

    @app.get("/api/v1/snapshots")
    async def list_snapshots(volume_id: Optional[str] = None):
        return [_snapshot_dict(s) for s in store.list_snapshots(volume_id)]

    @app.get("/api/v1/snapshots/{sid}")
    async def get_snapshot(sid: str):
        return _snapshot_dict(store.get_snapshot(sid))

    @app.delete("/api/v1/snapshots/{sid}", status_code=204)
    async def delete_snapshot(sid: str):
        store.delete_snapshot(sid)
        return Response(status_code=204)

    # --------------------------------------------------------------- #
    # Clones
    # --------------------------------------------------------------- #
    @app.post("/api/v1/snapshots/{sid}/clone", status_code=201)
    async def clone_snapshot(sid: str, body: CloneCreate):
        v = store.clone_snapshot(sid, body.name)
        return _volume_dict(v)

    # --------------------------------------------------------------- #
    # Online volume migration
    # --------------------------------------------------------------- #
    @app.post("/api/v1/migrations", status_code=202)
    async def start_migration(body: MigrationStart):
        info = migrations.start(
            body.volume_id, body.target_store, body.request_id
        )
        # The bulk copy runs in the background; clients poll progress.
        migration_scheduler.advance(info.request_id)
        return info.to_dict()

    @app.get("/api/v1/migrations")
    async def list_migrations():
        return [migrations._info(j).to_dict() for j in migrations.list_jobs()]

    @app.get("/api/v1/migrations/{rid}")
    async def migration_progress(rid: str):
        return migrations.progress(rid).to_dict()

    @app.post("/api/v1/migrations/{rid}/cancel")
    async def cancel_migration(rid: str):
        return migrations.cancel(rid).to_dict()

    @app.post("/api/v1/migrations/{rid}/continue")
    async def continue_migration(rid: str):
        info = migrations.continue_failed(rid)
        migration_scheduler.advance(rid)
        return info.to_dict()

    # --------------------------------------------------------------- #
    # Volume-group recovery points
    # --------------------------------------------------------------- #
    @app.post("/api/v1/recovery-points", status_code=201)
    async def create_recovery_point(body: RecoveryPointCreate):
        members = [m.model_dump() for m in body.members]
        info = recovery.create_point(members, body.point_id)
        return info.to_dict()

    @app.get("/api/v1/recovery-points")
    async def list_recovery_points():
        return [p.to_dict() for p in recovery.list_points()]

    @app.get("/api/v1/recovery-points/{pid}")
    async def get_recovery_point(pid: str):
        return recovery.get_point(pid).to_dict()

    @app.delete("/api/v1/recovery-points/{pid}", status_code=204)
    async def delete_recovery_point(pid: str):
        recovery.delete_point(pid)
        return Response(status_code=204)

    @app.post("/api/v1/recovery-points/{pid}/restores", status_code=202)
    async def start_restore(pid: str, body: Optional[RecoveryRestoreStart] = None):
        rid = body.request_id if body is not None else None
        info = recovery.start_restore(pid, rid)
        # Member flips run through the scheduler.  A synchronous run may finish
        # the request (including a durably recorded whole-group failure), but
        # the POST always answers 202: clients observe the outcome by polling
        # the request resource.
        try:
            recovery_scheduler.advance(info.request_id)
        except Exception:
            pass
        return recovery.get_request(info.request_id).to_dict()

    @app.get("/api/v1/recovery-requests")
    async def list_recovery_requests():
        return [r.to_dict() for r in recovery.list_requests()]

    @app.get("/api/v1/recovery-requests/{rid}")
    async def get_recovery_request(rid: str):
        return recovery.get_request(rid).to_dict()

    @app.post("/api/v1/recovery-requests/{rid}/continue", status_code=202)
    async def continue_recovery_request(rid: str):
        # Idempotent nudge: completed requests return their original result,
        # failed/flipping requests are re-driven, reusing every verified step.
        info = recovery.get_request(rid)
        if not info.done:
            recovery_scheduler.advance(rid)
        return info.to_dict()

    return app
