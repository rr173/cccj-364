"""
blockvault.api — FastAPI HTTP interface for the block volume store.
"""

from __future__ import annotations

import contextlib
import threading
import time
from typing import Optional

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response
from pydantic import BaseModel, Field

from .store import BadRequest, Store, StoreError

MAX_BODY = 64 * 1024 * 1024  # cap a single request body at 64 MiB


class VolumeCreate(BaseModel):
    name: str = Field(..., min_length=1, max_length=128)
    size: int = Field(..., gt=0)
    block_size: int = 4096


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
    }


def _snapshot_dict(s) -> dict:
    return {
        "id": s.id,
        "volume_id": s.volume_id,
        "root_id": s.root_id,
        "state": s.state,
        "created_at": s.created_at,
        "deleted_at": s.deleted_at,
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


def create_app(store_path: str, gc_interval: float = 30.0) -> FastAPI:
    store = Store(store_path)
    scheduler = GcScheduler(store, gc_interval)

    @contextlib.asynccontextmanager
    async def lifespan(app: FastAPI):
        scheduler.start()
        try:
            yield
        finally:
            scheduler.stop()

    app = FastAPI(title="blockvault", version="1.0.0", lifespan=lifespan)
    app.state.store = store
    app.state.gc_scheduler = scheduler

    @app.exception_handler(StoreError)
    async def _store_error_handler(_: Request, exc: StoreError):
        return JSONResponse(
            status_code=exc.status,
            content={"error": type(exc).__name__, "detail": str(exc)},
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
    # Volumes
    # --------------------------------------------------------------- #
    @app.post("/api/v1/volumes", status_code=201)
    async def create_volume(body: VolumeCreate):
        v = store.create_volume(body.name, body.size, body.block_size)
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

    return app
