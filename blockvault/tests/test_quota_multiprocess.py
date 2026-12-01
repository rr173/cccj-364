"""
Multi-process quota contention and crash-correspondence tests.

Real uvicorn web processes share one store directory while several writer
processes hammer a tightly-limited project over HTTP.  The requirements under
test:

* competing web processes can never oversell a project's byte limit;
* every committed write is reflected in the usage and every refused write
  changes neither bytes nor billing;
* after the web processes are SIGKILLed, a freshly opened store still finds the
  committed content and the maintained usage in exact correspondence.

All payloads are small deterministic byte arrays generated at runtime.
"""
from __future__ import annotations

import json
import os
import signal
import socket
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path

SRC = str(Path(__file__).resolve().parents[1] / "src")
sys.path.insert(0, SRC)

from blockvault.store import Store  # noqa: E402

BS = 256
WRITERS = 4
ATTEMPTS = 6
QUOTA_BLOCKS = 6  # only this many distinct blocks may ever be admitted


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _wait_ready(port: int, timeout: float = 15.0) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with urllib.request.urlopen(
                f"http://127.0.0.1:{port}/health", timeout=1
            ):
                return
        except (urllib.error.URLError, ConnectionError):
            time.sleep(0.1)
    raise RuntimeError("server did not become ready")


def _start_server(store_dir: str, port: int) -> subprocess.Popen:
    env = dict(os.environ, PYTHONPATH=SRC)
    proc = subprocess.Popen(
        [sys.executable, "-m", "blockvault.cli", "--store", store_dir,
         "--host", "127.0.0.1", "--port", str(port), "--gc-interval", "1"],
        env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
    )
    _wait_ready(port)
    return proc


def _req(port, method, path, body=None, raw=False):
    url = f"http://127.0.0.1:{port}{path}"
    data = body if isinstance(body, (bytes, type(None))) else (
        json.dumps(body).encode() if body is not None else None
    )
    headers = {"content-type": "application/octet-stream"} if raw else (
        {"content-type": "application/json"} if body is not None else {})
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            payload = resp.read()
            return resp.status, (payload if raw else
                                 (json.loads(payload) if payload else None))
    except urllib.error.HTTPError as e:
        return e.code, e.read()


# A writer process: every block carries a unique (rank, seq) header so content
# hashes never collide, meaning each admitted write grows usage by exactly BS.
WRITER_SCRIPT = r"""
import json, sys, urllib.error, urllib.request
port, vid = sys.argv[1], sys.argv[2]
rank, attempts, bs = int(sys.argv[3]), int(sys.argv[4]), int(sys.argv[5])
def block(seq):
    header = (rank * 1000 + seq).to_bytes(8, "little")
    body = bytes(((i * 7 + rank * 13 + seq * 31) & 0xFF) for i in range(bs - 8))
    return header + body
ok = refused = 0
# Each attempt targets a DISTINCT lba, so an admitted block stays billed and
# the writers genuinely race for the shared project's limited headroom.
for seq in range(attempts):
    data = block(seq)
    offset = seq * bs
    req = urllib.request.Request(
        "http://127.0.0.1:" + port + "/api/v1/volumes/" + vid
        + "/blocks?offset=" + str(offset),
        data=data, method="PUT",
        headers={"content-type": "application/octet-stream"})
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            resp.read()
            ok += 1
    except urllib.error.HTTPError as e:
        e.read()
        if e.code == 413:
            refused += 1
        else:
            raise
print(json.dumps({"rank": rank, "ok": ok, "refused": refused}))
"""


def test_concurrent_writers_never_oversell_and_survive_sigkill(tmp_path):
    store_dir = str(tmp_path / "store")
    p1, p2 = _free_port(), _free_port()
    srv1 = _start_server(store_dir, p1)
    srv2 = _start_server(store_dir, p2)
    writer_procs: list[subprocess.Popen] = []
    try:
        # tightly-limited project shared by every writer's volume
        code, _ = _req(p1, "PUT", "/api/v1/projects/contended",
                       {"quota_bytes": QUOTA_BLOCKS * BS})
        assert code == 200
        volume_ids = []
        for rank in range(WRITERS):
            code, vol = _req(p1, "POST", "/api/v1/volumes",
                             {"name": f"w{rank}", "size": ATTEMPTS * BS,
                              "block_size": BS, "project": "contended"})
            assert code == 201, vol
            volume_ids.append(vol["id"])

        # background poller records the largest usage ever observed
        seen_max = {"v": 0}
        stop = threading.Event()

        def poll():
            while not stop.is_set():
                try:
                    code, info = _req(p2, "GET",
                                      "/api/v1/projects/contended")
                    if code == 200:
                        seen_max["v"] = max(seen_max["v"], info["used_bytes"])
                except Exception:
                    pass
                time.sleep(0.01)

        t = threading.Thread(target=poll, daemon=True)
        t.start()

        # spread writers across both web processes
        ports = [p1, p2]
        for rank, vid in enumerate(volume_ids):
            env = dict(os.environ, PYTHONPATH=SRC)
            writer_procs.append(subprocess.Popen(
                [sys.executable, "-c", WRITER_SCRIPT,
                 str(ports[rank % 2]), vid, str(rank), str(ATTEMPTS), str(BS)],
                env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE))
        results = []
        for proc in writer_procs:
            out, err = proc.communicate(timeout=60)
            assert proc.returncode == 0, err.decode()
            results.append(json.loads(out.decode().strip()))
        stop.set()
        t.join(timeout=5)

        total_ok = sum(r["ok"] for r in results)
        total_refused = sum(r["refused"] for r in results)
        # exactly the quota's worth of distinct blocks got in; nothing oversold
        assert total_ok == QUOTA_BLOCKS, results
        assert total_refused == WRITERS * ATTEMPTS - QUOTA_BLOCKS
        code, info = _req(p1, "GET", "/api/v1/projects/contended")
        assert code == 200
        assert info["used_bytes"] == QUOTA_BLOCKS * BS
        assert seen_max["v"] <= QUOTA_BLOCKS * BS
        assert info["reserved_bytes"] == 0

        # a limit query during normal operation stays consistent on both workers
        assert _req(p2, "GET", "/api/v1/projects/contended")[1]["used_bytes"] \
            == QUOTA_BLOCKS * BS

        # hard-kill both web processes, then reconcile on a fresh store
        srv1.send_signal(signal.SIGKILL)
        srv2.send_signal(signal.SIGKILL)
        srv1.wait(timeout=10)
        srv2.wait(timeout=10)
        srv1 = srv2 = None

        reopened = Store(store_dir)
        check = reopened.verify_project_ledger()
        assert check["ok"], check
        info = reopened.get_project("contended")
        # committed content and maintained usage correspond exactly
        assert info["used_bytes"] == QUOTA_BLOCKS * BS
        assert info["reserved_bytes"] == 0
        # every committed block is still readable; count non-zero blocks over
        # the full extent of every writer volume (commits span many lbas)
        admitted = 0
        for vid in volume_ids:
            whole = reopened.read(vid, 0, ATTEMPTS * BS)
            for lba in range(ATTEMPTS):
                if any(whole[lba * BS:(lba + 1) * BS]):
                    admitted += 1
        # one readable non-zero block per successful commit
        assert admitted == total_ok
        assert reopened.verify()["ok"]
    finally:
        for proc in writer_procs:
            if proc.poll() is None:
                proc.kill()
                proc.wait(timeout=10)
        for srv in (srv1, srv2):
            if srv is not None and srv.poll() is None:
                srv.kill()
                srv.wait(timeout=10)


def test_limit_change_returns_retry_hint_only_for_reserved_project(tmp_path):
    """While a switch holds a reservation, limit edits on that project get a
    503 retry hint; an unrelated project keeps serving normally."""
    store_dir = str(tmp_path / "store")
    port = _free_port()
    srv = _start_server(store_dir, port)
    try:
        assert _req(port, "PUT", "/api/v1/projects/alpha",
                    {"quota_bytes": 10 * BS})[0] == 200
        assert _req(port, "PUT", "/api/v1/projects/beta",
                    {"quota_bytes": 10 * BS})[0] == 200
        # simulate a durable switch reservation directly in the shared store
        Store(store_dir).admit_reservation(
            "switch-x", "alpha", "migration", 2 * BS)

        # alpha's limit is frozen for the switch window ...
        code, body = _req(port, "PUT", "/api/v1/projects/alpha",
                          {"quota_bytes": 99 * BS})
        assert code == 503, body
        # ... while the other project is fully operable
        assert _req(port, "PUT", "/api/v1/projects/beta",
                    {"quota_bytes": 20 * BS})[0] == 200
        bvol = _req(port, "POST", "/api/v1/volumes",
                    {"name": "bv", "size": BS, "block_size": BS,
                     "project": "beta"})[1]["id"]
        payload = bytes((i & 0xFF) for i in range(BS))
        assert _req(port, "PUT",
                    f"/api/v1/volumes/{bvol}/blocks?offset=0",
                    payload, raw=True)[0] == 200
        # once the switch withdraws, alpha's limit is editable again
        Store(store_dir).release_reservations("switch-x")
        assert _req(port, "PUT", "/api/v1/projects/alpha",
                    {"quota_bytes": 99 * BS})[0] == 200
    finally:
        if srv.poll() is None:
            srv.send_signal(signal.SIGKILL)
            srv.wait(timeout=10)
