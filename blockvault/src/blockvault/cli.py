"""
blockvault.cli — process entry point.

Usage:
    python -m blockvault.cli --store ./data --host 127.0.0.1 --port 8080 \
        [--gc-interval 30] [--peer-dir id1=/var/lib/bv/dir1 ...]

Set BLOCKVAULT_STORE / BLOCKVAULT_GC_INTERVAL to provide defaults via env.
Peer directories configured with --peer-dir (or BLOCKVAULT_PEER_DIRS as
'id=path,id=path') are the only other store directories that may take part in
volume-group recovery points served by this process.
"""

from __future__ import annotations

import argparse
import os

import uvicorn

from .api import create_app


def _parse_peer_dirs(values: list[str], raw_env: str | None) -> dict[str, str]:
    pairs: dict[str, str] = {}
    tokens = list(values or [])
    if raw_env:
        tokens.extend(p for p in raw_env.split(",") if p.strip())
    for token in tokens:
        if "=" not in token:
            raise SystemExit(
                f"invalid --peer-dir {token!r}; expected 'store_id=/abs/path'"
            )
        sid, path = token.split("=", 1)
        sid, path = sid.strip(), path.strip()
        if not sid or not path:
            raise SystemExit(f"invalid --peer-dir {token!r}")
        if sid in pairs:
            raise SystemExit(f"duplicate peer store id {sid!r}")
        pairs[sid] = os.path.abspath(path)
    return pairs


def main() -> None:
    parser = argparse.ArgumentParser(description="blockvault block volume server")
    parser.add_argument(
        "--store",
        default=os.environ.get("BLOCKVAULT_STORE", "./blockvault-data"),
        help="shared store directory (SQLite + block files)",
    )
    parser.add_argument("--host", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument(
        "--gc-interval",
        type=float,
        default=float(os.environ.get("BLOCKVAULT_GC_INTERVAL", "30")),
        help="background GC interval seconds; 0 disables the background thread",
    )
    parser.add_argument(
        "--migration-interval",
        type=float,
        default=float(os.environ.get("BLOCKVAULT_MIGRATION_INTERVAL", "0.5")),
        help="background migration pump interval seconds; 0 disables it",
    )
    parser.add_argument(
        "--recovery-interval",
        type=float,
        default=float(os.environ.get("BLOCKVAULT_RECOVERY_INTERVAL", "0.5")),
        help="background group-restore pump interval seconds; 0 disables it",
    )
    parser.add_argument(
        "--peer-dir",
        action="append",
        default=[],
        metavar="STORE_ID=PATH",
        help="configured peer store directory allowed in recovery points;"
        " repeatable, also via BLOCKVAULT_PEER_DIRS='id=path,id=path'",
    )
    args = parser.parse_args()

    peer_dirs = _parse_peer_dirs(
        args.peer_dir, os.environ.get("BLOCKVAULT_PEER_DIRS")
    )
    for sid, path in peer_dirs.items():
        if not os.path.isdir(path):
            raise SystemExit(
                f"peer directory {sid!r} -> {path!r} does not exist; create it"
                " before starting the service"
            )

    app = create_app(
        os.path.abspath(args.store),
        gc_interval=args.gc_interval,
        migration_interval=args.migration_interval,
        peer_dirs=peer_dirs,
        recovery_interval=args.recovery_interval,
    )
    uvicorn.run(app, host=args.host, port=args.port, log_level="warning")


if __name__ == "__main__":
    main()
