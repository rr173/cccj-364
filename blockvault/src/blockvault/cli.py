"""
blockvault.cli — process entry point.

Usage:
    python -m blockvault.cli --store ./data --host 127.0.0.1 --port 8080 \
        [--gc-interval 30]

Set BLOCKVAULT_STORE / BLOCKVAULT_GC_INTERVAL to provide defaults via env.
"""

from __future__ import annotations

import argparse
import os

import uvicorn

from .api import create_app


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
    args = parser.parse_args()

    app = create_app(
        os.path.abspath(args.store),
        gc_interval=args.gc_interval,
        migration_interval=args.migration_interval,
    )
    uvicorn.run(app, host=args.host, port=args.port, log_level="warning")


if __name__ == "__main__":
    main()
