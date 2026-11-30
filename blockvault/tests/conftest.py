"""Shared pytest fixtures."""
from __future__ import annotations

import os
import sys

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from blockvault.store import Store  # noqa: E402


@pytest.fixture()
def store(tmp_path) -> Store:
    s = Store(str(tmp_path / "store"))
    yield s
    s.reconcile()
