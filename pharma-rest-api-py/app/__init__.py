"""REST API package initialization with sibling core path bridge for local/editable runs."""

from __future__ import annotations

from pathlib import Path
import sys

_CORE_DIR = Path(__file__).resolve().parents[2] / "pharma-intelligence-core"
if _CORE_DIR.is_dir() and str(_CORE_DIR) not in sys.path:
    sys.path.insert(0, str(_CORE_DIR))
