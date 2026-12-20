# ruff: noqa: INP001 -- an OnDemand app directory, not a package
"""Passenger's entry point for the OnDemand system app (/pun/sys/waldur-bridge)."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from waldur_bridge import application  # noqa: F401
