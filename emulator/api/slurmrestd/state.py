"""Per-request emulator state for the slurmrestd app.

Mirrors the CLI commands' persistence model (dispatcher.py): every
request reloads the JSON state files, mutating handlers call
``commit()`` at the end.

Concurrency: within the slurmrestd process, requests run one at a time
from load to commit (the ``one_request_at_a_time`` middleware in app.py),
so concurrent REST requests -- a site agent's per-offering workers, say --
never lose each other's changes. Across processes it is whole-file
last-writer-wins: ``save_state``/``load_state`` hold an flock so writes
are never torn, but a REST write racing a CLI or control-API write can
lose the other side's changes.
"""

from __future__ import annotations

from typing import Annotated

from fastapi import Depends

from emulator.core.database import SlurmDatabase
from emulator.core.time_engine import TimeEngine


class RequestState:
    """Fresh database/time-engine view loaded for one request."""

    def __init__(self) -> None:
        self.time_engine = TimeEngine()
        self.database = SlurmDatabase()
        self.database.load_state()

    def commit(self) -> None:
        self.database.save_state()

    @property
    def cluster(self) -> str:
        return self.database.current_cluster

    def now_ts(self) -> int:
        """Current simulated time as a UNIX timestamp."""
        return int(self.time_engine.get_current_time().timestamp())


def get_state() -> RequestState:
    """FastAPI dependency: one RequestState per request."""
    return RequestState()


# Annotated dependency for handler signatures.
StateDep = Annotated[RequestState, Depends(get_state)]
