"""Faults a test injects into Slurm commands and their slurmrestd endpoints.

Set and cleared over the control API (``/api/faults``), and kept in a file next
to the state file, so every process sharing the state sees the same faults: the
``sacctmgr``/``sacct``/``scontrol`` executables, the SSH plane and slurmrestd.
Without a fault the file does not exist. The interactive shell ignores faults.

A command only reads the file, so one run as a user who cannot write it (a
job's own user) goes ahead; it writes only to count a call against a fault.

Not an emulation of anything in Slurm: what a caller sees is the shape of a
failure, with whatever message the test chose.
"""

from __future__ import annotations

import fcntl
import json
import os
import sys
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Optional, TextIO

from pydantic import BaseModel, ConfigDict, Field, model_validator

FAIL, HANG, DELAY, EMPTY = "fail", "hang", "delay", "empty"
KINDS = (FAIL, HANG, DELAY, EMPTY)
TIMED = (HANG, DELAY)

# The verbs a fault can name. sacct has none. sacctmgr's ``ping`` is slurmdbd's
# (slurmrestd's /slurmdb/.../ping/); the emulator's sacctmgr has no such command.
VERBS: dict[str, tuple[str, ...]] = {
    "sacctmgr": ("add", "modify", "list", "remove", "ping"),
    "sacct": (),
    "scontrol": (
        "show",
        "create",
        "update",
        "delete",
        "suspend",
        "resume",
        "requeue",
        "write",
        "ping",
    ),
}
_VERB_ALIASES = {"sacctmgr": {"create": "add", "show": "list", "delete": "remove"}}


def canonical_verb(command: str, verb: str) -> str:
    verb = verb.lower()
    return _VERB_ALIASES.get(command, {}).get(verb, verb)


class Fault(BaseModel):
    """One fault: what it hits, what it does, and for how many calls."""

    model_config = ConfigDict(extra="forbid")

    command: str
    verb: Optional[str] = None
    kind: str
    seconds: Optional[float] = Field(default=None, gt=0, le=3600)
    message: str = "injected fault"
    exit_code: int = Field(default=1, ge=1, le=255)
    # Calls left to hit; None until cleared.
    calls: Optional[int] = Field(default=None, ge=1)

    @model_validator(mode="after")
    def _check(self) -> Fault:
        if self.command not in VERBS:
            raise ValueError(f"command must be one of {', '.join(VERBS)}")
        if self.kind not in KINDS:
            raise ValueError(f"kind must be one of {', '.join(KINDS)}")
        if self.verb is not None:
            self.verb = canonical_verb(self.command, self.verb)
            if self.verb not in VERBS[self.command]:
                known = ", ".join(VERBS[self.command]) or "none"
                raise ValueError(f"verb of {self.command} must be one of: {known}")
        if (self.kind in TIMED) != (self.seconds is not None):
            raise ValueError(f"seconds is required for {' and '.join(TIMED)}, and only for them")
        return self


def faults_file() -> Path:
    explicit = os.environ.get("SLURM_EMULATOR_FAULTS_FILE")
    if explicit:
        return Path(explicit)
    state = Path(os.environ.get("SLURM_EMULATOR_STATE_FILE", "/tmp/slurm_emulator_db.json"))
    return state.with_name(f"{state.stem}_faults.json")


def _parse(content: str) -> list[Fault]:
    return [Fault(**item) for item in json.loads(content)] if content else []


def _read() -> list[Fault]:
    """The faults, read under a shared lock; none when there is no file."""
    try:
        with faults_file().open() as f:
            fcntl.flock(f, fcntl.LOCK_SH)
            return _parse(f.read())
    except FileNotFoundError:
        return []


@contextmanager
def _locked() -> Iterator[list[Fault]]:
    """The faults, locked against every other process; changes are saved.

    The file goes when the last fault does, so that commands stop reading it.
    """
    path = faults_file()
    with _open_locked(path) as f:
        f.seek(0)
        faults = _parse(f.read())
        yield faults
        if faults:
            f.seek(0)
            f.truncate()
            json.dump([fault.model_dump() for fault in faults], f)
        else:
            # Unlinked while still locked: a writer waiting on this file
            # finds it gone once it has the lock, and opens it anew.
            path.unlink(missing_ok=True)


@contextmanager
def _open_locked(path: Path) -> Iterator[Any]:
    """The file, opened and locked for writing; the one at the path when locked."""
    while True:
        with path.open("a+") as f:
            fcntl.flock(f, fcntl.LOCK_EX)
            try:
                current = path.stat().st_ino == os.fstat(f.fileno()).st_ino
            except FileNotFoundError:
                current = False
            if current:
                yield f
                return


def list_faults() -> list[Fault]:
    return _read()


def set_fault(fault: Fault) -> None:
    """Add the fault, in place of any for the same command and verb."""
    with _locked() as faults:
        faults[:] = [f for f in faults if (f.command, f.verb) != (fault.command, fault.verb)]
        faults.append(fault)


def clear_faults(command: Optional[str] = None, verb: Optional[str] = None) -> None:
    """Remove every fault, those of one command, or the one for its verb."""
    if not _read():
        return
    if command and verb:
        verb = canonical_verb(command, verb)
    with _locked() as faults:
        faults[:] = [
            f
            for f in faults
            if (command and f.command != command) or (verb is not None and f.verb != verb)
        ]


def claim(command: str, verbs: tuple[str, ...]) -> Optional[Fault]:
    """The fault hitting this call, counted against its calls; None to go ahead.

    A fault for the verb wins over one for the whole command. Pings are health
    checks: only a fault naming ``ping`` hits them.
    """
    fault = _match(_read(), command, verbs)
    if fault is None or fault.calls is None:
        return fault
    # Counted: claim the call under the write lock, where another process may
    # have taken the last one meanwhile.
    with _locked() as faults:
        fault = _match(faults, command, verbs)
        if fault is None:
            return None
        hit = fault.model_copy()
        if fault.calls is not None:
            fault.calls -= 1
            if fault.calls == 0:
                faults.remove(fault)
        return hit


def _match(faults: list[Fault], command: str, verbs: tuple[str, ...]) -> Optional[Fault]:
    candidates = [f for f in faults if f.command == command]
    fault = next((f for f in candidates if f.verb in verbs), None)
    if fault is None and "ping" not in verbs:
        fault = next((f for f in candidates if f.verb is None), None)
    return fault


# --- Command line ---


def _cli_verbs(command: str, args: list[str]) -> tuple[str, ...]:
    if not VERBS[command]:
        return ()
    words = iter(args)
    for word in words:
        if word == "-M":
            next(words, None)
        elif not word.startswith("-"):
            return (canonical_verb(command, word),)
    return ()


def hit_command(
    command: str,
    args: list[str],
    caller_left: Optional[Callable[[], bool]] = None,
    stderr: Optional[TextIO] = None,
) -> bool:
    """Apply the fault for a command line; call before loading any state.

    Returns whether the command must do nothing and succeed. Waits out a delay,
    and exits for a failure and at the end of a hang. ``caller_left`` tells,
    where it can be known, whether whoever ran the command is gone: then it is
    dropped as soon as they are, as a killed command would be. ``stderr`` is
    where a failure's message goes, the process's own by default.
    """
    if command not in VERBS:
        return False
    fault = claim(command, _cli_verbs(command, args))
    if fault is None:
        return False
    if fault.seconds is not None and _caller_left_during(fault.seconds, caller_left):
        raise SystemExit(255)
    if fault.kind in (FAIL, HANG):
        print(f"{command}: error: {fault.message}", file=stderr or sys.stderr)
        raise SystemExit(fault.exit_code)
    return fault.kind == EMPTY


def _caller_left_during(seconds: float, caller_left: Optional[Callable[[], bool]]) -> bool:
    if caller_left is None:
        time.sleep(seconds)
        return False
    end = time.monotonic() + seconds
    while (left := end - time.monotonic()) > 0:
        if caller_left():
            return True
        time.sleep(min(left, 0.2))
    return caller_left()


# --- slurmrestd ---


def rest_command(method: str, path: str) -> Optional[tuple[str, tuple[str, ...]]]:
    """The command a slurmrestd request stands for, and the verbs it may be.

    A plain POST adds or updates, so it matches both ``add`` and ``modify``;
    the ``*_association/`` endpoints only add. None for what other commands do
    (``sbatch``, ``scancel``, ``sshare``, ``sdiag``).
    """
    parts: list[str] = [part for part in path.split("/") if part]
    if len(parts) < 3 or parts[0] not in ("slurm", "slurmdb"):
        return None
    plane, resource = parts[0], parts[2]
    result: Optional[tuple[str, tuple[str, ...]]] = None
    if plane == "slurmdb":
        if resource in ("job", "jobs"):
            result = ("sacct", ())
        elif resource == "ping":
            result = ("sacctmgr", ("ping",))
        elif method == "POST":
            only_adds = resource.endswith("_association")
            result = ("sacctmgr", ("add",) if only_adds else ("add", "modify"))
        else:
            result = ("sacctmgr", ("remove",) if method == "DELETE" else ("list",))
    elif resource == "ping":
        result = ("scontrol", ("ping",))
    elif resource in ("shares", "diag") or (method != "GET" and resource == "job"):
        result = None
    elif method == "POST":
        result = ("scontrol", ("create", "update"))
    else:
        result = ("scontrol", ("delete",) if method == "DELETE" else ("show",))
    return result


def without_records(body: dict[str, Any]) -> dict[str, Any]:
    """A response as if Slurm had found nothing."""
    return {
        key: [] if isinstance(value, list) and key not in ("errors", "warnings") else value
        for key, value in body.items()
    }
