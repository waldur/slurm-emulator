"""Batch job submission, as slurmctld admits a ``job_desc_msg_t``.

One path for every way a job comes in: slurmrestd's ``POST /job/submit``
(``emulator/api/slurmrestd/routers/slurmctld.py``) and ``sbatch`` on the
login node (``emulator/api/ssh/server.py``), which turns its options into the
same description first, as sbatch does before its RPC
(slurm://src/sbatch/sbatch.c#_fill_job_desc_from_opts).

The caller decides who the user is (slurmrestd from the token, the SSH plane
from the login) and saves the state after a successful submission.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Optional

from emulator.core.accounting import ESLURM_USER_ID_UNKNOWN, admit_job
from emulator.core.cluster_model import job_may_access, request_fits, sync_reservations
from emulator.core.database import Job, SlurmDatabase
from emulator.core.reservations import ESLURM_RESERVATION_ACCESS, ESLURM_RESERVATION_INVALID
from emulator.core.scheduler import job_clock_now
from emulator.core.time_engine import TimeEngine
from emulator.slurm_version import at_least

# slurm://slurm/slurm_errno.h#ESLURM_REQUESTED_NODE_CONFIG_UNAVAILABLE
ESLURM_REQUESTED_NODE_CONFIG_UNAVAILABLE = 2014


@dataclass
class Submitted:
    """The new job's id, or the errno slurmctld refuses the job with."""

    job_id: Optional[int] = None
    errno: Optional[int] = None
    message: str = ""
    source: str = "slurm_submit_batch_job()"


def submit_int(value: object, default: Optional[int]) -> Optional[int]:
    """Read an int from a submit field that may be plain, a NO_VAL struct, or a string."""
    if isinstance(value, dict):
        if not value.get("set"):
            return default
        number = value.get("number", default)
        return int(number) if isinstance(number, (int, float, str)) else default
    if isinstance(value, (int, float, str)):
        try:
            return int(value)
        except (TypeError, ValueError):
            return default
    return default


def submit_nodes(job_desc: dict[str, Any]) -> int:
    """Minimum node count from ``nodes`` ("4", "2-4", "2-4:2") or ``minimum_nodes``.

    JOB_DESC_MSG_NODES parses the ``nodes`` range into min/max
    (slurm://src/plugins/data_parser/v0.0.45/parsers.c#JOB_DESC_MSG_NODES@26.05+);
    the emulator allocates the minimum (see cluster_model deviations).
    """
    value = job_desc.get("nodes")
    if isinstance(value, str) and value.strip():
        head = value.split(":", 1)[0].split("-", 1)[0].strip()
        if head.isdigit():
            return max(int(head), 1)
    count = submit_int(value, None)
    if count:
        return max(count, 1)
    minimum = submit_int(job_desc.get("minimum_nodes"), None)
    return max(minimum or 1, 1)


def submit_count(value: object) -> int:
    """Optional positive count (tasks, cpus_per_task, memory_per_node …); 0 = unset."""
    number = submit_int(value, None)
    return number if number and number > 0 else 0


def submit_exclusive(value: object) -> bool:
    """``shared`` (JOB_SHARED flags): ``none`` / ``topo`` take whole nodes."""
    flags = [value] if isinstance(value, str) else value if isinstance(value, list) else []
    return any(str(f).lower() in ("none", "topo") for f in flags)


def env_to_dict(value: object) -> dict[str, str]:
    """Job ``environment`` is a ``KEY=VALUE`` list in data_parser >=0.0.39; accept dicts too."""
    if isinstance(value, dict):
        return {str(k): str(v) for k, v in value.items()}
    if isinstance(value, list):
        out: dict[str, str] = {}
        for item in value:
            if isinstance(item, str) and "=" in item:
                key, _, val = item.partition("=")
                out[key] = val
        return out
    return {}


def submit_batch(
    db: SlurmDatabase, time_engine: TimeEngine, user: str, job_desc: dict[str, Any], script: str
) -> Submitted:
    """Admit ``job_desc`` for ``user`` and queue it PENDING."""
    partition = job_desc.get("partition") or "compute"
    # Admission as in slurmctld: the USER_ID parser must resolve the user
    # (NSS mode, slurm://src/plugins/data_parser/v0.0.45/parsers.c#USER_ID@26.05+),
    # then _job_create needs an association for the account
    # (slurm://src/slurmctld/job_mgr.c#_job_create →
    # slurm://src/common/assoc_mgr.c#assoc_mgr_fill_in_assoc). Both errnos
    # are in the slurmctld range → 422 (slurm://src/common/http.c#http_status_from_error@25.11+).
    admission = admit_job(db, user, job_desc.get("account") or "", partition)
    if admission.error is not None:
        source = (
            "job_desc_msg_t.user_id"
            if admission.error == ESLURM_USER_ID_UNKNOWN
            else "slurm_submit_batch_job()"
        )
        return Submitted(errno=admission.error, message=admission.message, source=source)
    identity = admission.identity
    account = admission.account

    # An unknown reservation, or one the job may not use, is refused at submit
    # (slurm://src/slurmctld/reservation.c#validate_job_resv,
    # slurm://src/slurmctld/reservation.c#_valid_job_access_resv).
    reservation = str(job_desc.get("reservation") or "")
    sync_reservations(db, job_clock_now(time_engine))
    if reservation:
        resv = db.reservations.get(reservation)
        probe = Job(
            job_id="0",
            account=account,
            user=user,
            state="PENDING",
            uid=identity.uid if identity else None,
            group_name=identity.group if identity else "",
        )
        errno = (
            ESLURM_RESERVATION_INVALID
            if resv is None
            else (None if job_may_access(db, resv, probe) else ESLURM_RESERVATION_ACCESS)
        )
        if errno is not None:
            return Submitted(errno=errno)

    jid = db.allocate_job_id()
    job = Job(
        job_id=str(jid),
        account=account,
        user=user,
        state="PENDING",
        submit_time=job_clock_now(time_engine),
        cluster=db.current_cluster,
        name=job_desc.get("name") or f"job_{jid}",
        partition=partition,
        qos=job_desc.get("qos") or "normal",
        working_directory=job_desc.get("current_working_directory")
        or (identity.home if identity and identity.home else f"/home/{user}"),
        script=script,
        # From 25.11 slurmctld stores the default path when none is given
        # (slurm://src/slurmctld/job_mgr.c#DEFAULT_BATCH_STDOUT_PATH@25.11+).
        standard_output=job_desc.get("standard_output")
        or ("slurm-%j.out" if at_least("25.11") else ""),
        standard_error=job_desc.get("standard_error") or "",
        standard_input=job_desc.get("standard_input") or "/dev/null",
        # Resource request (slurm://src/plugins/data_parser/v0.0.45/parsers.c#JOB_DESC_MSG@26.05+):
        # nodes / minimum_nodes, tasks, tasks_per_node, cpus_per_task,
        # memory_per_node (MB) and time_limit (minutes), each plain or NO_VAL.
        node_count=submit_nodes(job_desc),
        tasks=submit_count(job_desc.get("tasks")),
        tasks_per_node=submit_count(job_desc.get("tasks_per_node")),
        cpus_per_task=submit_count(job_desc.get("cpus_per_task")),
        memory_per_node=submit_count(job_desc.get("memory_per_node")),
        reservation=reservation,
        exclusive=submit_exclusive(job_desc.get("shared")),
        # GPU request, as job_desc carries it (``gres/gpu[:type]:N``).
        tres_per_node=str(job_desc.get("tres_per_node") or ""),
        tres_per_job=str(job_desc.get("tres_per_job") or ""),
        # ``hold: true`` is priority 0, a user hold (HOLD overloads priority in
        # slurm://src/plugins/data_parser/v0.0.45/parsers.c#JOB_DESC_MSG@26.05+).
        priority=0
        if job_desc.get("hold") is True
        else (submit_int(job_desc.get("priority"), 1) or 1),
        time_limit=submit_count(job_desc.get("time_limit")) or None,
        environment=env_to_dict(job_desc.get("environment")),
        constraints=job_desc.get("constraints") or "",
        uid=identity.uid if identity else None,
        gid=identity.gid if identity else None,
        group_name=identity.group if identity else "",
    )
    if not request_fits(job):
        return Submitted(errno=ESLURM_REQUESTED_NODE_CONFIG_UNAVAILABLE)
    db.add_job(job)
    return Submitted(job_id=jid)
