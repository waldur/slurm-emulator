# ruff: noqa: INP001 -- an OnDemand app directory, not a package
"""Waldur bridge: an Open OnDemand system app serving a FirecREST v2 subset.

OOD has no API of its own (its developers call the dashboard's routes
internal and unstable), but every request to an OOD app already arrives
authenticated and runs as the user: Apache maps the identity provider's
user to a Unix login and hands the request to that user's own nginx (PUN),
which runs this app under Passenger *as that user*. So this app needs no
credentials and no privileges. It does what the dashboard does through
ood_core: it runs the Slurm commands as the user, on the login node the
site configured in OOD's clusters.d (``job.submit_host``), and touches files
with the user's own permissions.

It answers the FirecREST v2 paths Waldur's HPC workspace already calls, so
Waldur's FirecREST client works against it unchanged, files included:

    GET    /status/systems
    GET    /status/{system}/partitions | nodes | reservations | userinfo
    GET    /compute/{system}/jobs[?account=]        the user's jobs
    GET    /compute/{system}/jobs/{id}[/metadata]
    POST   /compute/{system}/jobs                   {"job": JobDescriptionModel}
    DELETE /compute/{system}/jobs/{id}
    GET    /filesystem/{system}/ops/ls | view | tail
    POST   /filesystem/{system}/ops/upload?path=    multipart "file"

Who may call it is Apache's business, not this app's: the site serves the
app's path with bearer tokens only, pinned to Waldur's audience (see
bridge-locations.conf), and keeps cookie sessions for the rest of OOD.

Scheduler data comes from the Slurm CLI's JSON output (``squeue --json``,
``scontrol --json show ...``, Slurm >= 22.05), which has slurmrestd's
shapes; it is mapped the way Waldur maps slurmrestd's.

Standard library only (Python >= 3.9; bin/python prefers EL9 AppStream's 3.14) plus PyYAML, which
OOD hosts have for clusters.d.
"""

from __future__ import annotations

import datetime as dt
import grp
import json
import os
import pwd
import re
import shlex
import stat
import subprocess
import sys
import time
from email.parser import BytesParser
from email.policy import HTTP
from pathlib import Path
from urllib.parse import parse_qsl

import yaml

CLUSTERS_D = Path(os.environ.get("OOD_CLUSTERS", "/etc/ood/config/clusters.d"))
COMMAND_TIMEOUT = int(os.environ.get("WALDUR_BRIDGE_COMMAND_TIMEOUT", "30"))
MAX_VIEW_BYTES = int(os.environ.get("WALDUR_BRIDGE_MAX_VIEW_BYTES", str(1024 * 1024)))
ENV_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
MAX_UPLOAD_BYTES = int(os.environ.get("WALDUR_BRIDGE_MAX_UPLOAD_BYTES", str(5 * 1024 * 1024)))
ENDED_STATES = {
    "COMPLETED", "FAILED", "CANCELLED", "TIMEOUT", "NODE_FAIL", "PREEMPTED",
    "OUT_OF_MEMORY", "BOOT_FAIL", "DEADLINE",
}  # fmt: skip


class BridgeError(Exception):
    def __init__(self, status: int, message: str):
        super().__init__(message)
        self.status = status
        self.message = message


# --- who and where -----------------------------------------------------------


def login() -> str:
    """The Unix user this app runs as: OOD's mapping of the token's user."""
    return pwd.getpwuid(os.getuid()).pw_name


def systems() -> dict[str, dict]:
    """Slurm clusters from OOD's own clusters.d, by OOD cluster id."""
    found = {}
    for path in sorted(CLUSTERS_D.glob("*.y*ml")):
        try:
            config = (yaml.safe_load(path.read_text()) or {}).get("v2") or {}
        except (OSError, yaml.YAMLError):
            continue
        job = config.get("job") or {}
        if job.get("adapter") == "slurm":
            found[path.stem] = {
                "title": (config.get("metadata") or {}).get("title") or path.stem,
                "submit_host": job.get("submit_host") or "",
                "bin": job.get("bin") or "",
                "cluster": job.get("cluster") or "",
            }
    return found


def system(name: str) -> dict:
    found = systems().get(name)
    if found is None:
        raise BridgeError(404, f"System '{name}' is not a Slurm cluster in OnDemand.")
    return found


def run(sys_cfg: dict, argv: list[str], stdin: str | None = None) -> tuple[str, str, int]:
    """A Slurm command as the user: over SSH to the submit host, as ood_core does."""
    command = list(argv)
    if sys_cfg["bin"]:
        command[0] = str(Path(sys_cfg["bin"]) / command[0])
    if sys_cfg["submit_host"]:
        command = ["ssh", "-o", "BatchMode=yes", sys_cfg["submit_host"], shlex.join(command)]
    try:
        done = subprocess.run(  # argv list, no shell on this side
            command,
            input=stdin,
            capture_output=True,
            text=True,
            timeout=COMMAND_TIMEOUT,
            check=False,
        )
    except subprocess.TimeoutExpired as e:
        raise BridgeError(504, f"{argv[0]} did not answer in {COMMAND_TIMEOUT}s.") from e
    except OSError as e:
        raise BridgeError(502, f"Cannot run {argv[0]}: {e}") from e
    return done.stdout, done.stderr, done.returncode


def slurm_json(sys_cfg: dict, argv: list[str]) -> dict:
    out, err, code = run(sys_cfg, argv)
    if code != 0:
        if "Invalid job id" in err:
            raise BridgeError(404, err.strip())
        raise BridgeError(502, err.strip() or f"{argv[0]} failed ({code})")
    try:
        return json.loads(out)
    except ValueError as e:
        raise BridgeError(502, f"{argv[0]} --json returned no JSON") from e


# --- Slurm JSON -> FirecREST shapes (as Waldur maps slurmrestd) ---------------


def _number(value):
    if isinstance(value, dict):
        if not value.get("set") or value.get("infinite"):
            return None
        return value.get("number")
    return value


def _first(value):
    if isinstance(value, list):
        return value[0] if value else None
    return value


def _expand(pattern: str, job: dict) -> str:
    """Slurm's filename patterns, as slurmstepd expands them (%j %u %x %A %a %%)."""
    if not pattern:
        return ""
    names = {
        "j": str(job.get("job_id")),
        "u": job.get("user_name") or "",
        "x": job.get("name") or "",
        "A": str(job.get("array_job_id") or job.get("job_id")),
        "a": "4294967294",
        "%": "%",
    }
    out = re.sub(
        r"%(\d*)([juxAa%])", lambda m: names[m.group(2)].zfill(int(m.group(1) or 0)), pattern
    )
    if not out.startswith("/"):
        out = f"{(job.get('current_working_directory') or '').rstrip('/')}/{out}"
    return out


def job_out(job: dict) -> dict:
    state = _first(job.get("job_state")) or ""
    exit_code = job.get("exit_code") or {}
    return {
        "jobId": str(job.get("job_id")),
        "name": job.get("name"),
        "status": {
            "state": state,
            "stateReason": job.get("state_reason"),
            "exitCode": _number(exit_code.get("return_code")),
        },
        "time": {
            "submission": _number(job.get("submit_time")),
            "start": _number(job.get("start_time")) or None,
            "end": _number(job.get("end_time")) if state in ENDED_STATES else None,
            "elapsed": None,
            "limit": _number(job.get("time_limit")),
        },
        "account": job.get("account"),
        "partition": job.get("partition"),
        "user": job.get("user_name"),
        "nodes": job.get("nodes"),
        "allocationNodes": _number(job.get("node_count")),
        "allocationCpus": _number(job.get("cpus")),
        "workingDirectory": job.get("current_working_directory"),
        "cluster": job.get("cluster"),
    }


# --- status ------------------------------------------------------------------


def list_systems(_params, _body):
    result = []
    for name, cfg in systems().items():
        out, _, code = run(cfg, ["scontrol", "ping"])
        healthy = code == 0 and " is UP" in out
        result.append(
            {
                "name": name,
                "servicesHealth": [
                    {
                        "serviceType": "scheduler",
                        "healthy": healthy,
                        "message": None if healthy else "slurmctld is not responding",
                        "lastChecked": dt.datetime.now(dt.timezone.utc).isoformat(),
                    },
                    {"serviceType": "filesystem", "healthy": True, "message": None},
                ],
            }
        )
    return 200, {"systems": result}


def partitions(name, _params, _body):
    data = slurm_json(system(name), ["scontrol", "--json", "show", "partition"])
    return 200, {
        "partitions": [
            {
                "name": p.get("name"),
                "totalNodes": (p.get("nodes") or {}).get("total"),
                "cpus": (p.get("cpus") or {}).get("total"),
            }
            for p in data.get("partitions") or []
        ]
    }


def nodes(name, _params, _body):
    data = slurm_json(system(name), ["scontrol", "--json", "show", "nodes"])
    result = []
    for node in data.get("nodes") or []:
        load = _number(node.get("cpu_load"))
        result.append(
            {
                "name": node.get("name"),
                "partitions": node.get("partitions") or [],
                "state": node.get("state") or [],
                "cpus": node.get("cpus"),
                "allocCpus": node.get("alloc_cpus"),
                "cpuLoad": load / 100 if load is not None else None,
                "freeMemory": _number(node.get("free_mem")),
                "reason": node.get("reason") or "",
            }
        )
    return 200, {"nodes": result}


def reservations(name, _params, _body):
    data = slurm_json(system(name), ["scontrol", "--json", "show", "reservation"])
    result = []
    for item in data.get("reservations") or []:
        flags = {str(f).upper() for f in item.get("flags") or []}
        result.append(
            {
                "name": item.get("name"),
                "startTime": _number(item.get("start_time")),
                "endTime": _number(item.get("end_time")),
                "nodeList": item.get("node_list") or "",
                "nodeCount": item.get("node_count"),
                "maintenance": "MAINT" in flags or "MAINTENANCE" in flags,
            }
        )
    return 200, {"reservations": result}


def userinfo(name, _params, _body):
    cfg = system(name)
    user = pwd.getpwuid(os.getuid())
    group = grp.getgrgid(user.pw_gid)
    groups = [{"id": str(g), "name": grp.getgrgid(g).gr_name} for g in os.getgroups()]
    out, _, code = run(
        cfg,
        [
            "sacctmgr",
            "-nP",
            "show",
            "associations",
            "where",
            f"user={user.pw_name}",
            "format=account",
        ],
    )
    accounts = (
        sorted({line.strip() for line in out.splitlines() if line.strip()}) if code == 0 else None
    )
    return 200, {
        "user": {"id": str(user.pw_uid), "name": user.pw_name},
        "group": {"id": str(group.gr_gid), "name": group.gr_name},
        "groups": groups,
        "accounts": None if accounts is None else [{"name": a} for a in accounts],
    }


# --- compute -------------------------------------------------------------------


def list_jobs(name, params, _body):
    argv = ["squeue", "--json", "--me", "--states=all"]
    if params.get("account"):
        argv.append(f"--account={params['account']}")
    data = slurm_json(system(name), argv)
    return 200, {"jobs": [job_out(j) for j in data.get("jobs") or []]}


def _job(cfg, job_id) -> dict:
    if not job_id.isdigit():
        raise BridgeError(400, f"'{job_id}' is not a job id.")
    jobs = slurm_json(cfg, ["scontrol", "--json", "show", "job", job_id]).get("jobs") or []
    if not jobs:
        raise BridgeError(404, f"Job {job_id} is not found.")
    return jobs[0]


def get_job(name, job_id, _params, _body):
    return 200, {"jobs": [job_out(_job(system(name), job_id))]}


def job_metadata(name, job_id, _params, _body):
    cfg = system(name)
    job = _job(cfg, job_id)
    script, _, code = run(cfg, ["scontrol", "write", "batch_script", job_id, "-"])
    return 200, {
        "jobs": [
            {
                "jobId": str(job.get("job_id")),
                "script": script if code == 0 else None,
                "standardInput": job.get("standard_input") or "/dev/null",
                "standardOutput": _expand(job.get("standard_output") or "slurm-%j.out", job),
                "standardError": _expand(
                    job.get("standard_error") or job.get("standard_output") or "slurm-%j.out", job
                ),
            }
        ]
    }


def submit_job(name, _params, body):
    job = (body or {}).get("job") or {}
    script = job.get("script")
    if not script:
        raise BridgeError(400, "The job has no script.")
    argv = ["sbatch", "--parsable"]
    options = {
        "name": "--job-name",
        "account": "--account",
        "partition": "--partition",
        "workingDirectory": "--chdir",
        "standardOutput": "--output",
        "standardError": "--error",
        "nodes": "--nodes",
        "tasksPerNode": "--ntasks-per-node",
        "cpusPerTask": "--cpus-per-task",
        "timeLimit": "--time",  # minutes, as sbatch reads a bare number
    }
    for key, flag in options.items():
        if job.get(key) not in (None, ""):
            argv.append(f"{flag}={job[key]}")
    if job.get("memoryPerNode"):
        argv.append(f"--mem={int(job['memoryPerNode'])}M")
    env = job.get("env") or {}
    for key, value in env.items():
        # sbatch splits --export on commas: "A=x,B=y" in a value would set B.
        if not ENV_NAME.fullmatch(str(key)) or "," in str(value):
            raise BridgeError(400, f"Environment variable {key!r} cannot be exported.")
    if env:
        argv.append("--export=" + ",".join(["ALL", *(f"{k}={v}" for k, v in env.items())]))
    # The script travels on stdin, as ood_core's Slurm adapter sends it.
    out, err, code = run(system(name), argv, stdin=script)
    if code != 0:
        raise BridgeError(400, err.strip() or "sbatch failed")
    return 201, {"jobId": int(out.strip().split(";")[0])}


def cancel_job(name, job_id, _params, _body):
    cfg = system(name)
    _job(cfg, job_id)
    _, err, code = run(cfg, ["scancel", job_id])
    if code != 0 or "error" in err.lower():
        status = 403 if "permission denied" in err.lower() else 400
        raise BridgeError(status, err.strip() or "scancel failed")
    return 204, None


# --- filesystem (the user's own permissions decide) -------------------------------


def _path(value: str | None) -> Path:
    if not value or not value.startswith("/"):
        raise BridgeError(400, "path must be absolute.")
    path = Path(os.path.realpath(value))
    allowed = [p for p in os.environ.get("OOD_ALLOWLIST_PATH", "").split(":") if p]
    if allowed and not any(path == Path(a) or Path(a) in path.parents for a in allowed):
        # The same allowlist OOD's file browser honours.
        raise BridgeError(403, f"{value} is outside the paths OnDemand allows.")
    return path


def _int(params: dict, key: str, default: int, low: int, high: int) -> int:
    try:
        value = int(params.get(key) or default)
    except ValueError as e:
        raise BridgeError(400, f"{key} must be a number.") from e
    if not low <= value <= high:
        raise BridgeError(400, f"{key} must be between {low} and {high}.")
    return value


def _open_regular(path: Path):
    """The file for reading, refused unless it is a regular one.

    O_NONBLOCK: opening a FIFO must not hang the user's PUN; a device such
    as /dev/zero would otherwise be read without end.
    """
    fd = os.open(path, os.O_RDONLY | os.O_NONBLOCK)
    st = os.fstat(fd)
    if not stat.S_ISREG(st.st_mode):
        os.close(fd)
        raise BridgeError(400, f"{path} is not a regular file.")
    return os.fdopen(fd, "rb"), st.st_size


def _fs_errors(fn):
    def wrapper(*args):
        try:
            return fn(*args)
        except FileNotFoundError as e:
            raise BridgeError(404, f"{e.filename}: no such file or directory") from e
        except PermissionError as e:
            raise BridgeError(403, f"{e.filename}: permission denied") from e
        except (IsADirectoryError, NotADirectoryError, UnicodeDecodeError) as e:
            raise BridgeError(400, str(e)) from e
        except OSError as e:  # ELOOP (a symlink refused), ENXIO (a FIFO), ...
            raise BridgeError(400, f"{e.filename}: {e.strerror}") from e

    return wrapper


def _mode(st_mode: int) -> str:
    return stat.filemode(st_mode)[1:]


@_fs_errors
def ls(_name, params, _body):
    path = _path(params.get("path"))
    show_hidden = str(params.get("showHidden", "false")).lower() == "true"
    entries = []
    with os.scandir(path) as it:
        for entry in sorted(it, key=lambda e: e.name):
            if entry.name.startswith(".") and not show_hidden:
                continue
            st = entry.stat(follow_symlinks=False)
            kind = "l" if entry.is_symlink() else "d" if entry.is_dir() else "-"
            entries.append(
                {
                    "name": entry.name,
                    "type": kind,
                    "linkTarget": str(Path(entry.path).readlink()) if kind == "l" else None,
                    "user": _name_of(pwd.getpwuid, st.st_uid),
                    "group": _name_of(grp.getgrgid, st.st_gid),
                    "permissions": _mode(st.st_mode),
                    "lastModified": dt.datetime.fromtimestamp(
                        st.st_mtime, dt.timezone.utc
                    ).isoformat(),
                    "size": str(st.st_size),
                }
            )
    return 200, {"output": entries}


def _name_of(lookup, ident):
    try:
        return lookup(ident)[0]
    except KeyError:
        return str(ident)


@_fs_errors
def view(_name, params, _body):
    path = _path(params.get("path"))
    size = _int(params, "size", MAX_VIEW_BYTES, 1, MAX_VIEW_BYTES)
    offset = _int(params, "offset", 0, 0, 2**62)
    f, _ = _open_regular(path)
    with f:
        f.seek(offset)
        data = f.read(size)
    if b"\0" in data:
        raise BridgeError(400, f"{path} is not a text file.")
    return 200, {"output": data.decode("utf-8", errors="replace")}


@_fs_errors
def tail(_name, params, _body):
    path = _path(params.get("path"))
    lines = _int(params, "lines", 100, 1, 5000)
    f, size = _open_regular(path)
    with f:
        f.seek(max(0, size - MAX_VIEW_BYTES))
        chunk = f.read(MAX_VIEW_BYTES)
    kept = chunk.splitlines(keepends=True)[-lines:]
    content = b"".join(kept).decode("utf-8", errors="replace")
    return 200, {
        "output": {
            "content": content,
            "contentType": "lines",
            "startPosition": size - len(b"".join(kept)),
            "endPosition": size,
        }
    }


@_fs_errors
def upload(_name, params, body_raw):
    directory = _path(params.get("path"))
    content_type, raw = body_raw
    if len(raw) > MAX_UPLOAD_BYTES:
        raise BridgeError(413, f"Uploads are limited to {MAX_UPLOAD_BYTES} bytes.")
    message = BytesParser(policy=HTTP).parsebytes(
        f"Content-Type: {content_type}\r\n\r\n".encode() + raw
    )
    part = next(
        (
            p
            for p in message.iter_parts()
            if p.get_param("name", header="content-disposition") == "file"
        ),
        None,
    )
    if part is None or not part.get_filename():
        raise BridgeError(400, "Expected a multipart 'file' field.")
    name = Path(part.get_filename()).name
    if name in ("", ".", ".."):
        raise BridgeError(400, "Bad file name.")
    target = directory / name
    # O_NOFOLLOW: a symlink named like the upload must not carry the write
    # outside the allowlist; O_NONBLOCK: nor may a FIFO hang it.
    fd = os.open(target, os.O_WRONLY | os.O_CREAT | os.O_NOFOLLOW | os.O_NONBLOCK, 0o644)
    with os.fdopen(fd, "wb") as f:
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            raise BridgeError(400, f"{target} is not a regular file.")
        f.truncate(0)
        f.write(part.get_payload(decode=True) or b"")
    return 201, None


# --- routing ---------------------------------------------------------------------

SYSTEM = r"(?P<name>[\w.-]+)"
JOB = r"(?P<job_id>[^/]+)"
ROUTES = [
    ("GET", r"/status/systems", list_systems),
    ("GET", rf"/status/{SYSTEM}/partitions", partitions),
    ("GET", rf"/status/{SYSTEM}/nodes", nodes),
    ("GET", rf"/status/{SYSTEM}/reservations", reservations),
    ("GET", rf"/status/{SYSTEM}/userinfo", userinfo),
    ("GET", rf"/compute/{SYSTEM}/jobs", list_jobs),
    ("POST", rf"/compute/{SYSTEM}/jobs", submit_job),
    ("GET", rf"/compute/{SYSTEM}/jobs/{JOB}", get_job),
    ("GET", rf"/compute/{SYSTEM}/jobs/{JOB}/metadata", job_metadata),
    ("DELETE", rf"/compute/{SYSTEM}/jobs/{JOB}", cancel_job),
    ("GET", rf"/filesystem/{SYSTEM}/ops/ls", ls),
    ("GET", rf"/filesystem/{SYSTEM}/ops/view", view),
    ("GET", rf"/filesystem/{SYSTEM}/ops/tail", tail),
    ("POST", rf"/filesystem/{SYSTEM}/ops/upload", upload),
]
COMPILED = [(m, re.compile(p), fn) for m, p, fn in ROUTES]

STATUS_TEXT = {
    200: "OK", 201: "Created", 204: "No Content", 400: "Bad Request", 403: "Forbidden",
    404: "Not Found", 405: "Method Not Allowed", 411: "Length Required",
    413: "Payload Too Large", 500: "Internal Server Error", 502: "Bad Gateway",
    504: "Gateway Timeout",
}  # fmt: skip


def _params(environ) -> dict:
    return dict(parse_qsl(environ.get("QUERY_STRING", ""), keep_blank_values=True))


def _body(environ, handler):
    length = int(environ.get("CONTENT_LENGTH") or 0)
    if length > MAX_UPLOAD_BYTES + 64 * 1024:
        raise BridgeError(413, "Request body too large.")
    raw = environ["wsgi.input"].read(length) if length else b""
    if handler is upload:
        return environ.get("CONTENT_TYPE", ""), raw
    if not raw:
        return None
    try:
        return json.loads(raw)
    except ValueError as e:
        raise BridgeError(400, "Body is not JSON.") from e


def application(environ, start_response):
    started = time.monotonic()
    method = environ.get("REQUEST_METHOD", "GET")
    path = environ.get("PATH_INFO") or "/"
    params = _params(environ)
    status, payload = 404, {"message": f"No route for {method} {path}"}
    try:
        allowed = False
        for route_method, pattern, handler in COMPILED:
            match = pattern.fullmatch(path)
            if not match:
                continue
            allowed = True
            if route_method != method:
                continue
            status, payload = handler(*match.groupdict().values(), params, _body(environ, handler))
            break
        else:
            if allowed:
                status, payload = 405, {"message": f"{method} is not allowed on {path}"}
    except BridgeError as e:
        status, payload = e.status, {"message": e.message}
    except Exception as e:  # one bad request must not kill the PUN app
        status, payload = 500, {"message": f"Bridge error: {type(e).__name__}"}
        print(f"waldur-bridge: unhandled {e!r}", file=sys.stderr)
    # One audit line per call in the user's nginx log (/var/log/ondemand-nginx/<user>/).
    print(
        json.dumps(
            {
                "event": "waldur-bridge",
                "user": login(),
                "method": method,
                "path": path,
                # What the call acted on: the file, the allocation, the new job.
                "target": params.get("path"),
                "account": params.get("account"),
                "jobId": payload.get("jobId") if isinstance(payload, dict) else None,
                "status": status,
                "ms": int((time.monotonic() - started) * 1000),
            }
        ),
        file=sys.stderr,
        flush=True,
    )
    body = b"" if payload is None else json.dumps(payload).encode()
    headers = [("Cache-Control", "no-store")]
    if payload is not None:
        headers += [("Content-Type", "application/json"), ("Content-Length", str(len(body)))]
    start_response(f"{status} {STATUS_TEXT.get(status, '')}", headers)
    return [body]
