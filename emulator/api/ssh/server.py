"""Thin SSH front-end emulating a cluster login node.

HPC clients reach a cluster over SSH for filesystem operations, for job
stdout/stderr/script retrieval and for submit-by-path, alongside the
slurmrestd REST API. This serves that login-node role so the emulator can
stand in for a full cluster.

This is NOT a real sshd. For each SSH ``exec`` request we either:

* dispatch a Slurm command (``sacct``/``sacctmgr``/``sshare``/``sreport``/``sinfo``/
  ``scancel``/``sbatch``/``squeue``/``scontrol``/``id``) to the emulator's
  command layer, sharing the same JSON state as the REST plane; or
* run the command line for real via ``bash -c`` in a per-user sandbox home
  — real GNU coreutils produce standard GNU output. On macOS (BSD coreutils),
  Homebrew's GNU tools are auto-detected and preferred so GNU-style flags
  still work (see ``_command_env`` / ``_gnu_gnubin_dirs``).

Security: shell commands run as the emulator's own OS user, confined only
by the sandbox working directory — except in NSS mode with the emulator
running as root, where they run as the resolved login user (uid/gid/groups
from the OS), so ``id`` and file ownership match a real login node. This is
a dev/test tool — do not expose it to untrusted clients.
"""

from __future__ import annotations

import asyncio
import contextlib
import functools
import io
import json
import os
import platform
import shlex
import subprocess
from pathlib import Path
from typing import Any, Optional

from emulator.api.slurmrestd.envelope import strerror
from emulator.api.slurmrestd.schemas import ctld_job_to_dict, uint_no_val
from emulator.commands.dispatcher import SlurmEmulator
from emulator.core import nss
from emulator.core.accounting import ESLURM_USER_ID_UNKNOWN
from emulator.core.cluster_model import compress_hostlist
from emulator.core.reservations import time_str2mins
from emulator.core.scheduler import advance_job_states, job_clock_now
from emulator.core.submission import submit_batch
from emulator.slurm_version import current

try:
    import asyncssh
except ImportError:  # pragma: no cover - optional dependency
    asyncssh = None  # type: ignore[assignment]

# Slurm binaries handled by the emulator rather than the shell.
_SLURM_BINS = {
    "sacct",
    "sacctmgr",
    "sshare",
    "sreport",
    "sinfo",
    "scancel",
    "id",
    "sbatch",
    "squeue",
    "scontrol",
    "srun",
}

_SHELL_TIMEOUT = int(os.environ.get("SLURM_EMULATOR_SSH_TIMEOUT", "30"))


def _fs_root() -> Path:
    root = Path(os.environ.get("SLURM_EMULATOR_FS_ROOT", "/tmp/slurm_emulator_fs"))
    root.mkdir(parents=True, exist_ok=True)
    return root


def _user_home(user: str) -> Path:
    home = _fs_root() / "home" / (user or "root")
    home.mkdir(parents=True, exist_ok=True)
    identity = _login_identity(user)
    if identity is not None:
        _own_home(home, identity)
    return home


# Records which uid:gid a sandbox home was last handed to, so the recursive
# chown runs once per identity change rather than on every command.
_OWNER_STAMP = ".slurm-emulator-owner"


def _own_home(home: Path, identity: nss.Identity) -> None:
    """Hand ``home`` and everything in it to the login user, once per identity.

    Commands now run as the user, so files the emulator created earlier as
    root (or under a previous identity — e.g. a persisted volume from before
    NSS mode) would be EACCES for them. The stamp file avoids walking the
    tree on every command; a changed uid/gid (directory re-mapped) redoes it.
    """
    stamp = home / _OWNER_STAMP
    wanted = f"{identity.uid}:{identity.gid}"
    try:
        if stamp.read_text().strip() == wanted:
            return
    except OSError:
        pass
    for root, dirs, files in os.walk(home):
        for entry in (*dirs, *files):
            with contextlib.suppress(OSError):
                os.lchown(Path(root) / entry, identity.uid, identity.gid)
    os.chown(home, identity.uid, identity.gid)
    stamp.write_text(wanted + "\n")
    os.chown(stamp, identity.uid, identity.gid)


def _login_identity(user: str) -> Optional[nss.Identity]:
    """The OS identity shell commands should run as, or ``None`` to stay as we are.

    Only in NSS mode, only when the login user resolves, and only when the
    emulator itself is root (dropping privileges needs it). Otherwise commands
    keep running as the emulator's own OS user, as they always have.
    """
    if not nss.enabled() or os.geteuid() != 0:
        return None
    return nss.resolve(user)


def _run_as_kwargs(user: str) -> dict[str, Any]:
    """``subprocess`` keywords that run a child as the SSH login user.

    On a real login node the shell *is* the user: ``id``, file ownership and
    ``$HOME`` all reflect the login identity, and clients (FireCREST's
    ``/status/userinfo`` runs ``timeout N id`` and its filesystem calls
    ``stat``/``chown`` as the user) assume exactly that.
    """
    identity = _login_identity(user)
    if identity is None:
        return {}
    return {
        "user": identity.uid,
        "group": identity.gid,
        "extra_groups": list(identity.groups or (identity.gid,)),
    }


# --- GNU/BSD coreutils portability ---
#
# HPC clients build GNU-style command lines (stat -c, ls --full-time, date -d,
# GNU tar/sed flags, cksum/sha*sum). Linux has these natively. macOS ships BSD
# variants that reject those flags, so on Darwin we prefer Homebrew's GNU tools
# by prepending their `gnubin` dirs to PATH — transparent, and covers commands
# inside pipes. No effect on Linux.
_GNU_BREW_PKGS = ("coreutils", "gnu-tar", "findutils", "gnu-sed", "grep")
_BREW_PREFIXES = ("/opt/homebrew", "/usr/local")  # Apple Silicon, Intel


@functools.lru_cache(maxsize=1)
def _gnu_gnubin_dirs() -> tuple[str, ...]:
    """Existing Homebrew GNU-tool ``gnubin`` dirs on macOS; empty elsewhere."""
    if platform.system() != "Darwin":
        return ()
    dirs = [
        str(gnubin)
        for prefix in _BREW_PREFIXES
        for pkg in _GNU_BREW_PKGS
        if (gnubin := Path(prefix) / "opt" / pkg / "libexec" / "gnubin").is_dir()
    ]
    return tuple(dirs)


def gnu_coreutils_available() -> bool:
    """True on Linux (native GNU) or macOS with Homebrew GNU tools installed."""
    return platform.system() != "Darwin" or bool(_gnu_gnubin_dirs())


def _command_env(user: str) -> dict[str, str]:
    home = _user_home(user)
    env = {**os.environ, "HOME": str(home), "USER": user or "root", "LOGNAME": user or "root"}
    gnubin = _gnu_gnubin_dirs()
    if gnubin:
        env["PATH"] = os.pathsep.join((*gnubin, env.get("PATH", "")))
    return env


# --- Slurm command dispatch (shared state with the REST plane) ---


def _new_emulator() -> SlurmEmulator:
    return SlurmEmulator()


def _advance(emu: SlurmEmulator) -> None:
    if advance_job_states(emu.database, emu.time_engine):
        emu.database.save_state()


def _run_slurm(user: str, argv: list[str], stdin: Optional[str] = None) -> tuple[str, str, int]:
    """Dispatch a Slurm command, never letting it crash the SSH session.

    The emulator's command layer prints errors to stderr and raises
    SystemExit; we capture that stream and turn the exit into a real
    (stdout, stderr, code) triple for the SSH channel.
    """
    name = argv[0]
    args = argv[1:]
    err = io.StringIO()
    try:
        with contextlib.redirect_stderr(err):
            emu = _new_emulator()
            emu.caller = user
            if name in {"sacct", "sacctmgr", "sshare", "sreport", "sinfo", "scancel", "id"}:
                if name in {"sacct", "sshare", "sreport"}:
                    _advance(emu)
                if name == "id" and not any(not a.startswith("-") for a in args):
                    # Bare ``id`` (what FireCREST's IdCommand runs) means the
                    # calling user — the SSH login, as on a real login node.
                    if not nss.enabled():
                        return _nl(_legacy_id(user, args)), err.getvalue(), 0
                    args = [*args, user]
                out = emu.execute_command(name, args)
                code = getattr(getattr(emu, name, None), "exit_code", 0) or 0
                return _nl(out), err.getvalue(), code
            if name == "sbatch":
                return _sbatch(emu, user, args, stdin)
            if name == "squeue":
                _advance(emu)
                out, serr, code = _squeue(emu, user, args)
                return out, serr or err.getvalue(), code
            if name == "scontrol":
                _advance(emu)
                out, serr, code = _scontrol(emu, args)
                return out, serr or err.getvalue(), code
            if name == "srun":
                return "", "srun: unsupported in emulator\n", 1
    except SystemExit as exc:
        code = exc.code if isinstance(exc.code, int) else 1
        return "", err.getvalue(), code
    except Exception as exc:  # surface as command failure, not a dropped session
        return "", err.getvalue() + f"{name}: {exc}\n", 1
    return "", f"{name}: unsupported\n", 1


def _legacy_id(user: str, args: list[str]) -> str:
    """Bare ``id`` without NSS mode: the login user on the legacy identity model.

    Without NSS every user is uid 1000 and its own group (as ``scontrol show
    job`` reports), but the output keeps the coreutils shape FireCREST's
    ``/status/userinfo`` parses. The shell's own ``id`` would describe the
    emulator's OS user instead, typically root, since nothing drops privileges.
    """
    long_opts = {"user": "u", "group": "g", "groups": "G", "name": "n"}
    flags = {c for a in args if a.startswith("-") and not a.startswith("--") for c in a[1:]}
    flags.update(long_opts.get(a[2:], "") for a in args if a.startswith("--"))
    names = "n" in flags
    if "u" in flags:
        return user if names else "1000"
    if "g" in flags or "G" in flags:
        return user if names else "1000"
    return f"uid=1000({user}) gid=1000({user}) groups=1000({user})"


def _nl(text: str) -> str:
    if text and not text.endswith("\n"):
        return text + "\n"
    return text


def _flag_value(args: list[str], short: str, long: str) -> Optional[str]:
    for i, arg in enumerate(args):
        if arg in (short, long) and i + 1 < len(args):
            return args[i + 1]
        if arg.startswith(f"{long}="):
            return arg.split("=", 1)[1]
        if short and arg.startswith(short) and len(arg) > len(short) and not arg.startswith("--"):
            return arg[len(short) :]
    return None


# sbatch options the emulator reads, as slurm://src/common/slurm_opt.c#common_options
# names them: long name -> (short letter, job_desc field or None, takes a value).
_SBATCH_OPTIONS: dict[str, tuple[str, Optional[str], bool]] = {
    "account": ("A", "account", True),
    "partition": ("p", "partition", True),
    "job-name": ("J", "name", True),
    "output": ("o", "standard_output", True),
    "error": ("e", "standard_error", True),
    "input": ("i", "standard_input", True),
    "chdir": ("D", "current_working_directory", True),
    "nodes": ("N", "nodes", True),
    "ntasks": ("n", "tasks", True),
    "ntasks-per-node": ("", "tasks_per_node", True),
    "cpus-per-task": ("c", "cpus_per_task", True),
    "mem": ("", "memory_per_node", True),
    "time": ("t", "time_limit", True),
    "reservation": ("", "reservation", True),
    "qos": ("q", "qos", True),
    "constraint": ("C", "constraints", True),
    "gres": ("", None, True),
    "gpus": ("G", None, True),
    "export": ("", None, True),
    "exclusive": ("", None, False),
    "hold": ("H", "hold", False),
    "parsable": ("", None, False),
    "quiet": ("Q", None, False),
}
# Options a batch script commonly carries that the emulator does not model:
# accepted and ignored (intentional deviation; real sbatch acts on them), so
# ordinary scripts are not refused. Same table, same getopt rules.
_SBATCH_IGNORED: dict[str, tuple[str, bool]] = {
    "mail-type": ("", True),
    "mail-user": ("", True),
    "mem-per-cpu": ("", True),
    "mem-per-gpu": ("", True),
    "gpus-per-node": ("", True),
    "gpus-per-task": ("", True),
    "cpus-per-gpu": ("", True),
    "nodelist": ("w", True),
    "exclude": ("x", True),
    "dependency": ("d", True),
    "begin": ("b", True),
    "signal": ("", True),
    "comment": ("", True),
    "licenses": ("L", True),
    "wckey": ("", True),
    "distribution": ("m", True),
    "open-mode": ("", True),
    "mincpus": ("", True),
    "ntasks-per-core": ("", True),
    "ntasks-per-socket": ("", True),
    "threads-per-core": ("", True),
    "hint": ("", True),
    "nice": ("", True),
    "requeue": ("", False),
    "no-requeue": ("", False),
    "oversubscribe": ("s", False),
    "overcommit": ("O", False),
    "wait": ("W", False),
    "verbose": ("v", False),
}
for _name, (_short, _takes) in _SBATCH_IGNORED.items():
    _SBATCH_OPTIONS[_name] = (_short, None, _takes)
_SBATCH_SHORT = {short: long for long, (short, _, _) in _SBATCH_OPTIONS.items() if short}


class _SbatchUsageError(ValueError):
    pass


def _sbatch_options(args: list[str]) -> tuple[dict[str, Any], list[str]]:
    """Parse sbatch's options up to the script name: ``({long: value}, rest)``.

    getopt_long rules: ``--opt=v``/``--opt v``/``-Xv``/``-X v``; option
    parsing stops at the first operand, the script, which is followed by its
    own arguments (slurm://src/sbatch/opt.c#process_options_first_pass).
    """
    options: dict[str, Any] = {}
    args = list(args)
    i = 0
    while i < len(args):
        arg = args[i]
        if arg == "--":
            return options, args[i + 1 :]
        if not arg.startswith("-") or arg == "-":
            return options, args[i:]
        if arg.startswith("--"):
            name, eq, value = arg[2:].partition("=")
            name = _long_option(name, arg)
        else:
            name, value = _SBATCH_SHORT.get(arg[1], ""), arg[2:]
            eq = "=" if value else ""
            if not name:
                raise _SbatchUsageError(f"sbatch: invalid option -- '{arg[1]}'")
            if value and not _SBATCH_OPTIONS[name][2]:
                # Clustered flags: -Hv is -H -v.
                args.insert(i + 1, f"-{value}")
                value, eq = "", ""
        if name == "array":
            message = "sbatch: error: job arrays are not emulated"
            raise _SbatchUsageError(message)
        takes_value = _SBATCH_OPTIONS[name][2]
        if takes_value and not eq:
            if i + 1 >= len(args):
                raise _SbatchUsageError(f"sbatch: option '{arg}' requires an argument")
            i += 1
            value = args[i]
        options[name] = value if takes_value else True
        i += 1
    return options, []


def _long_option(name: str, arg: str) -> str:
    """getopt_long: an exact name, or an unambiguous prefix of one."""
    if name in _SBATCH_OPTIONS or name == "array":
        return name
    matches = [option for option in _SBATCH_OPTIONS if option.startswith(name)]
    if len(matches) == 1:
        return matches[0]
    if matches:
        raise _SbatchUsageError(f"sbatch: option '{arg}' is ambiguous")
    raise _SbatchUsageError(f"sbatch: unrecognized option '{arg}'")


def _script_directives(script: str) -> list[str]:
    """``#SBATCH`` (and legacy ``#SLURM``) arguments, until the first command line.

    slurm://src/sbatch/opt.c#_opt_batch_script: blank lines and other comments
    are skipped; the first line that is neither ends the directives.
    """
    tokens: list[str] = []
    for line in script.splitlines()[1:]:
        stripped = line.strip()
        if not stripped:
            continue
        for magic in ("#SBATCH", "#SLURM"):
            if stripped.startswith(magic):
                body = stripped[len(magic) :].split(" #", 1)[0]
                try:
                    tokens.extend(shlex.split(body, comments=False))
                except ValueError:  # an unclosed quote runs to the end of the line
                    tokens.extend(body.split())
                break
        else:
            if stripped.startswith("#"):
                continue
            break
    return tokens


def _mem_mb(value: str) -> int:
    """``--mem`` in megabytes (slurm://src/common/proc_args.c#str_to_mbytes)."""
    text = value.strip().upper()
    scale = {"K": 1 / 1024, "M": 1, "G": 1024, "T": 1024 * 1024}
    if text and text[-1] in scale:
        return int(float(text[:-1]) * scale[text[-1]])
    return int(text)


def _sbatch_script(user: str, path: str) -> Optional[str]:
    """The script at ``path`` on the cluster (relative to the login's home).

    sbatch runs as the login, so it reads the file with the login's
    permissions: the read goes through the same run-as shell as every
    filesystem command, never the server's own (often root) identity, and
    stays inside the emulated filesystem.
    """
    root = _fs_root().resolve()
    file = (root / path.lstrip("/") if path.startswith("/") else _user_home(user) / path).resolve()
    if not file.is_relative_to(root):
        return None
    out, _, code = _run_shell(user, f"cat -- {shlex.quote(str(file))}")
    return out if code == 0 else None


def sbatch_script_operand(args: list[str]) -> Optional[str]:
    """The script file named on the command line, if any (else stdin is read)."""
    try:
        _, rest = _sbatch_options(args)
    except _SbatchUsageError:
        return None
    return rest[0] if rest else None


def _sbatch(
    emu: SlurmEmulator, user: str, args: list[str], stdin: Optional[str] = None
) -> tuple[str, str, int]:
    """``sbatch [options] [script [args]]`` -- the script from a file or stdin.

    Options from ``#SBATCH`` lines first, the command line wins
    (slurm://src/sbatch/opt.c#process_options_second_pass); then the same
    admission as slurmrestd's submit (emulator/core/submission.py).
    """
    try:
        cli, rest = _sbatch_options(args)
    except _SbatchUsageError as exc:
        return "", f'{exc}\nTry "sbatch --help" for more information\n', 1
    if rest:
        script = _sbatch_script(user, rest[0])
        if script is None:
            # slurm://src/sbatch/sbatch.c#_get_script_buffer
            return "", f"sbatch: error: Unable to open file {rest[0]}\n", 1
    else:
        script = stdin or ""
        if not script:
            return "", "sbatch: error: Batch script is empty!\n", 1
    if not script.startswith("#!"):
        # slurm://src/sbatch/sbatch.c#has_shebang
        return (
            "",
            "sbatch: error: This does not look like a batch script.  The first\n"
            "sbatch: error: line must start with #! followed by the path to an"
            " interpreter.\n"
            "sbatch: error: For instance: #!/bin/sh\n",
            1,
        )
    try:
        options, _ = _sbatch_options(_script_directives(script))
    except _SbatchUsageError as exc:
        return "", f"{exc}\n", 1
    options.update(cli)
    job_desc: dict[str, Any] = {}
    try:
        for name, value in options.items():
            field = _SBATCH_OPTIONS[name][1]
            if field is None:
                continue
            if field == "time_limit":
                minutes = time_str2mins(str(value))
                if minutes is None:
                    return "", "sbatch: error: Invalid time limit specification\n", 1
                job_desc[field] = minutes
            elif field == "memory_per_node":
                job_desc[field] = _mem_mb(str(value))
            elif field in ("tasks", "tasks_per_node", "cpus_per_task"):
                job_desc[field] = int(value)
            else:
                job_desc[field] = value
    except ValueError:
        return "", f"sbatch: error: invalid {name} value: {value}\n", 1
    if options.get("exclusive"):
        job_desc["shared"] = ["none"]
    gres_args = [f"--{k}={v}" for k, v in options.items() if k in ("gres", "gpus")]
    job_desc.update(_sbatch_gpus(gres_args))
    export = str(options.get("export") or "")
    job_desc["environment"] = [item for item in export.split(",") if "=" in item]

    submitted = submit_batch(emu.database, emu.time_engine, user, job_desc, script)
    if submitted.errno is not None:
        if submitted.errno == ESLURM_USER_ID_UNKNOWN:
            return "", f"sbatch: error: {submitted.message}\n", 1
        reason = strerror(submitted.errno)
        return "", f"sbatch: error: Batch job submission failed: {reason}\n", 1
    emu.database.save_state()
    if options.get("parsable"):
        return f"{submitted.job_id}\n", "", 0
    # slurm://src/sbatch/sbatch.c#"Submitted batch job %u"
    return f"Submitted batch job {submitted.job_id}\n", "", 0


def _sbatch_gpus(args: list[str]) -> dict[str, str]:
    """``--gres=gpu:1`` / ``--gpus=[type:]1`` as job_desc's tres_per_node / tres_per_job.

    sbatch prefixes each GRES with ``gres/`` (slurm://src/common/slurm_opt.c#arg_set_gres,
    slurm://src/common/slurm_opt.c#slurm_opt_create_job_desc).
    """
    fields = {}
    gres_opt = next(
        (a.split("=", 1)[1] for a in args if a.startswith("--gres=")),
        next((args[i + 1] for i, a in enumerate(args[:-1]) if a == "--gres"), None),
    )
    if gres_opt:
        fields["tres_per_node"] = ",".join(f"gres/{g.strip()}" for g in gres_opt.split(",") if g)
    gpus = _flag_value(args, "-G", "--gpus")
    if gpus:
        fields["tres_per_job"] = f"gres/gpu:{gpus}"
    return fields


def _squeue_text(emu) -> str:
    st_map = {
        "PENDING": "PD",
        "RUNNING": "R",
        "SUSPENDED": "S",
        "COMPLETED": "CD",
        "CANCELLED": "CA",
        "FAILED": "F",
    }
    header = "JOBID PARTITION NAME USER ST TIME NODES NODELIST(REASON)"
    rows = [header]
    for job in emu.database.jobs.values():
        if job.cluster != emu.database.current_cluster:
            continue
        st = st_map.get(job.state, job.state[:2])
        # NODELIST(REASON): the allocated hostlist, or the pending reason in
        # parentheses (slurm://src/squeue/print.c#_print_job_reason_list).
        if job.node_list:
            where = compress_hostlist(job.node_list)
        elif job.state == "PENDING":
            where = f"({job.state_reason or 'None'})"
        else:
            where = ""
        rows.append(
            f"{job.job_id} {job.partition} {job.name} {job.user} {st} 0:00 {job.node_count} {where}"
        )
    return "\n".join(rows)


# Job states squeue shows without --states: not finished, or still completing
# (slurm://src/squeue/print.c#_filter_job).
_SQUEUE_DEFAULT_STATES = {"PENDING", "RUNNING", "SUSPENDED", "COMPLETING", "CONFIGURING"}


def _squeue(emu, user: str, args: list[str]) -> tuple[str, str, int]:
    """``squeue``; ``--json`` dumps OPENAPI_JOB_INFO_RESP.

    The JSON is filtered like the text listing
    (slurm://src/squeue/print.c#squeue_filter_jobs_for_json).
    """
    if "--json" not in args:
        return _nl(_squeue_text(emu)), "", 0
    users = _csv(_flag_value(args, "-u", "--user"))
    if "--me" in args:
        users = [user]
    accounts = _csv(_flag_value(args, "-A", "--account"))
    job_ids = _csv(_flag_value(args, "-j", "--jobs"))
    states = {s.upper() for s in _csv(_flag_value(args, "-t", "--states"))}
    jobs = []
    for job in sorted(emu.database.jobs.values(), key=lambda j: int(j.job_id or 0)):
        if job.cluster != emu.database.current_cluster:
            continue
        if users and job.user not in users:
            continue
        if accounts and job.account.lower() not in {a.lower() for a in accounts}:
            continue
        if job_ids and str(job.job_id) not in job_ids:
            continue
        if "ALL" not in states and job.state not in (states or _SQUEUE_DEFAULT_STATES):
            continue
        jobs.append(ctld_job_to_dict(job))
    now = uint_no_val(int(job_clock_now(emu.time_engine).timestamp()))
    release = current()
    body = {
        "jobs": jobs,
        "last_backfill": now,
        "last_update": now,
        "meta": {
            "plugin": {"type": "", "name": "", "data_parser": f"data_parser/{release.api_version}"},
            "command": [],
            "slurm": {
                "version": release.version_parts,
                "release": release.release,
                "cluster": emu.database.current_cluster,
            },
        },
        "errors": [],
        "warnings": [],
    }
    return json.dumps(body, indent=2) + "\n", "", 0


def _csv(value: Optional[str]) -> list[str]:
    return [v.strip() for v in (value or "").split(",") if v.strip()]


def _scontrol(emu, args: list[str]) -> tuple[str, str, int]:
    # The same emulator as the CLI dispatcher (emulator/commands/scontrol.py):
    # reservations, show job / partition, write batch_script, ping.
    err = io.StringIO()
    with contextlib.redirect_stderr(err):
        out = emu.scontrol.handle_command(args)
    return out, err.getvalue(), emu.scontrol.exit_code


# --- Shell (filesystem) dispatch ---


def _shell_context(user: str) -> tuple[Path, dict[str, str], dict[str, Any]]:
    """(cwd, env, run-as kwargs) for a shell command by ``user`` — blocking."""
    return _user_home(user), _command_env(user), _run_as_kwargs(user)


def _run_shell(user: str, command: str) -> tuple[str, str, int]:
    home, env, run_as = _shell_context(user)
    try:
        proc = subprocess.run(
            ["/bin/bash", "-c", command],
            cwd=str(home),
            capture_output=True,
            text=True,
            timeout=_SHELL_TIMEOUT,
            env=env,
            check=False,
            **run_as,
        )
    except subprocess.TimeoutExpired:
        return "", "command timed out\n", 124
    return proc.stdout, proc.stderr, proc.returncode


async def _run_shell_async(user: str, command: str, process) -> tuple[str, str, int]:
    """Run a shell command, streaming the SSH channel's stdin into it.

    Clients upload small files with ``base64 -d > path``, streaming the content
    over stdin, so the channel's stdin must reach the subprocess or the file
    lands empty. Commands that read no stdin still finish normally — we stop
    pumping once the process exits.
    """
    # Home, env and identity may hit NSS (the directory) — resolve them off
    # the event loop.
    home, env, run_as = await asyncio.get_event_loop().run_in_executor(None, _shell_context, user)
    try:
        proc = await asyncio.create_subprocess_exec(
            "/bin/bash",
            "-c",
            command,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            cwd=str(home),
            env=env,
            **run_as,
        )
    except OSError as exc:
        return "", f"{exc}\n", 1

    # All three streams are PIPEs above; guard narrows the Optional types.
    child_stdin, child_stdout, child_stderr = proc.stdin, proc.stdout, proc.stderr
    if child_stdin is None or child_stdout is None or child_stderr is None:  # pragma: no cover
        return "", "failed to open command pipes\n", 1

    async def pump_stdin() -> None:
        try:
            while True:
                data = await process.stdin.read(65536)
                if not data:  # SSH client sent EOF
                    break
                child_stdin.write(data if isinstance(data, bytes) else data.encode())
                await child_stdin.drain()
        except Exception:  # channel closed / process gone — stop feeding
            pass
        finally:
            with contextlib.suppress(Exception):
                child_stdin.close()

    stdin_task = asyncio.create_task(pump_stdin())
    try:
        out_b, err_b = await asyncio.wait_for(
            asyncio.gather(child_stdout.read(), child_stderr.read()),
            timeout=_SHELL_TIMEOUT,
        )
        await proc.wait()
        code = proc.returncode or 0
    except asyncio.TimeoutError:
        proc.kill()
        out_b, err_b, code = b"", b"command timed out\n", 124
    finally:
        stdin_task.cancel()
    return out_b.decode(errors="replace"), err_b.decode(errors="replace"), code


# ``timeout`` options that take a value (coreutils): -s/--signal, -k/--kill-after.
_TIMEOUT_VALUE_OPTS = {"-s", "--signal", "-k", "--kill-after"}


def _strip_timeout(argv: list[str]) -> list[str]:
    """Drop a leading ``timeout [OPTION]... DURATION`` wrapper.

    Clients run every SSH command through coreutils ``timeout`` (FireCREST's
    BaseCommandWithTimeout sends ``timeout 10 id``, ``timeout 10 sacct …``);
    the wrapped command is what must be matched against the emulated Slurm
    binaries. The shell path is left alone — the real ``timeout`` works there.
    """
    if not argv or Path(argv[0]).name != "timeout":
        return argv
    i = 1
    while i < len(argv) and argv[i].startswith("-"):
        i += 2 if argv[i] in _TIMEOUT_VALUE_OPTS else 1
    return argv[i + 1 :]  # skip DURATION too


def _slurm_argv(command: str) -> Optional[list[str]]:
    """Return the parsed argv if this command is an emulator-handled Slurm binary."""
    stripped = command.strip()
    if not stripped:
        return None
    head = stripped.split(None, 1)[0]
    if Path(head).name not in _SLURM_BINS and Path(head).name != "timeout":
        return None
    argv = _strip_timeout(shlex.split(command))
    if not argv or Path(argv[0]).name not in _SLURM_BINS:
        return None
    argv[0] = Path(argv[0]).name
    if argv[0] == "id" and not nss.enabled() and any(not a.startswith("-") for a in argv[1:]):
        # Without NSS mode only a bare ``id`` (the login user) is ours: ``id
        # <name>`` goes to the shell's coreutils ``id``, as it always has.
        return None
    return argv


# --- asyncssh wiring ---


async def _handle_process(process) -> None:  # pragma: no cover - needs a live socket
    command = process.command
    user = process.get_extra_info("username") or "root"
    if not command:
        process.stdout.write("slurm-emulator ssh: interactive shell not supported\n")
        process.exit(0)
        return
    try:
        argv = _slurm_argv(command)
    except ValueError:
        process.stderr.write("parse error\n")
        process.exit(2)
        return

    if argv is not None:
        # sbatch without a script file reads the script from stdin, as
        # ood_core's Slurm adapter sends it; other Slurm commands read none.
        stdin = None
        if argv[0] == "sbatch" and sbatch_script_operand(argv[1:]) is None:
            stdin = await process.stdin.read()
        loop = asyncio.get_event_loop()
        stdout, stderr, code = await loop.run_in_executor(None, _run_slurm, user, argv, stdin)
    else:
        # Shell/filesystem commands may receive stdin (e.g. base64 -d > file).
        stdout, stderr, code = await _run_shell_async(user, command, process)

    if stdout:
        process.stdout.write(stdout)
    if stderr:
        process.stderr.write(stderr)
    process.exit(code)


def _server_factory():  # pragma: no cover - needs asyncssh
    class _EmulatorSSHServer(asyncssh.SSHServer):
        def connection_made(self, conn) -> None:
            self._conn = conn

        def begin_auth(self, username: str) -> bool:
            # False => no authentication required; the client may still offer a
            # key/password, the server just accepts the connection (dev tool).
            return False

    return _EmulatorSSHServer()


def _host_key():  # pragma: no cover - needs asyncssh
    path = os.environ.get("SLURM_EMULATOR_SSH_HOST_KEY")
    if path and Path(path).exists():
        return path
    key = asyncssh.generate_private_key("ssh-rsa")
    if path:
        key.write_private_key(path)
        return path
    return key


async def _serve(host: str, port: int) -> None:  # pragma: no cover - needs a live socket
    await asyncssh.listen(
        host,
        port,
        server_factory=_server_factory,
        server_host_keys=[_host_key()],
        process_factory=_handle_process,
    )
    print(f"slurm-ssh-emulator listening on {host}:{port}")
    await asyncio.Future()  # run forever


def main() -> None:
    """Console-script entry point for ``slurm-ssh-emulator``."""
    if asyncssh is None:
        msg = (
            "asyncssh is required for the SSH plane. Install with: "
            "uv sync --extra ssh  (or pip install 'slurm-emulator[ssh]')"
        )
        raise SystemExit(msg)
    host = os.environ.get("SLURM_EMULATOR_SSH_HOST", "0.0.0.0")
    port = int(os.environ.get("SLURM_EMULATOR_SSH_PORT", "2222"))
    if not gnu_coreutils_available():
        print(
            "warning: GNU coreutils not found on macOS — HPC clients send GNU-style "
            "commands (stat -c, ls --full-time, tar ...) that BSD tools reject. "
            "Install with: brew install coreutils gnu-tar findutils gnu-sed grep"
        )
    elif _gnu_gnubin_dirs():
        print(f"using GNU tools from: {os.pathsep.join(_gnu_gnubin_dirs())}")
    try:
        asyncio.run(_serve(host, port))
    except (OSError, KeyboardInterrupt) as exc:
        raise SystemExit(str(exc)) from exc


if __name__ == "__main__":
    main()
