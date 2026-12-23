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
import os
import platform
import shlex
import subprocess
from collections.abc import Callable
from pathlib import Path
from typing import Any, Optional

from emulator.commands.dispatcher import SlurmEmulator
from emulator.core import faults, nss
from emulator.core.accounting import ESLURM_USER_ID_UNKNOWN, admit_job
from emulator.core.cluster_model import compress_hostlist
from emulator.core.database import Job
from emulator.core.scheduler import advance_job_states, job_clock_now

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


def _run_slurm(
    user: str, argv: list[str], caller_left: Optional[Callable[[], bool]] = None
) -> tuple[str, str, int]:
    """Dispatch a Slurm command, never letting it crash the SSH session.

    The emulator's command layer prints errors to stderr and raises
    SystemExit; we capture that stream and turn the exit into a real
    (stdout, stderr, code) triple for the SSH channel. ``caller_left`` tells
    whether the session is gone, for a fault's wait (emulator/core/faults.py).
    """
    name = argv[0]
    args = argv[1:]
    err = io.StringIO()
    try:
        # Outside the redirect, which is process-wide: another command starting
        # or ending during a fault's wait would swap the two's stderr.
        if faults.hit_command(name, args, caller_left, err):
            return "", "", 0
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
                return _sbatch(emu, user, args)
            if name == "squeue":
                _advance(emu)
                return _nl(_squeue(emu)), err.getvalue(), 0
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


def _sbatch(emu: SlurmEmulator, user: str, args: list[str]) -> tuple[str, str, int]:
    name = _flag_value(args, "-J", "--job-name") or "batch"
    partition = _flag_value(args, "-p", "--partition") or "compute"
    script_path = next((a for a in args if not a.startswith("-")), "")
    # Same admission as REST submit (emulator/core/accounting.py); sbatch
    # reports the errno text through
    # slurm://src/sbatch/sbatch.c#"Batch job submission failed".
    admission = admit_job(emu.database, user, _flag_value(args, "-A", "--account") or "", partition)
    if admission.error is not None:
        if admission.error == ESLURM_USER_ID_UNKNOWN:
            return "", f"sbatch: error: {admission.message}\n", 1
        return (
            "",
            "sbatch: error: Batch job submission failed: "
            "Invalid account or account/partition combination specified\n",
            1,
        )
    identity = admission.identity
    account = admission.account

    gpus = _sbatch_gpus(args)
    jid = emu.database.allocate_job_id()
    emu.database.add_job(
        Job(
            job_id=str(jid),
            account=account,
            user=user,
            state="PENDING",
            submit_time=job_clock_now(emu.time_engine),
            cluster=emu.database.current_cluster,
            name=name,
            partition=partition,
            working_directory=str(_user_home(user)),
            script=script_path,
            uid=identity.uid if identity else None,
            gid=identity.gid if identity else None,
            group_name=identity.group if identity else "",
            tres_per_node=gpus.get("tres_per_node", ""),
            tres_per_job=gpus.get("tres_per_job", ""),
        )
    )
    emu.database.save_state()
    return f"Submitted batch job {jid}\n", "", 0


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


def _squeue(emu) -> str:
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
        # Slurm commands don't consume file stdin; run on the executor.
        loop = asyncio.get_event_loop()
        stdout, stderr, code = await loop.run_in_executor(
            None, _run_slurm, user, argv, process.channel.is_closing
        )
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
