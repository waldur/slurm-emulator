"""Fault injection: control API, command line, SSH plane and slurmrestd."""

import asyncio
import concurrent.futures
import os
import shutil
import subprocess
import sys
import time

import httpx
import pytest
from fastapi.testclient import TestClient

from emulator.api.emulator_server import create_app as create_control_app
from emulator.api.slurmrestd.app import create_app
from emulator.core import faults
from emulator.slurm_version import current

V = current().api_version
HEADERS = {"X-SLURM-USER-TOKEN": "any-token"}


@pytest.fixture
def control(state_env):  # noqa: ARG001
    return TestClient(create_control_app())


def _set(control, **fault):
    response = control.post("/api/faults", json=fault)
    assert response.status_code == 200, response.text
    return response.json()


def _run(command, *args):
    main = f"from emulator.commands.dispatcher import {command}_main as m; m()"
    return subprocess.run(
        [sys.executable, "-c", main, *args],
        capture_output=True,
        text=True,
        env=os.environ,
        check=False,
    )


def _add_account(restd, name):
    return restd.post(
        f"/slurmdb/{V}/accounts_association/",
        headers=HEADERS,
        json={
            "association_condition": {"accounts": [name]},
            "account": {"description": name, "organization": "o"},
        },
    )


def _accounts(restd):
    body = restd.get(f"/slurmdb/{V}/accounts/", headers=HEADERS).json()
    return {account["name"] for account in body["accounts"]}


class TestControlApi:
    def test_off_by_default_set_listed_and_cleared(self, control):
        assert control.get("/api/faults").json() == []
        _set(control, command="sacct", kind="empty")
        _set(control, command="sacctmgr", verb="add", kind="fail")
        _set(control, command="sacctmgr", verb="show", kind="empty", calls=2)
        assert [(f["command"], f["verb"]) for f in control.get("/api/faults").json()] == [
            ("sacct", None),
            ("sacctmgr", "add"),
            ("sacctmgr", "list"),
        ]
        left = control.delete("/api/faults", params={"command": "sacctmgr", "verb": "show"}).json()
        assert [(f["command"], f["verb"]) for f in left] == [("sacct", None), ("sacctmgr", "add")]
        left = control.delete("/api/faults", params={"command": "sacctmgr"}).json()
        assert [f["command"] for f in left] == ["sacct"]
        assert control.delete("/api/faults").json() == []

    def test_setting_again_replaces(self, control):
        _set(control, command="sacct", kind="fail")
        assert [f["kind"] for f in _set(control, command="sacct", kind="empty")] == ["empty"]

    @pytest.mark.parametrize(
        "fault",
        [
            {"command": "squeue", "kind": "fail"},
            {"command": "sacct", "kind": "explode"},
            {"command": "sacct", "verb": "list", "kind": "fail"},
            {"command": "sacctmgr", "verb": "update", "kind": "fail"},
            {"command": "sacct", "kind": "delay"},
            {"command": "sacct", "kind": "fail", "seconds": 1},
            {"command": "sacct", "kind": "fail", "calls": 0},
            {"command": "sacct", "kind": "fail", "count": 1},
        ],
    )
    def test_refuses_what_it_cannot_do(self, control, fault):
        assert control.post("/api/faults", json=fault).status_code == 422
        assert control.get("/api/faults").json() == []

    def test_clearing_a_verb_needs_its_command(self, control):
        assert control.delete("/api/faults", params={"verb": "add"}).status_code == 400


class TestCommandLine:
    def test_fails_for_one_verb_and_number_of_calls(self, control):
        _set(
            control,
            command="sacctmgr",
            verb="add",
            kind="fail",
            message="down",
            exit_code=3,
            calls=1,
        )
        assert _run("sacctmgr", "-n", "show", "account").returncode == 0
        failed = _run("sacctmgr", "--immediate", "add", "account", "a1")
        assert (failed.returncode, failed.stdout) == (3, "")
        assert failed.stderr == "sacctmgr: error: down\n"
        assert control.get("/api/faults").json() == []
        assert "a1" not in _run("sacctmgr", "-nP", "show", "account").stdout
        assert _run("sacctmgr", "-i", "add", "account", "a1").returncode == 0
        assert "a1" in _run("sacctmgr", "-nP", "show", "account").stdout

    @pytest.mark.parametrize(
        ("command", "args"), [("sacct", ["-n"]), ("scontrol", ["show", "partition"])]
    )
    def test_empty_prints_nothing_and_succeeds(self, control, command, args):
        _set(control, command=command, kind="empty")
        result = _run(command, *args)
        assert (result.returncode, result.stdout, result.stderr) == (0, "", "")

    def test_hang_ends_in_failure(self, control):
        _set(control, command="sacct", kind="hang", seconds=0.5)
        started = time.monotonic()
        assert _run("sacct", "-n").returncode == 1
        assert time.monotonic() - started >= 0.5

    def test_delayed_command_sees_changes_made_while_it_waited(self, control, restd):
        _set(control, command="sacctmgr", verb="list", kind="delay", seconds=3, calls=1)
        main = "from emulator.commands.dispatcher import sacctmgr_main as m; m()"
        with subprocess.Popen(
            [sys.executable, "-c", main, "-nP", "show", "account"],
            stdout=subprocess.PIPE,
            text=True,
        ) as process:
            deadline = time.monotonic() + 30
            while faults.list_faults() and time.monotonic() < deadline:
                time.sleep(0.05)
            assert _add_account(restd, "meanwhile").status_code == 200
            assert process.poll() is None
            assert "meanwhile" in process.communicate()[0]


@pytest.mark.skipif(shutil.which("true") is None, reason="POSIX only")
def test_ssh_plane(control):
    server = pytest.importorskip("emulator.api.ssh.server")
    _set(control, command="scontrol", verb="show", kind="fail", message="down")
    _set(control, command="sacct", kind="empty")
    assert server._run_slurm("alice", ["scontrol", "show", "partition"]) == (
        "",
        "scontrol: error: down\n",
        1,
    )
    assert server._run_slurm("alice", ["sacct"]) == ("", "", 0)


def test_ssh_command_whose_session_closed_while_it_waited_has_no_effect(control):
    server = pytest.importorskip("emulator.api.ssh.server")
    _set(control, command="sacctmgr", verb="add", kind="delay", seconds=30, calls=1)
    started = time.monotonic()
    out, _, code = server._run_slurm(
        "root", ["sacctmgr", "-i", "add", "account", "gone"], caller_left=lambda: True
    )
    assert (out, code) == ("", 255)
    assert time.monotonic() - started < 5
    assert "gone" not in server._run_slurm("root", ["sacctmgr", "-nP", "list", "account"])[0]


def test_ssh_commands_waiting_at_once_each_get_their_own_message(control):
    server = pytest.importorskip("emulator.api.ssh.server")
    _set(control, command="sacctmgr", kind="hang", seconds=0.6, calls=1, message="first")
    _set(control, command="sacct", kind="hang", seconds=1.2, message="second")
    stderr = sys.stderr
    with concurrent.futures.ThreadPoolExecutor() as pool:
        first = pool.submit(server._run_slurm, "root", ["sacctmgr", "list", "account"])
        while any(fault.command == "sacctmgr" for fault in faults.list_faults()):
            time.sleep(0.01)
        second = pool.submit(server._run_slurm, "root", ["sacct"])
        assert first.result() == ("", "sacctmgr: error: first\n", 1)
        assert second.result() == ("", "sacct: error: second\n", 1)
    assert sys.stderr is stderr


class TestFaultFile:
    """Commands only read it: a job's own user cannot write it."""

    def test_gone_once_no_fault_is_left(self, control):
        _set(control, command="sacct", kind="fail")
        _set(control, command="sacctmgr", kind="fail", calls=1)
        assert faults.faults_file().exists()
        control.delete("/api/faults", params={"command": "sacct"})
        assert faults.faults_file().exists()
        assert _run("sacctmgr", "list", "account").returncode == 1
        assert not faults.faults_file().exists()

    def test_read_only_file_still_hits_and_lets_others_through(self, control):
        _set(control, command="sacct", kind="fail", message="down")
        faults.faults_file().chmod(0o444)
        assert _run("sacctmgr", "-nP", "list", "account").returncode == 0
        result = _run("sacct")
        assert (result.returncode, result.stderr) == (1, "sacct: error: down\n")

    def test_counted_calls_shared_by_processes(self, control):
        _set(control, command="sacctmgr", verb="list", kind="fail", calls=3)
        with concurrent.futures.ThreadPoolExecutor(6) as pool:
            codes = list(
                pool.map(lambda _: _run("sacctmgr", "list", "account").returncode, range(6))
            )
        assert sorted(codes) == [0, 0, 0, 1, 1, 1]
        assert control.get("/api/faults").json() == []


class TestSlurmrestd:
    def test_failure_is_an_error_response_and_changes_nothing(self, control, restd):
        _set(control, command="sacctmgr", verb="add", kind="fail", message="down", calls=1)
        response = _add_account(restd, "a1")
        assert response.status_code == 500
        assert response.json()["errors"][0]["description"] == "down"
        assert "a1" not in _accounts(restd)
        assert _add_account(restd, "a1").status_code == 200
        assert "a1" in _accounts(restd)

    def test_empty_read_keeps_the_shape_of_the_answer(self, control, restd):
        _add_account(restd, "a1")
        _set(control, command="sacctmgr", verb="list", kind="empty", calls=1)
        response = restd.get(f"/slurmdb/{V}/accounts/", headers=HEADERS)
        assert response.status_code == 200
        assert response.json()["accounts"] == []
        assert response.json()["errors"] == []
        assert "a1" in _accounts(restd)

    def test_empty_write_succeeds_without_effect(self, control, restd):
        _set(control, command="sacctmgr", verb="add", kind="empty", calls=1)
        assert _add_account(restd, "a1").status_code == 200
        assert "a1" not in _accounts(restd)

    def test_health_checks_pass_under_a_fault_for_the_whole_command(self, control, restd):
        _set(control, command="scontrol", kind="fail")
        assert restd.get(f"/slurm/{V}/ping/", headers=HEADERS).status_code == 200
        assert restd.get(f"/slurm/{V}/nodes/", headers=HEADERS).status_code == 500
        _set(control, command="scontrol", verb="ping", kind="fail")
        assert restd.get(f"/slurm/{V}/ping/", headers=HEADERS).status_code == 500

    def test_slurmdbd_ping_is_hit_only_by_a_fault_for_it(self, control, restd):
        _set(control, command="sacctmgr", kind="fail")
        assert restd.get(f"/slurmdb/{V}/ping/", headers=HEADERS).status_code == 200
        _set(control, command="sacctmgr", verb="ping", kind="fail")
        assert restd.get(f"/slurmdb/{V}/ping/", headers=HEADERS).status_code == 500
        assert restd.get(f"/slurm/{V}/ping/", headers=HEADERS).status_code == 200

    @pytest.mark.parametrize(
        ("method", "path", "expected"),
        [
            ("GET", f"/slurmdb/{V}/jobs/", ("sacct", ())),
            ("GET", f"/slurmdb/{V}/account/a", ("sacctmgr", ("list",))),
            ("DELETE", f"/slurmdb/{V}/associations/", ("sacctmgr", ("remove",))),
            ("POST", f"/slurmdb/{V}/users_association/", ("sacctmgr", ("add",))),
            ("POST", f"/slurmdb/{V}/associations/", ("sacctmgr", ("add", "modify"))),
            ("POST", f"/slurm/{V}/reservation", ("scontrol", ("create", "update"))),
            ("DELETE", f"/slurm/{V}/reservation/r", ("scontrol", ("delete",))),
            ("GET", f"/slurm/{V}/job/1", ("scontrol", ("show",))),
            ("POST", f"/slurm/{V}/job/submit", None),
            ("DELETE", f"/slurm/{V}/job/1", None),
            ("GET", f"/slurm/{V}/shares", None),
            ("GET", "/openapi/v3", None),
        ],
    )
    def test_endpoints_map_to_commands(self, method, path, expected):
        assert faults.rest_command(method, path) == expected

    def test_delay_blocks_no_other_request_and_then_succeeds(self, control):
        _set(control, command="sacctmgr", verb="add", kind="delay", seconds=1, calls=1)
        app = create_app()

        async def scenario():
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(
                transport=transport, base_url="http://emulator", headers=HEADERS
            ) as client:
                body = {
                    "association_condition": {"accounts": ["late"]},
                    "account": {"description": "d", "organization": "o"},
                }
                add = asyncio.ensure_future(
                    client.post(f"/slurmdb/{V}/accounts_association/", json=body)
                )
                while faults.list_faults():
                    await asyncio.sleep(0.01)
                during = (await client.get(f"/slurmdb/{V}/accounts/")).json()
                waiting = not add.done()
                response = await add
                after = (await client.get(f"/slurmdb/{V}/accounts/")).json()
            return during, waiting, response.status_code, after

        during, waiting, status, after = asyncio.run(scenario())
        assert waiting
        assert "late" not in {a["name"] for a in during["accounts"]}
        assert status == 200
        assert "late" in {a["name"] for a in after["accounts"]}

    def test_call_of_a_client_that_died_has_no_effect(self, control, restd, live_server):
        """Over a real socket: the client is gone long before the delay is over."""
        _set(control, command="sacctmgr", verb="add", kind="delay", seconds=2, calls=1)
        url = f"{live_server}/slurmdb/{V}/accounts_association/"
        with pytest.raises(httpx.ReadTimeout):
            httpx.post(
                url,
                headers=HEADERS,
                timeout=0.5,
                json={"association_condition": {"accounts": ["ghost"]}, "account": {}},
            )
        assert faults.list_faults() == []
        time.sleep(2.5)
        assert "ghost" not in _accounts(restd)


@pytest.fixture
def live_server(state_env):  # noqa: ARG001
    """slurmrestd on a free port, in a process of its own."""
    import socket  # noqa: PLC0415

    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    command = [sys.executable, "-m", "uvicorn", "emulator.api.slurmrestd.app:app"]
    with subprocess.Popen([*command, "--port", str(port), "--log-level", "warning"]) as process:
        url = f"http://127.0.0.1:{port}"
        for _ in range(100):
            try:
                httpx.get(f"{url}/slurm/{V}/ping/", headers=HEADERS)
                break
            except httpx.TransportError:
                time.sleep(0.1)
        yield url
        process.terminate()
