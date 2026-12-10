"""The control API works on the state file as it is now, not as it was at startup.

The control API (emulator_server.py), the slurmrestd plane and the CLI
commands share one state file, and a control-API write saves the whole
database back. It used to load the file once, at startup, so its first write
put back that snapshot and dropped what slurmrestd had written since. In the
Docker image both servers run side by side: a site agent makes accounts over
slurmrestd, and a test or demo books usage through the control API.
"""

from datetime import datetime, timezone

from fastapi.testclient import TestClient

from emulator.api.emulator_server import EmulatorServer
from emulator.core.time_engine import TimeEngine
from emulator.slurm_version import current

V = current().api_version
HEADERS = {"X-SLURM-USER-NAME": "root", "X-SLURM-USER-TOKEN": "any-token"}
TREE = [("c-cust", "root"), ("p-proj", "c-cust"), ("alloc-0", "p-proj"), ("alloc-1", "p-proj")]


def _make_tree(restd):
    for name, parent in TREE:
        response = restd.post(
            f"/slurmdb/{V}/accounts_association/",
            headers=HEADERS,
            json={
                "association_condition": {
                    "accounts": [name],
                    "clusters": ["default"],
                    "association": {"parent": parent},
                },
                "account": {"description": name, "organization": name},
            },
        )
        assert response.status_code == 200, response.text


def _parents(restd):
    associations = restd.get(f"/slurmdb/{V}/associations/", headers=HEADERS).json()
    return {
        a["account"]: a.get("parent_account")
        for a in associations["associations"]
        if not a.get("user") and a["account"] != "root"
    }


def test_a_control_api_write_keeps_what_slurmrestd_wrote_since_startup(restd):
    control = TestClient(EmulatorServer().app)  # loads the (empty) state now
    _make_tree(restd)
    assert _parents(restd) == dict(TREE)

    now = datetime.now(timezone.utc)
    response = control.post(
        "/api/submit-report",
        json={
            "resource_id": "alloc-0",
            "usage": {"billing": 1.5},
            "billing_period": now.strftime("%Y-%m"),
            "date": now.isoformat(),
            "users": {"newcomer": {"billing": 1.5}},
            "cluster": "default",
        },
    )
    assert response.status_code == 200, response.text
    response = control.post(
        "/api/apply-periodic-settings",
        json={"resource_id": "alloc-1", "fairshare": 100},
    )
    assert response.status_code == 200, response.text

    assert _parents(restd) == dict(TREE)
    users = restd.get(f"/slurmdb/{V}/associations/?user=newcomer", headers=HEADERS).json()
    assert [a["account"] for a in users["associations"]] == ["alloc-0"]


def test_the_control_api_sees_a_clock_another_process_moved(restd):  # noqa: ARG001
    control = TestClient(EmulatorServer().app)
    other = TimeEngine()
    other.set_time(datetime(2031, 2, 3, 12, 0, 0))

    status = control.get("/api/status").json()

    assert str(status["current_time"]).startswith("2031-02-03"), status
