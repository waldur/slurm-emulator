"""Concurrent slurmrestd requests must not lose each other's changes.

Every request loads the whole JSON state and a write saves all of it back
(emulator/api/slurmrestd/state.py), so two requests in flight at once used to
start from the same snapshot, and the second save dropped the first one's
changes. A site agent serving several offerings on one cluster sends such
requests concurrently, one worker thread per offering. slurmdbd applies them
one by one (slurm://src/plugins/accounting_storage/mysql/as_mysql_assoc.c#as_mysql_remove_assocs).

The requests here really are concurrent: one event loop, gathered, against
the ASGI app, with the state loaded in the request's dependency as in the
server.
"""

import asyncio

import httpx

from emulator.api.slurmrestd.app import create_app
from emulator.slurm_version import current

V = current().api_version
HEADERS = {"X-SLURM-USER-NAME": "root", "X-SLURM-USER-TOKEN": "any-token"}
N = 6


def _gather(app, requests):
    """Send (method, path, json) requests at once; their status codes."""

    async def run():
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://emulator") as client:
            responses = await asyncio.gather(
                *(
                    client.request(method, path, json=body, headers=HEADERS)
                    for method, path, body in requests
                )
            )
        return [r.status_code for r in responses]

    return asyncio.run(run())


def test_concurrent_association_deletes_all_take_effect(restd, state_env):  # noqa: ARG001
    accounts = [f"conc-{i}" for i in range(N)]
    restd.post(
        f"/slurmdb/{V}/accounts/",
        headers=HEADERS,
        json={
            "accounts": [
                {"name": a, "description": a, "organization": "o"} for a in ["keep", *accounts]
            ]
        },
    )
    for account in ["keep", *accounts]:
        restd.post(
            f"/slurmdb/{V}/users_association/",
            headers=HEADERS,
            json={
                "association_condition": {"users": ["alice"], "accounts": [account]},
                "user": {"defaultaccount": "keep"},
            },
        )

    statuses = _gather(
        restd.app,
        [("DELETE", f"/slurmdb/{V}/associations/?account={a}&user=alice", None) for a in accounts],
    )

    assert statuses == [200] * N
    left = restd.get(f"/slurmdb/{V}/associations/?user=alice", headers=HEADERS).json()
    assert sorted(a["account"] for a in left["associations"]) == ["keep"]


def test_concurrent_account_creates_all_exist(restd, state_env):  # noqa: ARG001
    accounts = [f"made-{i}" for i in range(N)]

    statuses = _gather(
        restd.app,
        [
            (
                "POST",
                f"/slurmdb/{V}/accounts/",
                {"accounts": [{"name": a, "description": a, "organization": "o"}]},
            )
            for a in accounts
        ],
    )

    assert statuses == [200] * N
    names = {
        a["name"] for a in restd.get(f"/slurmdb/{V}/accounts/", headers=HEADERS).json()["accounts"]
    }
    assert set(accounts) <= names
