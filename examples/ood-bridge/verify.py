# /// script
# requires-python = ">=3.12"
# dependencies = ["requests>=2.34"]
# ///
"""End-to-end check of Waldur's HPC workspace through Open OnDemand.

1. **Through Waldur**: alice and bob sign in to Waldur through Keycloak and
   use the "Cluster via Open OnDemand" workspaces -- the full workspace,
   files included, on Waldur's unchanged FirecREST client: cluster status,
   a job that really runs (its script executes, its output is a file),
   the output and the files read back, isolation between allocations and
   users; mallory, in no project, gets nothing.
2. **At OnDemand's edge**: tokens straight from Keycloak. Only a token
   exchanged for the bridge's audience opens the bridge; that token opens
   nothing else in OnDemand (dashboard, shell); the bridge runs as the
   token's user, with that user's file permissions; and browser sign-in to
   OnDemand still works, while its session cookie does not open the bridge.

    uv run verify.py --waldur-url http://localhost:20300 --kc-port 20306 --ood-port 20308
"""

from __future__ import annotations

import argparse
import html
import importlib.util
import json
import re
import sys
import time
from pathlib import Path

import requests

HERE = Path(__file__).resolve().parent
_spec = importlib.util.spec_from_file_location(
    "direct", HERE.parent / "slurmrestd-direct" / "verify.py"
)
direct = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(direct)
Waldur, check, claims, RESULTS = direct.Waldur, direct.check, direct.claims, direct.RESULTS
SYSTEM = "hpc-demo"


def wait_for(fn, until, attempts=40, delay=2):
    value = None
    for _ in range(attempts):
        value = fn()
        if until(value):
            break
        time.sleep(delay)
    return value


def through_waldur(waldur: Waldur) -> None:
    print("\n== Through Waldur ==")
    for user in ("alice", "bob", "mallory"):
        waldur.login(user)

    listed = [
        w
        for w in waldur.call("alice", "GET", "/hpc-workspaces/").json()
        if w["scheduler"] == "firecrest"
    ]
    by_account = {w["account"]: w for w in listed}
    check(
        "alice sees both allocations as full workspaces through OnDemand",
        set(by_account) == {"alloc_climate", "alloc_genomics"}
        and all(w["jobs_enabled"] and w["files_enabled"] for w in listed),
        json.dumps(listed)[:300],
    )
    climate = by_account["alloc_climate"]["resource_uuid"]
    genomics = by_account["alloc_genomics"]["resource_uuid"]
    ws = f"/hpc-workspaces/{climate}"

    overview = waldur.call("alice", "GET", f"{ws}/").json()
    check(
        "overview: OnDemand runs the bridge as alice and the scheduler is healthy",
        overview.get("username") == "alice"
        and overview.get("healthy") is True
        and not overview.get("error"),
        json.dumps(overview)[:300],
    )
    partitions = {p["name"]: p for p in waldur.call("alice", "GET", f"{ws}/partitions/").json()}
    check(
        "partitions: published limits merged with live ones from scontrol --json",
        {"debug", "batch"} <= set(partitions)
        and all(partitions[n]["live"] for n in ("debug", "batch")),
        json.dumps(partitions)[:300],
    )
    load = waldur.call("alice", "GET", f"{ws}/cluster_load/")
    body = load.json() if load.ok else {}
    states = {n["state"] for n in body.get("nodes", [])}
    check(
        "cluster load: node states and the maintenance reservation",
        load.ok
        and {"DOWN", "DRAIN"} <= states
        and any(r["maintenance"] for r in body.get("reservations", [])),
        f"{load.status_code} states={sorted(states)}",
    )

    spec = {
        "name": "ood-hello",
        "partition": "debug",
        "commands": 'echo "hello from $(whoami) on $SLURM_JOB_NODELIST via OnDemand"',
        "time_limit_minutes": 5,
        "nodes": 1,
    }
    submitted = waldur.call("alice", "POST", f"{ws}/jobs/", json=spec)
    check(
        "alice submits a job (sbatch, script on stdin)",
        submitted.status_code == 201,
        submitted.text[:300],
    )
    job_id = submitted.json().get("job_id") if submitted.ok else None
    state = wait_for(
        lambda: waldur.call("alice", "GET", f"{ws}/jobs/{job_id}/").json().get("state"),
        lambda s: s in ("COMPLETED", "FAILED"),
    )
    check("the job runs to COMPLETED", state == "COMPLETED", f"last state {state}")

    jobs = waldur.call("alice", "GET", f"{ws}/jobs/").json()
    mine = next((j for j in jobs if j["job_id"] == job_id), None)
    check(
        "job list has it, charged to the allocation, run as alice",
        bool(mine) and mine["account"] == "alloc_climate" and mine["user"] == "alice",
        json.dumps(mine)[:300],
    )
    output = waldur.call("alice", "GET", f"{ws}/jobs/{job_id}/output/")
    out = output.json() if output.ok else {}
    stdout = ((out.get("standard_output") or {}).get("content")) or ""
    check(
        "job output: the script ran and its stdout is read back from the file",
        "hello from" in stdout
        and "via OnDemand" in stdout
        and "#SBATCH" in (out.get("script") or ""),
        f"{output.status_code} {json.dumps(out)[:300]}",
    )
    out_path = (out.get("standard_output") or {}).get("path") or ""
    files = waldur.call("alice", "GET", f"{ws}/files/", params={"path": "/home/alice"})
    names = {f["name"] for f in files.json()} if files.ok else set()
    check(
        "files: alice's home lists the job's output file",
        Path(out_path).name in names,
        f"{files.status_code} {out_path} not in {sorted(names)}",
    )
    content = waldur.call("alice", "GET", f"{ws}/file_content/", params={"path": out_path})
    check(
        "files: the output file is viewable",
        content.ok and "hello from" in content.json().get("content", ""),
        content.text[:200],
    )
    other = waldur.call("alice", "GET", f"/hpc-workspaces/{genomics}/jobs/").json()
    check(
        "the Genomics workspace does not show the Climate job",
        all(j["job_id"] != job_id for j in other),
    )

    spec_long = {**spec, "name": "long", "environment": {"SLURM_EMULATOR_RUN_SECONDS": "600"}}
    long_job = waldur.call("alice", "POST", f"{ws}/jobs/", json=spec_long).json().get("job_id")
    bob_cancel = waldur.call("bob", "POST", f"{ws}/jobs/{long_job}/cancel/")
    still = waldur.call("alice", "GET", f"{ws}/jobs/{long_job}/").json().get("state")
    check(
        "bob cannot cancel alice's job (scancel as bob: permission denied)",
        bob_cancel.status_code >= 400 and still in ("PENDING", "RUNNING"),
        f"{bob_cancel.status_code} {bob_cancel.text[:200]} state={still}",
    )
    bob_home = waldur.call("bob", "GET", f"{ws}/files/", params={"path": "/home/alice"})
    check(
        "bob cannot list alice's home (Unix permissions, as bob)",
        bob_home.status_code >= 400,
        f"{bob_home.status_code} {bob_home.text[:200]}",
    )
    cancel = waldur.call("alice", "POST", f"{ws}/jobs/{long_job}/cancel/")
    state = wait_for(
        lambda: waldur.call("alice", "GET", f"{ws}/jobs/{long_job}/").json().get("state"),
        lambda s: s == "CANCELLED",
        attempts=10,
        delay=1,
    )
    check("alice cancels her job", cancel.status_code < 300 and state == "CANCELLED", str(state))

    bob_list = {
        w["account"]
        for w in waldur.call("bob", "GET", "/hpc-workspaces/").json()
        if w["scheduler"] == "firecrest"
    }
    check("bob sees Climate only", bob_list == {"alloc_climate"}, str(bob_list))
    mallory = waldur.call("mallory", "GET", "/hpc-workspaces/").json()
    check("mallory (no project) sees no workspace", mallory == [], str(mallory))


def at_the_edge(kc_port: int, ood_port: int, password: str, secret: str) -> None:
    print("\n== At OnDemand's edge ==")
    token_url = f"http://localhost:{kc_port}/auth/realms/kcrealm/protocol/openid-connect/token"
    ood = f"http://localhost:{ood_port}"
    bridge = f"{ood}/pun/sys/waldur-bridge"

    def sign_in(user):
        r = requests.post(
            token_url,
            data={"grant_type": "password", "client_id": "waldur", "client_secret": secret,
                  "username": user, "password": password, "scope": "openid"},
            timeout=10,
        )  # fmt: skip
        r.raise_for_status()
        return r.json()["access_token"]

    def exchange(token, audience):
        r = requests.post(
            token_url,
            data={"grant_type": "urn:ietf:params:oauth:grant-type:token-exchange", "client_id": "waldur",
                  "client_secret": secret, "subject_token": token,
                  "subject_token_type": "urn:ietf:params:oauth:token-type:access_token",
                  "audience": audience, "scope": audience},
            timeout=10,
        )  # fmt: skip
        r.raise_for_status()
        return r.json()["access_token"]

    def get(url, token=None, **kw):
        headers = {"Authorization": f"Bearer {token}"} if token else {}
        return requests.get(url, headers=headers, allow_redirects=False, timeout=30, **kw)

    alice_signin = sign_in("alice")
    alice = exchange(alice_signin, "waldur-ood-bridge")
    bob = exchange(sign_in("bob"), "waldur-ood-bridge")
    check(
        "the exchanged token is for the bridge's audience",
        "waldur-ood-bridge" in str(claims(alice).get("aud")),
    )

    who = get(f"{bridge}/status/{SYSTEM}/userinfo", alice)
    info = who.json() if who.ok else {}
    check(
        "the bridge runs as the token's user, with their Slurm accounts",
        info.get("user", {}).get("name") == "alice"
        and {a["name"] for a in info.get("accounts") or []} == {"alloc_climate", "alloc_genomics"},
        f"{who.status_code} {who.text[:200]}",
    )
    bob_who = get(f"{bridge}/status/{SYSTEM}/userinfo", bob).json()
    check(
        "bob's token runs it as bob",
        bob_who.get("user", {}).get("name") == "bob",
        str(bob_who)[:200],
    )

    for name, token in (
        ("the sign-in token (aud=account)", alice_signin),
        ("a token for the slurmrestd gateway", exchange(alice_signin, "slurmrestd")),
        ("a garbage token", "not.a.token"),
        ("no token", None),
    ):
        r = get(f"{bridge}/status/systems", token)
        check(
            f"bridge refuses {name}",
            r.status_code in (401, 403) or r.status_code == 302,
            str(r.status_code),
        )

    for app in ("dashboard", "shell", "files"):
        r = get(f"{ood}/pun/sys/{app}/", alice)
        check(
            f"the bridge token does not open OnDemand's {app} (redirected to sign-in)",
            r.status_code in (302, 401) and "pun/sys" not in r.headers.get("Location", "pun/sys"),
            f"{r.status_code} {r.headers.get('Location', '')[:120]}",
        )

    r = get(f"{bridge}/filesystem/{SYSTEM}/ops/ls", alice, params={"path": "/home/bob"})
    check(
        "alice's token cannot list bob's home (403)",
        r.status_code == 403,
        f"{r.status_code} {r.text[:120]}",
    )
    up = requests.post(
        f"{bridge}/filesystem/{SYSTEM}/ops/upload",
        headers={"Authorization": f"Bearer {alice}"},
        params={"path": "/home/alice"},
        files={"file": ("input.dat", b"42\n")},
        timeout=30,
    )
    back = get(
        f"{bridge}/filesystem/{SYSTEM}/ops/view", alice, params={"path": "/home/alice/input.dat"}
    )
    check(
        "upload into alice's home and read it back",
        up.status_code == 201 and back.ok and back.json().get("output") == "42\n",
        f"{up.status_code} {up.text[:100]} / {back.status_code} {back.text[:100]}",
    )
    etc = requests.post(
        f"{bridge}/filesystem/{SYSTEM}/ops/upload",
        headers={"Authorization": f"Bearer {alice}"},
        params={"path": "/etc"},
        files={"file": ("evil.conf", b"x")},
        timeout=30,
    )
    check(
        "upload into /etc is refused by Unix permissions (403)",
        etc.status_code == 403,
        str(etc.status_code),
    )
    for name, params in (
        ("a device file (/dev/zero, read without end)", {"path": "/dev/zero"}),
        ("a negative size (read the whole file)", {"path": "/home/alice/input.dat", "size": "-1"}),
    ):
        r = get(f"{bridge}/filesystem/{SYSTEM}/ops/view", alice, params=params)
        check(f"view refuses {name} (400)", r.status_code == 400, f"{r.status_code} {r.text[:120]}")
    r = requests.post(
        f"{bridge}/compute/{SYSTEM}/jobs",
        headers={"Authorization": f"Bearer {alice}"},
        json={
            "job": {
                "script": "#!/bin/sh\ntrue\n",
                "account": "alloc_climate",
                "env": {"A": "x,B=y"},
            }
        },
        timeout=30,
    )
    check(
        "a comma in an exported variable is refused (400)",
        r.status_code == 400,
        f"{r.status_code} {r.text[:120]}",
    )

    # Browser sign-in to OnDemand: cookie session, OnDemand's own client.
    # A plain cookie jar by name (http.cookiejar mishandles "localhost").
    jar: dict[str, str] = {}

    def browse(method, url, **kw):
        for _ in range(10):
            r = requests.request(
                method, url, allow_redirects=False, timeout=60,
                headers={"Cookie": "; ".join(f"{k}={v}" for k, v in jar.items())}, **kw,
            )  # fmt: skip
            for cookie in r.raw.headers.getlist("Set-Cookie"):
                k, v = cookie.split(";")[0].split("=", 1)
                jar[k] = v
            if r.status_code not in (301, 302, 303) or "Location" not in r.headers:
                return r
            url = requests.compat.urljoin(url, r.headers["Location"])
            method, kw = "GET", {}
        return r

    r = browse("GET", f"{ood}/pun/sys/dashboard/")
    form = re.search(r'action="([^"]+)"', r.text)
    ok = False
    if form:
        r = browse(
            "POST", html.unescape(form.group(1)),
            data={"username": "alice", "password": password, "credentialId": ""},
        )  # fmt: skip
        ok = r.ok and "Dashboard" in r.text
    check("browser sign-in to OnDemand still works (dashboard)", ok, f"{r.status_code} {r.url}")
    r = browse("GET", f"{bridge}/status/systems")
    check(
        "the browser session cookie does not open the bridge",
        r.status_code in (401, 403),
        f"{r.status_code} {r.text[:120]}",
    )


def main() -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--waldur-url", default="http://localhost:8000")
    parser.add_argument("--kc-port", type=int, default=8080)
    parser.add_argument("--ood-port", type=int, default=8090)
    parser.add_argument("--password", default="password")
    parser.add_argument("--client-secret", default="waldur-poc-secret")
    parser.add_argument("--skip-waldur", action="store_true")
    args = parser.parse_args()
    if not args.skip_waldur:
        through_waldur(Waldur(args.waldur_url, args.password))
    at_the_edge(args.kc_port, args.ood_port, args.password, args.client_secret)
    passed = sum(ok for _, ok, _ in RESULTS)
    print(f"\n{passed}/{len(RESULTS)} checks passed")
    return 0 if passed == len(RESULTS) else 1


if __name__ == "__main__":
    sys.exit(main())
