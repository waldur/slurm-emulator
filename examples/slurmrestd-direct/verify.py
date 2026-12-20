# /// script
# requires-python = ">=3.12"
# dependencies = ["requests>=2.34"]
# ///
"""End-to-end check of Waldur's restricted HPC workspace on slurmrestd.

Two parts, each a list of named checks that pass or fail:

1. **Through Waldur** (what a user gets): alice and bob sign in through
   Keycloak into Waldur, open their allocations' workspaces, read partitions
   and cluster load, submit, follow and cancel jobs; files and job output
   are refused with an explanation; mallory, in no project, sees nothing.
2. **At the site's edge** (what an attacker gets): tokens straight from
   Keycloak against the gateway -- the sign-in token (wrong audience), a
   spoofed X-SLURM-USER-NAME, a job naming another user, slurmdbd writes,
   someone else's associations -- and, inside the site network, the same
   sign-in token against slurmrestd itself, which accepts it: the reason the
   gateway checks the audience.

    uv run verify.py --waldur-url http://localhost:20300 --kc-port 20306 --gateway-port 20307
"""

from __future__ import annotations

import argparse
import base64
import html
import json
import re
import subprocess
import sys
import time
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import requests

HERE = Path(__file__).resolve().parent
V = "v0.0.45"
RESULTS: list[tuple[str, bool, str]] = []


def check(name: str, ok: bool, detail: str = "") -> bool:
    RESULTS.append((name, ok, detail))
    print(f"  {'PASS' if ok else 'FAIL'}  {name}" + (f"  -- {detail}" if detail and not ok else ""))
    return ok


class Waldur:
    def __init__(self, url: str, password: str):
        self.base = url.rstrip("/")
        self.password = password
        self.tokens: dict[str, str] = {}

    def _go(self, jar: dict, method: str, url: str, **kw) -> requests.Response:
        headers = {"Cookie": "; ".join(f"{k}={v}" for k, v in jar.items())} if jar else {}
        r = requests.request(method, url, headers=headers, allow_redirects=False, timeout=30, **kw)
        for cookie in r.raw.headers.getlist("Set-Cookie"):
            k, v = cookie.split(";")[0].split("=", 1)
            jar[k] = v
        return r

    def login(self, user: str) -> None:
        """Browser-like: Waldur's Keycloak init -> login form -> callback -> token."""
        jar: dict[str, str] = {}
        r = self._go(jar, "GET", f"{self.base}/api-auth/keycloak/init/")
        r = self._go(jar, "GET", r.headers["Location"])
        form = re.search(r'action="([^"]+)"', r.text)
        if not form:
            raise RuntimeError(f"login {user}: no Keycloak login form ({r.status_code})")
        r = self._go(
            jar,
            "POST",
            html.unescape(form.group(1)),
            data={"username": user, "password": self.password, "credentialId": ""},
        )
        r = self._go(jar, "GET", r.headers["Location"])
        code = parse_qs(urlsplit(r.headers.get("Location", "")).query).get("code", [None])[0]
        if not code:
            raise RuntimeError(f"login {user}: Waldur callback gave no code ({r.status_code})")
        r = self._go(jar, "POST", f"{self.base}/api-auth/token-exchange/", json={"code": code})
        r.raise_for_status()
        self.tokens[user] = r.json()["token"]

    def call(self, user: str, method: str, path: str, **kw) -> requests.Response:
        return requests.request(
            method,
            f"{self.base}/api{path}",
            headers={"Authorization": f"Token {self.tokens[user]}"},
            timeout=60,
            **kw,
        )


def claims(token: str) -> dict:
    payload = token.split(".")[1]
    return json.loads(base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4)))


def through_waldur(waldur: Waldur) -> None:
    print("\n== Through Waldur ==")
    for user in ("alice", "bob", "mallory"):
        waldur.login(user)

    # Only this offering's workspaces: ../ood-bridge adds another offering
    # on the same Slurm accounts.
    listed = [
        w
        for w in waldur.call("alice", "GET", "/hpc-workspaces/").json()
        if w["offering_name"] == "Cluster via slurmrestd"
    ]
    by_account = {w["account"]: w for w in listed}
    check(
        "alice sees both allocations as slurmrestd workspaces",
        set(by_account) == {"alloc_climate", "alloc_genomics"}
        and all(w["scheduler"] == "slurmrestd" for w in listed),
        json.dumps(listed)[:300],
    )
    check(
        "the workspace runs jobs but has no files",
        all(w["jobs_enabled"] and not w["files_enabled"] for w in listed),
    )
    climate = by_account["alloc_climate"]["resource_uuid"]
    genomics = by_account["alloc_genomics"]["resource_uuid"]
    ws = f"/hpc-workspaces/{climate}"

    overview = waldur.call("alice", "GET", f"{ws}/").json()
    check(
        "overview: cluster identity agrees and the scheduler is healthy",
        overview.get("username") == "alice"
        and overview.get("healthy") is True
        and not overview.get("error"),
        json.dumps(overview)[:300],
    )

    partitions = waldur.call("alice", "GET", f"{ws}/partitions/").json()
    names = {p["name"]: p for p in partitions}
    check(
        "partitions: published limits merged with live node counts",
        {"debug", "batch", "gpu"} <= set(names)
        and all(names[n]["live"] and names[n]["published"] for n in ("debug", "batch", "gpu"))
        and (names["batch"]["total_nodes"] or 0) > 0,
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
        "name": "hello",
        "partition": "debug",
        "commands": "srun hostname",
        "time_limit_minutes": 5,
        "nodes": 1,
    }
    submitted = waldur.call("alice", "POST", f"{ws}/jobs/", json=spec)
    check("alice submits a job", submitted.status_code == 201, submitted.text[:300])
    job_id = submitted.json().get("job_id") if submitted.ok else None

    state = None
    for _ in range(40):
        if not job_id:
            break
        job = waldur.call("alice", "GET", f"{ws}/jobs/{job_id}/")
        state = job.json().get("state") if job.ok else f"HTTP {job.status_code}"
        if state == "COMPLETED":
            break
        time.sleep(2)
    check("the job runs to COMPLETED", state == "COMPLETED", f"last state {state}")

    jobs = waldur.call("alice", "GET", f"{ws}/jobs/").json()
    mine = next((j for j in jobs if j["job_id"] == job_id), None)
    check(
        "job list has it, charged to the allocation, run as alice",
        bool(mine) and mine["account"] == "alloc_climate" and mine["user"] == "alice",
        json.dumps(mine)[:300],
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
        "bob cannot cancel alice's job (Slurm refuses: not the owner)",
        bob_cancel.status_code >= 400 and still in ("PENDING", "RUNNING"),
        f"{bob_cancel.status_code} {bob_cancel.text[:200]} state={still}",
    )
    cancel = waldur.call("alice", "POST", f"{ws}/jobs/{long_job}/cancel/")
    state = None
    for _ in range(10):
        state = waldur.call("alice", "GET", f"{ws}/jobs/{long_job}/").json().get("state")
        if state == "CANCELLED":
            break
        time.sleep(1)
    check("alice cancels her job", cancel.status_code < 300 and state == "CANCELLED", f"{state}")

    files = waldur.call("alice", "GET", f"{ws}/files/")
    check(
        "files are refused with an explanation",
        files.status_code == 400 and "slurmrestd" in files.text,
        files.text[:200],
    )
    output = waldur.call("alice", "GET", f"{ws}/jobs/{job_id}/output/")
    check(
        "job output is refused with an explanation",
        output.status_code == 400 and "job output" in output.text,
        output.text[:200],
    )

    bob_list = {
        w["account"]
        for w in waldur.call("bob", "GET", "/hpc-workspaces/").json()
        if w["offering_name"] == "Cluster via slurmrestd"
    }
    check("bob sees Climate only", bob_list == {"alloc_climate"}, str(bob_list))
    mallory = waldur.call("mallory", "GET", "/hpc-workspaces/").json()
    check("mallory (no project) sees no workspace", mallory == [], str(mallory))
    forbidden = waldur.call("mallory", "GET", f"{ws}/jobs/")
    check(
        "mallory cannot open the Climate workspace by its UUID",
        forbidden.status_code == 404,
        str(forbidden.status_code),
    )


def at_the_edge(kc_port: int, gateway_port: int, password: str, secret: str) -> None:
    print("\n== At the site's edge ==")
    token_url = f"http://localhost:{kc_port}/auth/realms/kcrealm/protocol/openid-connect/token"
    gateway = f"http://localhost:{gateway_port}"

    def sign_in(user):
        r = requests.post(
            token_url,
            data={
                "grant_type": "password",
                "client_id": "waldur",
                "client_secret": secret,
                "username": user,
                "password": password,
                "scope": "openid",
            },
            timeout=10,
        )
        r.raise_for_status()
        return r.json()["access_token"]

    def exchange(token):
        r = requests.post(
            token_url,
            data={
                "grant_type": "urn:ietf:params:oauth:grant-type:token-exchange",
                "client_id": "waldur",
                "client_secret": secret,
                "subject_token": token,
                "subject_token_type": "urn:ietf:params:oauth:token-type:access_token",
                "audience": "slurmrestd",
                "scope": "slurmrestd",
            },
            timeout=10,
        )
        r.raise_for_status()
        return r.json()["access_token"]

    alice_signin = sign_in("alice")
    alice = exchange(alice_signin)
    check(
        "the exchanged token is for the gateway's audience",
        "slurmrestd" in (claims(alice).get("aud") or []),
        str(claims(alice).get("aud")),
    )

    def gw(method, path, token, **kw):
        headers = {"X-SLURM-USER-TOKEN": token, **kw.pop("headers", {})}
        return requests.request(method, f"{gateway}{path}", headers=headers, timeout=15, **kw)

    r = gw("GET", f"/slurm/{V}/ping/", alice)
    check(
        "gateway serves the exchanged token as alice",
        r.ok and r.json()["meta"]["client"]["user"] == "alice",
        r.text[:200],
    )
    r = gw("GET", f"/slurm/{V}/ping/", alice_signin)
    check("gateway refuses the sign-in token (aud=account)", r.status_code == 401, r.text[:200])
    r = gw("GET", f"/slurm/{V}/ping/", alice, headers={"X-SLURM-USER-NAME": "bob"})
    check(
        "a spoofed X-SLURM-USER-NAME is replaced by the token's user",
        r.ok and r.json()["meta"]["client"]["user"] == "alice",
        r.text[:200],
    )
    r = gw(
        "POST",
        f"/slurm/{V}/job/submit",
        alice,
        json={"job": {"account": "alloc_private", "user_name": "bob", "script": "#!/bin/sh\n"}},
    )
    check("a job naming another user is refused", r.status_code == 403, r.text[:200])
    r = gw(
        "POST",
        f"/slurm/{V}/job/submit",
        alice,
        json={
            "job": {
                "account": "alloc_private",
                "script": "#!/bin/sh\nhostname",
                "environment": ["PATH=/bin"],
                "current_working_directory": "/tmp",
            }
        },
    )
    errors = (
        r.json().get("errors")
        if r.headers.get("content-type", "").startswith("application/json")
        else None
    )
    check(
        "alice cannot charge an account she is not associated with",
        bool(errors),
        r.text[:200],
    )
    r = gw("POST", f"/slurmdb/{V}/accounts/", alice, json={"accounts": [{"name": "x"}]})
    check("slurmdbd writes are not served", r.status_code == 403, r.text[:200])
    r = gw("GET", f"/slurmdb/{V}/associations/", alice, params={"user": "bob"})
    check("another user's associations are not served", r.status_code == 403, r.text[:200])
    r = gw("GET", f"/slurmdb/{V}/associations/?user=bob&user=alice", alice)
    check(
        "a repeated user= cannot smuggle another user's associations",
        r.status_code == 400,
        r.text[:200],
    )
    r = gw("GET", f"/slurmdb/{V}/associations/", alice, params={"user": "alice"})
    check("own associations are served", r.ok, r.text[:200])
    r = gw("GET", f"/slurm/{V}/ping/", "not-a-jwt")
    check("garbage tokens are refused", r.status_code == 401, r.text[:200])

    # Inside the site: slurmrestd itself takes the sign-in token -- it checks
    # the signature against the realm's keys, never the audience.
    probe = (
        "import json, sys, urllib.request as u\n"
        f"r = u.urlopen(u.Request('http://localhost:6820/slurm/{V}/ping/', "
        "headers={'X-SLURM-USER-TOKEN': sys.argv[1]}), timeout=5)\n"
        "print(json.loads(r.read())['meta']['client']['user'])\n"
    )
    result = subprocess.run(
        ["docker", "compose", "exec", "-T", "slurm", "python3", "-c", probe, alice_signin],
        cwd=HERE,
        capture_output=True,
        text=True,
        check=False,
    )
    check(
        "slurmrestd alone accepts the sign-in token (why the gateway checks aud)",
        result.returncode == 0 and result.stdout.strip() == "alice",
        (result.stdout + result.stderr).strip()[:200],
    )
    result = subprocess.run(
        ["docker", "compose", "port", "slurm", "6820"],
        cwd=HERE,
        capture_output=True,
        text=True,
        check=False,
    )
    published = result.stdout.strip()
    check(
        "slurmrestd publishes no port",
        published in ("", ":0"),  # compose prints ":0" for an unpublished port
        published,
    )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--waldur-url", default="http://localhost:8000")
    parser.add_argument("--kc-port", type=int, default=8080)
    parser.add_argument("--gateway-port", type=int, default=8443)
    parser.add_argument("--password", default="password")
    parser.add_argument("--client-secret", default="waldur-poc-secret")
    parser.add_argument("--skip-waldur", action="store_true", help="edge checks only")
    args = parser.parse_args()

    if not args.skip_waldur:
        through_waldur(Waldur(args.waldur_url, args.password))
    at_the_edge(args.kc_port, args.gateway_port, args.password, args.client_secret)

    failed = [name for name, ok, _ in RESULTS if not ok]
    print(f"\n{len(RESULTS) - len(failed)}/{len(RESULTS)} checks passed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
