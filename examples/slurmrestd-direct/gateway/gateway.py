# ruff: noqa: INP001 -- a standalone service, not a package module
"""Site gateway in front of slurmrestd, for a public-facing Waldur.

slurmrestd "is not designed to be directly internet facing" and, with
``AuthAltParameters=jwks=``, trusts every token the identity provider signs:
it checks the signature and expiry but neither issuer nor audience
(slurm://src/plugins/auth/jwt/auth_jwt.c). A site that lets Waldur reach its
slurmrestd therefore puts this in front of it, on the site's edge:

- **Token**: RS256 only, signed by the realm's keys, ``iss`` the realm,
  ``aud`` the gateway's own audience (Waldur gets it by token exchange), not
  expired. The user is the ``USER_CLAIM`` claim; root and SlurmUser are
  refused outright -- no one acts as them through here.
- **Identity**: the client's ``X-SLURM-USER-NAME`` is dropped and set from the
  token, and a job description naming a user, uid or gid is refused, so the
  cluster always sees the token's user.
- **Surface**: an allowlist of methods and paths -- the restricted HPC
  workspace (jobs, partitions, nodes, reservations, own associations). No
  slurmdbd writes, no node/partition/reservation changes, no reconfigure.
- **Limits**: request body size and a per-user request rate.
- **Audit**: one JSON line per request, allowed or not.

TLS terminates here (or in a proxy in front); the local stack uses plain HTTP.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import threading
import time

import httpx
import jwt
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response

UPSTREAM = os.environ.get("UPSTREAM", "http://slurm:6820").rstrip("/")
JWKS_URL = os.environ["JWKS_URL"]
ISSUER = os.environ["ISSUER"]
AUDIENCE = os.environ["AUDIENCE"]
USER_CLAIM = os.environ.get("USER_CLAIM", "preferred_username")
API_VERSION = os.environ.get("API_VERSION", "v0.0.45")
MAX_BODY = int(os.environ.get("MAX_BODY_BYTES", "65536"))
RATE_PER_MINUTE = int(os.environ.get("RATE_PER_MINUTE", "120"))
PRIVILEGED = frozenset(
    u.strip().casefold() for u in os.environ.get("PRIVILEGED_USERS", "root,slurm").split(",")
)
# Claims slurmrestd takes the user from before USER_CLAIM (its userclaimfield):
# slurm://src/plugins/auth/jwt/auth_jwt.c#"sun" (sun, then username, then userclaimfield)
SLURM_USER_CLAIMS = ("sun", "username")
# An unknown key id refetches the JWKS at most this often, so random kids
# cannot turn the gateway into a load generator against the IdP.
JWKS_MIN_REFETCH_SECONDS = 30
# Fields of job_desc_msg_t that name who the job runs as.
IDENTITY_FIELDS = ("user_name", "user_id", "group_id", "uid", "gid")

V = re.escape(API_VERSION)
ROUTES = [
    ("GET", re.compile(rf"/slurm/{V}/(ping|partitions|nodes|reservations|jobs)/")),
    ("GET", re.compile(rf"/slurm/{V}/job/\d+")),
    ("DELETE", re.compile(rf"/slurm/{V}/job/\d+")),
    ("POST", re.compile(rf"/slurm/{V}/job/submit")),
    ("GET", re.compile(rf"/slurmdb/{V}/jobs/")),
    ("GET", re.compile(rf"/slurmdb/{V}/job/\d+")),
    ("GET", re.compile(rf"/slurmdb/{V}/associations/")),
]

logging.basicConfig(level=logging.INFO, format="%(message)s")
audit = logging.getLogger("gateway.audit")
jwks = jwt.PyJWKClient(JWKS_URL, cache_jwk_set=False)
upstream = httpx.AsyncClient(base_url=UPSTREAM, timeout=30)
app = FastAPI(title="slurmrestd site gateway", docs_url=None, redoc_url=None)


class RefusedError(Exception):
    def __init__(self, status: int, reason: str):
        super().__init__(reason)
        self.status = status
        self.reason = reason


class RateLimiter:
    """A token bucket per user."""

    def __init__(self, per_minute: int):
        self.rate = per_minute / 60.0
        self.capacity = float(per_minute)
        self.buckets: dict[str, tuple[float, float]] = {}
        self.lock = threading.Lock()

    def allow(self, user: str) -> bool:
        now = time.monotonic()
        with self.lock:
            tokens, last = self.buckets.get(user, (self.capacity, now))
            tokens = min(self.capacity, tokens + (now - last) * self.rate)
            if tokens < 1:
                self.buckets[user] = (tokens, now)
                return False
            self.buckets[user] = (tokens - 1, now)
            return True


limiter = RateLimiter(RATE_PER_MINUTE)


def bearer(request: Request) -> str:
    authorization = request.headers.get("authorization", "")
    if authorization.lower().startswith("bearer "):
        return authorization[7:].strip()
    return request.headers.get("x-slurm-user-token", "").strip()


class SigningKeys:
    """The IdP's keys by id; an unknown id refetches them, but not too often."""

    def __init__(self):
        self.keys: dict[str, jwt.PyJWK] = {}
        self.fetched = float("-inf")
        self.lock = threading.Lock()

    def get(self, kid: str) -> jwt.PyJWK:
        with self.lock:
            stale = time.monotonic() - self.fetched > JWKS_MIN_REFETCH_SECONDS
            if kid not in self.keys and stale:
                self.fetched = time.monotonic()
                self.keys = {k.key_id: k for k in jwks.get_jwk_set().keys if k.key_id}
            key = self.keys.get(kid)
        if key is None:
            raise RefusedError(401, "token refused: unknown signing key")
        return key


signing_keys = SigningKeys()


def verify(token: str) -> str:
    """The user a token names, once it is ours to accept (blocking: run in a thread)."""
    if not token:
        raise RefusedError(401, "no token")
    try:
        key = signing_keys.get(jwt.get_unverified_header(token).get("kid") or "")
        claims = jwt.decode(
            token,
            key.key,
            algorithms=["RS256"],
            audience=AUDIENCE,
            issuer=ISSUER,
            options={"require": ["exp", "iat", "iss", "aud"]},
        )
    except jwt.PyJWTError as e:
        raise RefusedError(401, f"token refused: {e}") from e
    user = str(claims.get(USER_CLAIM) or "")
    if not user:
        raise RefusedError(401, f"token has no {USER_CLAIM}")
    # slurmrestd would take sun or username over USER_CLAIM: a token where
    # they name someone else is one the gateway and slurmrestd read differently.
    for claim in SLURM_USER_CLAIMS:
        if claim in claims and claims[claim] != user:
            raise RefusedError(403, f"token's {claim} is not its {USER_CLAIM}")
    if user.strip().casefold() in PRIVILEGED:
        raise RefusedError(403, f"privileged user {user} is not served")
    return user


def check_route(method: str, path: str, query, user: str) -> None:
    # fullmatch: "$" would also match before a trailing newline (%0A).
    if not any(m == method and rx.fullmatch(path) for m, rx in ROUTES):
        raise RefusedError(403, "operation not allowed")
    # slurmrestd reads a repeated key as a list, the checks below one value.
    repeated = sorted({k for k in query if len(query.getlist(k)) > 1})
    if repeated:
        raise RefusedError(400, f"repeated query parameter: {', '.join(repeated)}")
    if path.endswith("/associations/") and query.get("user") != user:
        # A user may look up their own associations only.
        raise RefusedError(403, "associations of another user")


async def read_body(request: Request) -> bytes:
    """The body, refused as soon as it is larger than MAX_BODY (never buffered whole)."""
    declared = request.headers.get("content-length")
    if declared and (not declared.isdigit() or int(declared) > MAX_BODY):
        raise RefusedError(413, "body too large")
    body = bytearray()
    async for chunk in request.stream():
        body += chunk
        if len(body) > MAX_BODY:
            raise RefusedError(413, "body too large")
    return bytes(body)


def check_submit(body: bytes) -> None:
    try:
        payload = json.loads(body or b"{}")
    except ValueError as e:
        raise RefusedError(400, "body is not JSON") from e
    if not isinstance(payload, dict) or not isinstance(payload.get("job"), dict):
        raise RefusedError(400, "expected one job description in 'job'")
    if "jobs" in payload:
        raise RefusedError(400, "heterogeneous jobs are not served")
    named = [f for f in IDENTITY_FIELDS if f in payload["job"]]
    if named:
        raise RefusedError(403, f"job names who it runs as: {', '.join(named)}")


@app.get("/healthz")
async def healthz():
    return {"status": "ok"}


async def admit(request: Request, path: str, record: dict) -> tuple[str, bytes]:
    """The caller's user and request body, once every check has passed."""
    user = await asyncio.to_thread(verify, bearer(request))
    record["user"] = user
    check_route(request.method, path, request.query_params, user)
    if not limiter.allow(user):
        raise RefusedError(429, "rate limited")
    body = await read_body(request)
    if request.method == "POST":
        check_submit(body)
    return user, body


@app.api_route("/{path:path}", methods=["GET", "POST", "DELETE", "PUT", "PATCH"])
async def proxy(path: str, request: Request):
    started = time.monotonic()
    path = "/" + path
    client = request.client.host if request.client else ""
    record = {"method": request.method, "path": path, "client": client}
    try:
        user, body = await admit(request, path, record)
        response = await upstream.request(
            request.method,
            path,
            params=request.query_params,
            content=body or None,
            headers={
                # Only what slurmrestd needs: the token and the user it names.
                "X-SLURM-USER-TOKEN": bearer(request),
                "X-SLURM-USER-NAME": user,
                "Content-Type": request.headers.get("content-type", "application/json"),
                "Accept": "application/json",
            },
        )
    except RefusedError as e:
        record.update(status=e.status, refused=e.reason)
        audit.info(json.dumps(record))
        return JSONResponse({"error": e.reason}, status_code=e.status)
    except httpx.HTTPError as e:
        record.update(status=502, refused=f"upstream: {e}")
        audit.info(json.dumps(record))
        return JSONResponse({"error": "slurmrestd unreachable"}, status_code=502)
    record.update(status=response.status_code, ms=round((time.monotonic() - started) * 1000))
    audit.info(json.dumps(record))
    return Response(
        response.content,
        status_code=response.status_code,
        media_type=response.headers.get("content-type", "application/json"),
    )
