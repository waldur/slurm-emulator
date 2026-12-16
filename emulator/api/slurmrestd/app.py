"""slurmrestd emulator FastAPI application (default port 6820).

Run with ``slurm-emulator`` console script ``slurmrestd-emulator`` or
``uvicorn emulator.api.slurmrestd.app:app --port 6820``. Rejection
behavior matches real slurmrestd: missing/invalid auth → 401 plain
text, unknown URL or unsupported API version → 404 plain text, both
with ``Connection: Close``; everything else returns the JSON envelope.
"""

from __future__ import annotations

import asyncio
import weakref
from typing import Any

import uvicorn
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, PlainTextResponse
from starlette.exceptions import HTTPException as StarletteHTTPException

from emulator import __version__
from emulator.api.slurmrestd.envelope import (
    ESLURM_REST_UNKNOWN_URL,
    ESLURM_REST_UNKNOWN_URL_METHOD,
    SLURM_ERROR,
    SLURMDBD_PLUGIN,
    SlurmdbRequestError,
    SlurmrestdRejectError,
    api_version,
    make_response,
    reject_response,
    slurm_error,
)
from emulator.api.slurmrestd.faults import FaultMiddleware
from emulator.api.slurmrestd.routers import slurmctld, slurmdb

DEFAULT_PORT = 6820

_URL_UNRESERVED = frozenset("0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ~-._")
_HEX = frozenset("0123456789abcdefABCDEF")


def query_string_parses(query: str) -> bool:
    """Whether slurmrestd's url-encoded serializer accepts this query string.

    Only rfc3986 unreserved characters pass as they are; ``%XX`` escapes,
    ``+`` (space), ``&``/``;`` and ``=`` have their rfc1866 meaning, and any
    other character -- a literal ``,`` in ``user=a,b`` -- fails the whole
    request (slurm://src/plugins/serializer/url-encoded/serializer_url_encoded.c#serialize_p_string_to_data).
    A second ``=`` in a value, or one before any key, fails too.
    """
    key = buffer = False
    i = 0
    while i < len(query):
        char = query[i]
        if char in _URL_UNRESERVED or char == "+":
            buffer = True
        elif char == "%":
            if i + 2 >= len(query) or query[i + 1] not in _HEX or query[i + 2] not in _HEX:
                return False
            if query[i + 1 : i + 3] == "00":
                return False
            buffer = True
            i += 2
        elif char in "&;":
            key = buffer = False
        elif char == "=":
            if not key and not buffer:
                return False
            if key and buffer:
                return False
            if not key:
                key, buffer = True, False
        else:
            return False
        i += 1
    return True


def _build_openapi_spec(app: FastAPI) -> dict[str, Any]:
    """FastAPI auto-spec dressed up as the real self-description.

    Real slurmrestd generates its spec at runtime (no data_parser spec
    file ships in the Slurm tree), so we do the same rather than
    vendoring the 15k-line v0.0.45 document.
    """
    spec = app.openapi()
    spec["info"]["title"] = "Slurm REST API"
    spec["info"]["version"] = api_version()
    spec["paths"] = {
        path.replace("{version}", api_version()): operations
        for path, operations in spec.get("paths", {}).items()
    }
    return spec


def create_app() -> FastAPI:
    app = FastAPI(
        title="Slurm REST API",
        version=f"{api_version()} (slurm-emulator {__version__})",
        openapi_url=None,  # served manually at the real slurmrestd paths
        docs_url=None,
        redoc_url=None,
    )
    app.include_router(slurmdb.router)
    app.include_router(slurmctld.router)

    # One request at a time, from loading the state to saving it. Every
    # request loads the whole JSON state and a write saves all of it back
    # (state.py), so two requests in flight would start from the same
    # snapshot and the later save would drop the earlier one's changes.
    # Reads are included: listing or fetching jobs advances them and saves.
    # slurmdbd applies concurrent requests one by one; a site agent serving
    # several offerings sends them concurrently, one worker per offering.
    # One lock per event loop, made inside it: on Python 3.9 an asyncio.Lock
    # binds to the loop current when it is made, and a server runs one loop,
    # but an app can be served from several (test clients each start one).
    request_locks: weakref.WeakKeyDictionary = weakref.WeakKeyDictionary()

    @app.middleware("http")
    async def one_request_at_a_time(request: Request, call_next):
        loop = asyncio.get_running_loop()
        lock = request_locks.get(loop)
        if lock is None:
            lock = request_locks[loop] = asyncio.Lock()
        async with lock:
            return await call_next(request)

    @app.middleware("http")
    async def refuse_unparsable_query(request: Request, call_next):
        query = request.scope.get("query_string", b"").decode("latin-1")
        if query and not query_string_parses(query):
            return reject_response(SLURM_ERROR)
        return await call_next(request)

    # Added last, so outermost: a delayed request must not hold the lock above.
    app.add_middleware(FaultMiddleware)

    @app.exception_handler(SlurmdbRequestError)
    async def handle_slurmdb_request_error(
        request: Request, exc: SlurmdbRequestError
    ) -> JSONResponse:
        # A validated-then-refused slurmdbd update (e.g. the DefaultQOS check)
        # comes back enveloped, like any other handler-level error.
        return make_response(
            request,
            SLURMDBD_PLUGIN,
            exc.cluster,
            errors=[slurm_error(exc.description, exc.error_number, request.url.path)],
        )

    @app.exception_handler(SlurmrestdRejectError)
    async def handle_reject(_request: Request, exc: SlurmrestdRejectError) -> PlainTextResponse:
        return reject_response(exc.error_number)

    @app.exception_handler(StarletteHTTPException)
    async def handle_http_exception(
        _request: Request, exc: StarletteHTTPException
    ) -> PlainTextResponse:
        # Unknown paths and unsupported methods reject exactly like
        # _operations_router_reject (slurm://src/slurmrestd/operations.c#_operations_router_reject).
        if exc.status_code == 404:
            return reject_response(ESLURM_REST_UNKNOWN_URL)
        if exc.status_code == 405:
            return reject_response(ESLURM_REST_UNKNOWN_URL_METHOD)
        return PlainTextResponse(str(exc.detail), status_code=exc.status_code)

    # Real slurmrestd self-description paths (slurm://src/slurmrestd/openapi.c#"/openapi/v3").
    @app.get("/openapi.json", include_in_schema=False)
    @app.get("/openapi", include_in_schema=False)
    @app.get("/openapi/v3", include_in_schema=False)
    async def openapi_spec() -> JSONResponse:
        return JSONResponse(_build_openapi_spec(app))

    return app


app = create_app()


def main() -> None:
    uvicorn.run(app, host="0.0.0.0", port=DEFAULT_PORT)


if __name__ == "__main__":
    main()
