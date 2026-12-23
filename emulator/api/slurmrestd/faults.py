"""slurmrestd's side of fault injection (emulator/core/faults.py)."""

from __future__ import annotations

import asyncio
import json

from starlette.requests import Request
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from emulator.api.slurmrestd.envelope import (
    SLURM_ERROR,
    SLURMCTLD_PLUGIN,
    SLURMDBD_PLUGIN,
    make_response,
    slurm_error,
)
from emulator.api.slurmrestd.state import RequestState
from emulator.core import faults


class FaultMiddleware:
    """Applies the fault for a request before anything else sees it.

    Outermost, so that a delayed request holds no lock: other requests, such as
    a test reading the state meanwhile, are served.

    A request whose client goes away while it waits is dropped without effect,
    like a command killed along with the agent that ran it.
    """

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        target = (
            faults.rest_command(scope["method"], scope["path"]) if scope["type"] == "http" else None
        )
        fault = faults.claim(*target) if target else None
        if fault is None:
            await self.app(scope, receive, send)
            return

        if fault.seconds is not None:
            body = await _read_body(receive)
            if body is None or await _client_left(receive, fault.seconds):
                return
            receive = _replay(body, receive)

        if fault.kind == faults.DELAY:
            await self.app(scope, receive, send)
        elif fault.kind == faults.EMPTY and scope["method"] == "GET":
            await self._send_without_records(scope, receive, send)
        else:
            errors = None
            if fault.kind != faults.EMPTY:
                errors = [slurm_error(fault.message, SLURM_ERROR, scope["path"])]
            plugin = SLURMDBD_PLUGIN if scope["path"].startswith("/slurmdb/") else SLURMCTLD_PLUGIN
            response = make_response(Request(scope), plugin, RequestState().cluster, errors=errors)
            await response(scope, receive, send)

    async def _send_without_records(self, scope: Scope, receive: Receive, send: Send) -> None:
        """Answer as the endpoint does, with its records taken out."""
        start: Message = {}
        body = b""

        async def capture(message: Message) -> None:
            nonlocal start, body
            if message["type"] == "http.response.start":
                start = message
            elif message["type"] == "http.response.body":
                body += message.get("body", b"")

        await self.app(scope, receive, capture)
        if start["status"] == 200:
            body = json.dumps(faults.without_records(json.loads(body))).encode()
            headers = [(k, v) for k, v in start["headers"] if k.lower() != b"content-length"]
            start = {
                **start,
                "headers": [*headers, (b"content-length", str(len(body)).encode())],
            }
        await send(start)
        await send({"type": "http.response.body", "body": body})


async def _read_body(receive: Receive) -> bytes | None:
    """The request's body, or None when the client left before sending it all."""
    body = b""
    while True:
        message = await receive()
        if message["type"] == "http.disconnect":
            return None
        body += message.get("body", b"")
        if not message.get("more_body"):
            return body


async def _client_left(receive: Receive, seconds: float) -> bool:
    """Wait, and tell whether the client disconnected before the time was up."""
    disconnect = asyncio.ensure_future(receive())
    done, _ = await asyncio.wait({disconnect}, timeout=seconds)
    if not done:
        disconnect.cancel()
    return bool(done)


def _replay(body: bytes, receive: Receive) -> Receive:
    sent = False

    async def replay() -> Message:
        nonlocal sent
        if sent:
            return await receive()
        sent = True
        return {"type": "http.request", "body": body, "more_body": False}

    return replay
