"""slurmrestd authentication emulation (rest_auth/jwt semantics).

Token sources match slurm://src/slurmrestd/plugins/auth/jwt/jwt.c:
``X-SLURM-USER-TOKEN`` header or ``Authorization: Bearer``, with the
optional ``X-SLURM-USER-NAME`` hint. By default any non-empty token is
accepted; setting ``SLURM_EMULATOR_JWT_KEY`` switches on real HS256
verification (signature + ``exp``), with the ``sun`` claim naming the
user as in real auth/jwt.

``SLURM_EMULATOR_JWKS`` switches on RS256 verification against a JSON Web
Key Set, as ``AuthAltParameters=jwks=`` does: a path to the JWKS file, or,
as an emulator convenience for compose stacks, an ``http(s)://`` URL that
is fetched (and fetched again when a token names an unknown ``kid``). As in
Slurm, the key set is the only trust anchor: issuer and audience are not
checked, so any token the identity provider signs is accepted.
``SLURM_EMULATOR_JWT_USER_CLAIM`` is ``userclaimfield=``, read after ``sun``
and ``username``. With JWKS alone HS256 is off, as in Slurm, unless
``SLURM_EMULATOR_JWT_KEY`` is set too.

A verified token names the user. An ``X-SLURM-USER-NAME`` naming anyone
else is refused unless the token belongs to root or SlurmUser, who may
proxy for other users (slurm://src/plugins/auth/jwt/auth_jwt.c#_handle_username@26.05+).

Implemented with the stdlib only — no PyJWT dependency.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import os
import threading
import time
import urllib.request
from pathlib import Path
from typing import Any, Optional

from fastapi import Request

from emulator.api.slurmrestd.envelope import ESLURM_REST_AUTH_FAIL, SlurmrestdRejectError

DEFAULT_JWT_KEY = "slurm-emulator-dev-key"

# Users whose token may name another user in X-SLURM-USER-NAME.
PROXY_USERS = frozenset({"root", "slurm"})

# DER prefix of an EMSA-PKCS1-v1_5 SHA-256 DigestInfo (RFC 8017 9.2).
_SHA256_DIGEST_INFO = bytes.fromhex("3031300d060960864801650304020105000420")


def _b64url_encode(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def _b64url_decode(text: str) -> bytes:
    padding = "=" * (-len(text) % 4)
    return base64.urlsafe_b64decode(text + padding)


def _signature(signing_input: bytes, key: str) -> bytes:
    return hmac.new(key.encode("utf-8"), signing_input, hashlib.sha256).digest()


def encode_jwt_hs256(
    username: str,
    lifespan: int = 1800,
    key: Optional[str] = None,
    now: Optional[int] = None,
) -> str:
    """Mint an HS256 JWT like ``scontrol token`` (claims iat/exp/sun)."""
    issued_at = int(now if now is not None else time.time())
    header = {"alg": "HS256", "typ": "JWT"}
    claims = {"iat": issued_at, "exp": issued_at + lifespan, "sun": username}
    signing_input = (
        f"{_b64url_encode(json.dumps(header).encode())}"
        f".{_b64url_encode(json.dumps(claims).encode())}"
    ).encode("ascii")
    signature = _signature(signing_input, key or DEFAULT_JWT_KEY)
    return f"{signing_input.decode('ascii')}.{_b64url_encode(signature)}"


def decode_jwt_hs256(token: str, key: str, now: Optional[int] = None) -> dict[str, Any]:
    """Verify signature and expiry; raises ValueError on any failure."""
    try:
        header_b64, claims_b64, signature_b64 = token.split(".")
        signing_input = f"{header_b64}.{claims_b64}".encode("ascii")
        signature = _b64url_decode(signature_b64)
        claims = json.loads(_b64url_decode(claims_b64))
    except Exception as e:
        raise ValueError(f"Malformed JWT: {e}") from e

    if not hmac.compare_digest(signature, _signature(signing_input, key)):
        msg = "Bad JWT signature"
        raise ValueError(msg)
    expires = claims.get("exp")
    if expires is not None and int(now if now is not None else time.time()) >= int(expires):
        msg = "Expired JWT"
        raise ValueError(msg)
    return claims


def _b64url_int(text: str) -> int:
    return int.from_bytes(_b64url_decode(text), "big")


def _rs256_valid(signing_input: bytes, signature: bytes, jwk: dict[str, Any]) -> bool:
    """RSASSA-PKCS1-v1_5 with SHA-256 against one RSA JWK."""
    try:
        modulus, exponent = _b64url_int(jwk["n"]), _b64url_int(jwk["e"])
    except (KeyError, ValueError):
        return False
    size = (modulus.bit_length() + 7) // 8
    if len(signature) != size:
        return False
    encoded = pow(int.from_bytes(signature, "big"), exponent, modulus).to_bytes(size, "big")
    digest = _SHA256_DIGEST_INFO + hashlib.sha256(signing_input).digest()
    padding = size - len(digest) - 3
    if padding < 8:
        return False
    expected = b"\x00\x01" + b"\xff" * padding + b"\x00" + digest
    return hmac.compare_digest(encoded, expected)


class _KeySet:
    """The JWKS named by SLURM_EMULATOR_JWKS, loaded once per source."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._source: Optional[str] = None
        self._keys: list[dict[str, Any]] = []

    def _load(self, source: str) -> list[dict[str, Any]]:
        if source.startswith(("http://", "https://")):
            with urllib.request.urlopen(source, timeout=5) as response:  # noqa: S310
                data = json.loads(response.read())
        else:
            data = json.loads(Path(source).read_text(encoding="utf-8"))
        return [
            key
            for key in data.get("keys", [])
            if key.get("kty") == "RSA" and key.get("use", "sig") == "sig"
        ]

    def keys(self, source: str, kid: Optional[str]) -> list[dict[str, Any]]:
        with self._lock:
            if self._source != source:
                self._source, self._keys = source, []
            known = any(key.get("kid") == kid for key in self._keys)
            if not self._keys or (kid and not known):
                # A rotated identity provider key: fetch again (URL sources).
                try:
                    self._keys = self._load(source)
                except (OSError, ValueError):
                    if not self._keys:
                        raise
            if kid:
                return [key for key in self._keys if key.get("kid") == kid]
            return list(self._keys)


_key_set = _KeySet()


def decode_jwt_rs256(token: str, source: str, now: Optional[int] = None) -> dict[str, Any]:
    """Verify an RS256 token against the JWKS at *source*; raises ValueError."""
    try:
        header_b64, claims_b64, signature_b64 = token.split(".")
        header = json.loads(_b64url_decode(header_b64))
        claims = json.loads(_b64url_decode(claims_b64))
        signature = _b64url_decode(signature_b64)
    except Exception as e:
        raise ValueError(f"Malformed JWT: {e}") from e
    if header.get("alg") != "RS256":
        msg = "Only RS256 is verified against a JWKS"
        raise ValueError(msg)
    try:
        candidates = _key_set.keys(source, header.get("kid"))
    except (OSError, ValueError) as e:
        raise ValueError(f"JWKS unavailable: {e}") from e
    signing_input = f"{header_b64}.{claims_b64}".encode("ascii")
    if not any(_rs256_valid(signing_input, signature, jwk) for jwk in candidates):
        msg = "Bad JWT signature"
        raise ValueError(msg)
    expires = claims.get("exp")
    if expires is None or int(now if now is not None else time.time()) >= int(expires):
        msg = "Expired JWT"
        raise ValueError(msg)
    return claims


def _token_alg(token: str) -> str:
    try:
        return str(json.loads(_b64url_decode(token.split(".")[0])).get("alg") or "")
    except Exception:  # a malformed token fails verification later
        return ""


def _token_user(claims: dict[str, Any]) -> str:
    """The token's user: ``sun``, then ``username``, then the userclaimfield claim.

    Same order as slurm://src/plugins/auth/jwt/auth_jwt.c#_handle_username@26.05+.
    """
    claim = os.environ.get("SLURM_EMULATOR_JWT_USER_CLAIM", "").strip()
    return str(
        claims.get("sun") or claims.get("username") or (claims.get(claim) if claim else "") or ""
    )


def slurmrestd_auth(request: Request) -> None:
    """FastAPI dependency enforcing slurmrestd token auth."""
    token = request.headers.get("X-SLURM-USER-TOKEN")
    if not token:
        authorization = request.headers.get("Authorization", "")
        if authorization.startswith("Bearer "):
            token = authorization[len("Bearer ") :].strip()
    if not token:
        raise SlurmrestdRejectError(ESLURM_REST_AUTH_FAIL)

    requested = request.headers.get("X-SLURM-USER-NAME")
    key = os.environ.get("SLURM_EMULATOR_JWT_KEY")
    jwks = os.environ.get("SLURM_EMULATOR_JWKS", "").strip()
    if not key and not jwks:
        # Lenient mode: any token, the header names the user.
        request.state.slurm_user = requested or "root"
        return

    if not (jwks and _token_alg(token) == "RS256") and not key:
        # HS256 is off while only a JWKS is configured.
        raise SlurmrestdRejectError(ESLURM_REST_AUTH_FAIL)
    try:
        if jwks and _token_alg(token) == "RS256":
            claims = decode_jwt_rs256(token, jwks)
        else:
            claims = decode_jwt_hs256(token, key)
    except ValueError as e:
        raise SlurmrestdRejectError(ESLURM_REST_AUTH_FAIL) from e

    username = _token_user(claims)
    if not username:
        raise SlurmrestdRejectError(ESLURM_REST_AUTH_FAIL)
    if requested and requested != username:
        if username not in PROXY_USERS:
            # auth/jwt: a non-SlurmUser token may not act as another user.
            raise SlurmrestdRejectError(ESLURM_REST_AUTH_FAIL)
        username = requested
    request.state.slurm_user = username
