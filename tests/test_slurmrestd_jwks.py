"""RS256 tokens against a JWKS, and who a token may act as.

Real Slurm verifies RS256 tokens against ``AuthAltParameters=jwks=``,
names the user from ``sun``, ``username`` or ``userclaimfield=``, checks
neither issuer nor audience, and lets only root or SlurmUser name another
user in ``X-SLURM-USER-NAME``
(slurm://src/plugins/auth/jwt/auth_jwt.c#_handle_username@26.05+). slurmctld
likewise refuses a job submitted for another user by anyone else
(slurm://src/slurmctld/proc_req.c#_valid_id).
"""

from __future__ import annotations

import base64
import hashlib
import json
import random
import time

import pytest

from emulator.api.slurmrestd import auth
from emulator.core.database import SlurmDatabase
from emulator.slurm_version import current

V = current().api_version
SCRIPT = "#!/bin/bash\nhostname"


def _is_probable_prime(n: int, rounds: int = 20) -> bool:
    if n < 4:
        return n in (2, 3)
    if n % 2 == 0:
        return False
    d, r = n - 1, 0
    while d % 2 == 0:
        d //= 2
        r += 1
    rng = random.Random(n)  # noqa: S311 - a test key, not a secret
    for _ in range(rounds):
        x = pow(rng.randrange(2, n - 1), d, n)
        if x in (1, n - 1):
            continue
        for _ in range(r - 1):
            x = pow(x, 2, n)
            if x == n - 1:
                break
        else:
            return False
    return True


def _prime(bits: int, rng: random.Random) -> int:
    while True:
        candidate = rng.getrandbits(bits) | (1 << (bits - 1)) | 1
        if _is_probable_prime(candidate):
            return candidate


class RsaKey:
    """A small RSA key (test only) that signs RS256 tokens."""

    E = 65537

    def __init__(self, kid: str, seed: int):
        rng = random.Random(seed)  # noqa: S311 - a test key, not a secret
        while True:
            p, q = _prime(512, rng), _prime(512, rng)
            phi = (p - 1) * (q - 1)
            if p != q and phi % self.E:
                break
        self.kid = kid
        self.n = p * q
        self.d = pow(self.E, -1, phi)

    @staticmethod
    def _b64(data: bytes) -> str:
        return base64.urlsafe_b64encode(data).rstrip(b"=").decode()

    def jwk(self) -> dict:
        size = (self.n.bit_length() + 7) // 8
        return {
            "kty": "RSA",
            "use": "sig",
            "alg": "RS256",
            "kid": self.kid,
            "n": self._b64(self.n.to_bytes(size, "big")),
            "e": self._b64(self.E.to_bytes(3, "big")),
        }

    def token(self, claims: dict, alg: str = "RS256") -> str:
        header = {"alg": alg, "typ": "JWT", "kid": self.kid}
        signing_input = (
            f"{self._b64(json.dumps(header).encode())}.{self._b64(json.dumps(claims).encode())}"
        )
        size = (self.n.bit_length() + 7) // 8
        digest = (
            bytes.fromhex("3031300d060960864801650304020105000420")
            + hashlib.sha256(signing_input.encode()).digest()
        )
        encoded = b"\x00\x01" + b"\xff" * (size - len(digest) - 3) + b"\x00" + digest
        signature = pow(int.from_bytes(encoded, "big"), self.d, self.n).to_bytes(size, "big")
        return f"{signing_input}.{self._b64(signature)}"


@pytest.fixture(scope="module")
def idp_key():
    return RsaKey("idp-1", seed=1)


@pytest.fixture(scope="module")
def other_key():
    return RsaKey("other", seed=2)


@pytest.fixture
def jwks(tmp_path, monkeypatch, idp_key):
    path = tmp_path / "jwks.json"
    path.write_text(json.dumps({"keys": [idp_key.jwk()]}))
    monkeypatch.setenv("SLURM_EMULATOR_JWKS", str(path))
    monkeypatch.setenv("SLURM_EMULATOR_JWT_USER_CLAIM", "preferred_username")
    return path


def _claims(user="alice", lifespan=600, **extra):
    now = int(time.time())
    return {"iat": now, "exp": now + lifespan, "preferred_username": user, **extra}


def _ping(restd, token, user_name=None):
    headers = {"X-SLURM-USER-TOKEN": token}
    if user_name:
        headers["X-SLURM-USER-NAME"] = user_name
    return restd.get(f"/slurm/{V}/ping/", headers=headers)


class TestJwksVerification:
    def test_token_signed_by_the_key_set_names_the_user(self, restd, jwks, idp_key):
        response = _ping(restd, idp_key.token(_claims("alice")))
        assert response.status_code == 200
        assert response.json()["meta"]["client"]["user"] == "alice"

    def test_token_from_another_key_is_refused(self, restd, jwks, other_key):
        assert _ping(restd, other_key.token(_claims("alice"))).status_code == 401

    def test_expired_token_is_refused(self, restd, jwks, idp_key):
        assert _ping(restd, idp_key.token(_claims("alice", lifespan=-5))).status_code == 401

    def test_tampered_claims_are_refused(self, restd, jwks, idp_key):
        header, _, signature = idp_key.token(_claims("alice")).split(".")
        forged = RsaKey._b64(json.dumps(_claims("root")).encode())
        assert _ping(restd, f"{header}.{forged}.{signature}").status_code == 401

    def test_token_without_the_user_claim_is_refused(self, restd, jwks, idp_key):
        claims = _claims("alice")
        del claims["preferred_username"]
        assert _ping(restd, idp_key.token(claims)).status_code == 401

    def test_audience_and_issuer_are_not_checked(self, restd, jwks, idp_key):
        # As in Slurm: the key set is the only trust anchor. Whatever the
        # identity provider signs, for whichever client, is accepted -- which
        # is why a site puts an audience-checking gateway in front.
        token = idp_key.token(_claims("alice", aud="some-other-client", iss="https://elsewhere"))
        assert _ping(restd, token).status_code == 200

    def test_hs256_is_off_with_only_a_jwks(self, restd, jwks):
        token = auth.encode_jwt_hs256("alice", key=auth.DEFAULT_JWT_KEY)
        assert _ping(restd, token).status_code == 401

    def test_hs256_still_works_when_a_key_is_also_set(self, restd, jwks, monkeypatch):
        monkeypatch.setenv("SLURM_EMULATOR_JWT_KEY", "shared")
        monkeypatch.delenv("SLURM_EMULATOR_JWT_USER_CLAIM")
        token = auth.encode_jwt_hs256("bob", key="shared")
        response = _ping(restd, token)
        assert response.status_code == 200
        assert response.json()["meta"]["client"]["user"] == "bob"


class TestUserNameHint:
    def test_hint_naming_the_token_user_is_accepted(self, restd, jwks, idp_key):
        assert _ping(restd, idp_key.token(_claims("alice")), user_name="alice").status_code == 200

    def test_hint_naming_another_user_is_refused(self, restd, jwks, idp_key):
        assert _ping(restd, idp_key.token(_claims("alice")), user_name="bob").status_code == 401

    def test_slurm_user_may_proxy_for_another_user(self, restd, jwks, idp_key):
        response = _ping(restd, idp_key.token(_claims("slurm")), user_name="bob")
        assert response.status_code == 200
        assert response.json()["meta"]["client"]["user"] == "bob"

    def test_hs256_hint_naming_another_user_is_refused(self, restd, monkeypatch):
        monkeypatch.setenv("SLURM_EMULATOR_JWT_KEY", "shared")
        token = auth.encode_jwt_hs256("alice", key="shared")
        assert _ping(restd, token, user_name="bob").status_code == 401


class TestSubmitAsAnotherUser:
    @pytest.fixture
    def accounts(self, state_env):
        db = SlurmDatabase()
        db.load_state()
        db.add_account("proj1", "Project 1", "org")
        for user in ("alice", "bob"):
            db.add_user(user, default_account="proj1")
            db.add_association(user, "proj1")
        db.save_state()

    def _submit(self, restd, token, **job):
        body = {"job": {"account": "proj1", "script": SCRIPT, **job}}
        return restd.post(
            f"/slurm/{V}/job/submit", json=body, headers={"X-SLURM-USER-TOKEN": token}
        )

    def test_user_submits_as_themselves(self, restd, jwks, idp_key, accounts):
        response = self._submit(restd, idp_key.token(_claims("alice")))
        assert response.json()["errors"] == []
        job_id = response.json()["job_id"]
        job = restd.get(
            f"/slurm/{V}/job/{job_id}",
            headers={"X-SLURM-USER-TOKEN": idp_key.token(_claims("alice"))},
        ).json()["jobs"][0]
        assert job["user_name"] == "alice"

    def test_user_name_of_another_user_is_refused(self, restd, jwks, idp_key, accounts):
        response = self._submit(restd, idp_key.token(_claims("alice")), user_name="bob")
        errors = response.json()["errors"]
        assert [e["error_number"] for e in errors] == [2010]

    def test_root_may_submit_for_another_user(self, restd, jwks, idp_key, accounts):
        response = self._submit(restd, idp_key.token(_claims("root")), user_name="bob")
        assert response.json()["errors"] == []
