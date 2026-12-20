#!/usr/bin/env bash
# Bring up Keycloak, the emulated cluster (slurmrestd with JWKS auth) and the
# site gateway, then seed the cluster's accounts as the site admin would.
#
#   KC_PORT=8080 GATEWAY_PORT=8443 ./up.sh
set -euo pipefail
cd "$(dirname "$0")"

export KC_PORT="${KC_PORT:-8080}"
export GATEWAY_PORT="${GATEWAY_PORT:-8443}"

echo ">> docker compose up (keycloak, slurm, gateway)"
docker compose up --build -d --wait keycloak slurm gateway
docker compose run --rm keycloak-setup

# The allocations Waldur points at. Associations are enforced:
#   alloc_climate  -- alice, bob   (project "Climate" in Waldur)
#   alloc_genomics -- alice        (project "Genomics")
#   alloc_private  -- bob, mallory (not in Waldur)
# Seeded from inside the container with an admin token signed by the site
# key, as `scontrol token` would give the site agent -- never through the
# gateway, which serves no slurmdbd writes and no root.
echo ">> Seeding cluster accounts and associations (admin path, inside the site)"
docker compose exec -T slurm python3 - <<'PY'
import json, os, urllib.request
from emulator.api.slurmrestd.auth import encode_jwt_hs256
token = encode_jwt_hs256("root", key=os.environ["SLURM_EMULATOR_JWT_KEY"])
def post(path, body):
    req = urllib.request.Request(
        f"http://localhost:6820/slurmdb/v0.0.45/{path}", data=json.dumps(body).encode(),
        headers={"X-SLURM-USER-TOKEN": token, "Content-Type": "application/json"}, method="POST")
    with urllib.request.urlopen(req, timeout=10) as r:
        errors = json.loads(r.read() or b"{}").get("errors") or []
        assert not errors, errors
post("accounts/", {"accounts": [
    {"name": "alloc_climate", "description": "Climate modelling", "organization": "waldur"},
    {"name": "alloc_genomics", "description": "Genome assembly", "organization": "waldur"},
    {"name": "alloc_private", "description": "Outside Waldur", "organization": "other"}]})
post("associations/", {"associations": [
    {"account": "alloc_climate", "user": "alice"},
    {"account": "alloc_climate", "user": "bob"},
    {"account": "alloc_genomics", "user": "alice"},
    {"account": "alloc_private", "user": "bob"},
    {"account": "alloc_private", "user": "mallory"}]})
print("seeded")
PY

cat <<MSG

Stack is up:
  Keycloak  http://localhost:${KC_PORT}/auth  (realm kcrealm; alice, bob, mallory / password)
  Gateway   http://localhost:${GATEWAY_PORT}  (the only way in; slurmrestd has no published port)

Next: seed Waldur (from waldur-mastermind, with the dev stack's settings):
  KC_PORT=${KC_PORT} GATEWAY_PORT=${GATEWAY_PORT} \\
    uv run waldur shell < ../slurm-emulator/examples/slurmrestd-direct/seed_waldur.py
Then check it end to end:
  uv run ../slurm-emulator/examples/slurmrestd-direct/verify.py --waldur-url http://localhost:<backend-port>
MSG
