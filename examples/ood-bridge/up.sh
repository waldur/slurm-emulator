#!/usr/bin/env bash
# Add Open OnDemand and the Waldur bridge to the slurmrestd-direct site.
#
#   KC_PORT=8080 GATEWAY_PORT=8443 OOD_PORT=8090 ./up.sh
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
export KC_PORT="${KC_PORT:-8080}" GATEWAY_PORT="${GATEWAY_PORT:-8443}" OOD_PORT="${OOD_PORT:-8090}"
compose=(docker compose -f "$here/../slurmrestd-direct/docker-compose.yml" -f "$here/docker-compose.yml")

# The site itself (Keycloak, cluster, gateway, accounts) first.
"$here/../slurmrestd-direct/up.sh" >/dev/null
echo ">> OnDemand + bridge (the cluster restarts with its login node and /home)"
"${compose[@]}" up --build -d --wait slurm ood
"${compose[@]}" run -T --rm --no-deps keycloak-setup-ood </dev/null

cat <<MSG

OnDemand: http://localhost:${OOD_PORT}  (alice, bob, mallory / password)
Bridge:   http://localhost:${OOD_PORT}/pun/sys/waldur-bridge  (bearer tokens for aud=waldur-ood-bridge only)

Next: seed Waldur (from waldur-mastermind, with the dev stack's settings), then verify:
  KC_PORT=${KC_PORT} GATEWAY_PORT=${GATEWAY_PORT} uv run waldur shell < ../slurm-emulator/examples/slurmrestd-direct/seed_waldur.py
  OOD_PORT=${OOD_PORT} uv run waldur shell < ../slurm-emulator/examples/ood-bridge/seed_waldur.py
  uv run ../slurm-emulator/examples/ood-bridge/verify.py --waldur-url http://localhost:<backend-port>
MSG
