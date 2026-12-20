# Waldur HPC workspace straight on slurmrestd (no FirecREST)

Proof of concept for a **restricted** HPC workspace: Waldur runs and cancels
jobs and shows the cluster's live state (partitions, nodes, reservations)
through the cluster's own slurmrestd, with no FirecREST in between. slurmrestd
has no filesystem, so files and job output are not available. Waldur is assumed
to be **public-facing**, and the cluster is at a remote site.

```text
browser ──► Waldur (public) ──user token, exchanged for aud=slurmrestd──► gateway (site edge) ──► slurmrestd
   │              │                                                       iss/aud/exp, route      (internal network,
   └── OIDC ──► keycloak ◄──────────── JWKS ──────────────────────────────allowlist, user from      no published port;
                                                                          token, rate limit, audit  RS256 vs the JWKS)
```

## Trust model

- **Waldur holds no cluster credential.** There is no SlurmUser token and no
  `jwt_key`. Every call carries the signed-in user's own token, exchanged
  (RFC 8693) for the gateway's audience. Staff allow the gateway in
  `SLURMRESTD_ALLOWED_API_URLS` as `URL|audience`. An entry without an
  audience is ignored, so the sign-in token is never sent.
- **slurmrestd trusts the identity provider's keys and nothing else.** With
  `AuthAltParameters=jwks=`, Slurm checks a token's signature and expiry but
  neither `iss` nor `aud` (`auth_jwt.c`, verified against the 26.05 source). Any
  token the realm signs, for whichever client, is accepted. This is why
  slurmrestd is never exposed and **the gateway checks issuer and audience**.
  `verify.py` demonstrates the gap: inside the site network, slurmrestd
  accepts alice's plain sign-in token.
- **The cluster always sees the token's user.** The gateway drops the client's
  `X-SLURM-USER-NAME`, sets it from the token, and refuses job descriptions
  that name a user, uid or gid. Root and SlurmUser are never served. Waldur
  itself never names a user, and slurmrestd refuses a mismatched name for a
  non-privileged token anyway.
- **Smallest useful surface.** The gateway allows only the workspace's
  endpoints: ping, partitions, nodes, reservations, jobs (list, get, submit,
  cancel), accounting jobs, and the caller's own associations. There are no
  slurmdbd writes, no node, partition or reservation changes, and no
  reconfigure. Admin work (accounts, associations, limits) stays on the site
  agent's own path, inside the site.
- **Waldur adds its own layer.** Each workspace is confined to its
  allocation's Slurm account. Before the first call, Waldur checks that the
  cluster takes the token for the allocation's login and that the login holds
  the account (the same identity check as for FirecREST).

## Run

```bash
# 1. Keycloak, cluster (emulator slurmrestd with JWKS auth), gateway
KC_PORT=8080 GATEWAY_PORT=8443 ./up.sh

# 2. A Waldur dev stack on a mastermind with the slurmrestd backend
#    (branch feature/slurmrestd-workspace-poc), then seed it
./scripts/start-dev-stack.sh --skip-preset
cd waldur-mastermind
KC_PORT=8080 GATEWAY_PORT=8443 uv run waldur shell < ../slurm-emulator/examples/slurmrestd-direct/seed_waldur.py
# restart mastermind if it was already running: it caches settings per process

# 3. End to end: through Waldur, then attacks at the site's edge
uv run ../slurm-emulator/examples/slurmrestd-direct/verify.py \
    --waldur-url http://localhost:8000 --kc-port 8080 --gateway-port 8443
```

`verify.py --skip-waldur` runs only the edge checks, which need no Waldur.

| Keycloak user | Cluster accounts | Waldur |
|---|---|---|
| alice | `alloc_climate`, `alloc_genomics` | member of Climate and Genomics |
| bob | `alloc_climate`, `alloc_private` | member of Climate |
| mallory | `alloc_private` | a user in no project |

## What it shows

Through Waldur, as alice and bob:

- both workspaces are listed with `scheduler: slurmrestd`, `jobs_enabled`, and
  `files_enabled: false`;
- the overview reports the user's identity and scheduler health;
- partitions combine the limits Waldur publishes with live node counts;
- cluster load shows node states and the maintenance reservation;
- jobs are submitted, followed to `COMPLETED`, listed per allocation, and
  cancelled;
- bob cannot cancel alice's job, because Slurm refuses: he is not the owner;
- files and job output are refused with an explanation;
- mallory sees no workspace and cannot open one by its UUID.

At the edge, with tokens straight from Keycloak:

- the sign-in token is refused (wrong audience);
- a spoofed `X-SLURM-USER-NAME` is replaced by the token's user;
- a job naming another user is refused;
- charging an account the user is not associated with fails in Slurm;
- slurmdbd writes and other users' associations are not served;
- garbage tokens are refused;
- slurmrestd itself accepts the sign-in token, which is the gap the gateway
  closes;
- slurmrestd publishes no port.

## Not covered (production gaps)

- **TLS.** The local stack is plain HTTP. In production the gateway terminates
  TLS 1.3, ideally with mTLS from Waldur's egress, and allowlists Waldur's
  source addresses.
- **Replay.** slurmrestd has no replay protection. Exchanged tokens should be
  short-lived (minutes), and the gateway could track `jti`.
- **Per-site trust.** Slurm trusts every key in the JWKS. A site should trust a
  realm (or signing key) dedicated to its users, not a shared one.
- **Files.** Job output, file browsing and uploads need FirecREST or another
  site service; slurmrestd has none.
- **API versions.** The data_parser version is pinned per offering
  (`slurmrestd_api_version`). Each version is removed about two years after its
  release, so offerings must move with the site's Slurm upgrades.
