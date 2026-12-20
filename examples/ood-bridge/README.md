# Waldur's HPC workspace through Open OnDemand

A proof of concept for sites that already run Open OnDemand (OOD) and offer
neither FirecREST nor slurmrestd to the outside. Waldur is public-facing; the
site installs one small OOD system app, the **Waldur bridge**, and gives it one
Apache location. Waldur then gets the full workspace, files included,
through its existing FirecREST client, with no Waldur code changes.

This example extends [`../slurmrestd-direct`](../slurmrestd-direct): one
emulated site, reachable both ways, behind the same Keycloak realm.

## Why a bridge, not OOD's own routes

OOD has no API. Its developers [discourage calling the dashboard's
routes](https://discourse.openondemand.org/t/integrating-custom-job-submissions-via-ood-api/4202).
They are internal and change between releases, most writes answer in HTML
behind Rails CSRF tokens, and partitions, nodes, reservations and job
submission have no route at all. The developers point to the CLI and
`ood_core`, which is what the dashboard itself runs.

What OOD does offer is a supported extension point. A system app under
`/var/www/ood/apps/sys/` runs in each user's own nginx (PUN), under Passenger,
**as that Unix user**, after Apache has authenticated the request and mapped
the user. The bridge uses exactly that:

```text
Waldur ── user's token, exchanged for aud=waldur-ood-bridge ──► OOD Apache
                                                    │  /pun/sys/waldur-bridge:
                                                    │  bearer only, iss + aud pinned
                                                    ▼
                                  user's PUN (nginx + Passenger, as alice)
                                                    │
                                     waldur-bridge app (as alice)
                                      │ Slurm CLI over ssh to clusters.d
                                      │ submit_host, JSON output (--json)
                                      │ files with alice's own permissions
                                      ▼
                                   cluster (login node, /home)
```

* **No credential, no privilege.** The bridge holds no secret and runs no
  `sudo`. Slurm commands and file access run as the user, so Slurm and Unix
  permissions decide: bob cannot cancel alice's job or list her home.
* **OOD's configuration, not a copy of it.** The systems come from OOD's
  `clusters.d` (`job.adapter: slurm`, `job.submit_host`). File paths honour
  `OOD_ALLOWLIST_PATH` like OOD's file browser. Users come from OOD's
  `user_map_*`, and `nginx_stage` refuses system accounts (`min_uid`).
* **A stable contract Waldur owns.** The bridge answers the FirecREST v2 paths
  Waldur calls (`/status`, `/compute`, `/filesystem/.../ops/{ls,view,tail,upload}`),
  so the offering just sets `firecrest_api_url` to the bridge. Scheduler data
  comes from `squeue --json` and `scontrol --json show ...` (Slurm ≥ 22.05),
  which have slurmrestd's shapes. Jobs are submitted with `sbatch`, the script
  on stdin, as `ood_core` does it.

## The trust boundary is one Apache location

By default OOD's Apache takes only browser sessions. The bridge needs bearer
tokens, and accepting them everywhere would let a token Waldur holds drive the
user's whole OOD, including the shell app. So
[`ood/bridge-locations.conf`](ood/bridge-locations.conf) is appended after
OOD's generated locations (Apache merges them in order; OOD's
`custom_vhost_directives` would land before them and lose). It does two things:

* `/pun/sys/waldur-bridge` uses `AuthType oauth20`, which takes bearer tokens
  only. They are verified against the realm's JWKS and must carry
  `iss = the realm` and `aud = waldur-ood-bridge`.
* `^/nginx/init$` uses `AuthType auth-openidc`, which takes a cookie or a
  bearer token, with the same audience or OOD's own client. A first call finds
  no PUN running, and OOD redirects it there to start one.

Everything else keeps `AuthType openid-connect` (cookie sessions). In
mod_auth_openidc terms these are `OIDCOAuthVerifyJwksUri` and
`OIDCOAuthRemoteUserClaim`, set through `ood_portal.yml` `oidc_settings`.

## Run it

```bash
KC_PORT=20306 GATEWAY_PORT=20307 OOD_PORT=20308 ./up.sh
# from waldur-mastermind, with the dev stack's database settings:
KC_PORT=20306 GATEWAY_PORT=20307 uv run waldur shell < ../slurm-emulator/examples/slurmrestd-direct/seed_waldur.py
OOD_PORT=20308 uv run waldur shell < ../slurm-emulator/examples/ood-bridge/seed_waldur.py
uv run ../slurm-emulator/examples/ood-bridge/verify.py \
  --waldur-url http://localhost:20300 --kc-port 20306 --ood-port 20308
```

OOD 4.2.6 runs from the RPMs on Rocky 9 (OOD has no EL10 build for arm64),
the bridge on AppStream's Python 3.14, and Apache in the foreground. The
emulated cluster gains its login node (the SSH plane on port 2222, which takes
the connecting user's name), job execution, and a `/home` shared with OOD, so
job output is a real file. `verify.py` runs 34 checks:

| Through Waldur | At OOD's edge |
|---|---|
| full workspaces (jobs and files) for alice's allocations | only a token for `aud=waldur-ood-bridge` opens the bridge (the sign-in token, a slurmrestd-gateway token, garbage and no token are refused) |
| overview, partitions, cluster load, maintenance | that token does not open OOD's dashboard, shell or files |
| a job that really runs; its output read back from the file | the bridge runs as the token's user, with their Slurm accounts |
| the home directory lists and shows the output file | alice's token cannot list bob's home; uploading into `/etc` is refused |
| bob cannot cancel alice's job or list her home | upload into her own home, and read it back |
| | devices, FIFOs, negative sizes and comma-smuggled variables are refused |
| Genomics does not show Climate's job; mallory sees nothing | browser sign-in to OOD still works, and its cookie does not open the bridge |

## What a site has to do

1. Install the app: copy `bridge/` to `/var/www/ood/apps/sys/waldur-bridge`
   and run `nginx_stage app -u <any user> -r /sys/waldur-bridge -i /pun -N`
   once, so PUNs know it. It needs Python and PyYAML and nothing else: `bin/python` picks
   AppStream's `python3.14` (`dnf install python3.14 python3.14-pyyaml`), else
   `python3.12`, else the system `python3`.
2. Add the two locations and the two `oidc_settings`. Trust Waldur's issuer
   (in this PoC the same realm), or exchange its tokens into the site's realm.
3. Agree on the audience (`waldur-ood-bridge`) and register it in Waldur:
   `FIRECREST_ALLOWED_API_URLS = https://ood.site/pun/sys/waldur-bridge|waldur-ood-bridge`.

## Not done: what production needs

* **TLS.** The PoC serves plain HTTP on localhost (mod_ssl's default site is
  removed). A real OOD terminates TLS already.
* **Token lifetime and replay.** As for slurmrestd, use short-lived exchanged
  tokens. mod_auth_openidc checks `exp`, not `jti`.
* **History.** Jobs come from `squeue --states=all`, so finished jobs show
  until slurmctld purges them (`MinJobAge`). Older history needs
  `sacct --json`, which the emulator does not serve yet.
* **Larger files.** `view` and `upload` are capped (1 MiB, 5 MiB). FirecREST's
  staged transfers have no equivalent here.
* **`ood_core`.** The PoC is Python and calls the Slurm CLI's JSON output. A
  Ruby version on `ood_core` would also inherit `bin_overrides`, `sbatch` wrappers
  and non-Slurm adapters. The HTTP contract would stay the same.
* **First call latency.** Starting a user's PUN takes about a second. The
  client follows the `/nginx/init` redirect, and a `POST` that triggers it
  turns into a `GET`. Waldur's first call per workspace is a status read, which
  starts the PUN.
