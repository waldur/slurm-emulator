# ruff: noqa: INP001 -- a script for `waldur shell`, not a package module
"""Add the Open OnDemand offering to a seeded Waldur (run via `waldur shell`).

  OOD_PORT=8090 uv run waldur shell < seed_waldur.py

Run ../slurmrestd-direct/seed_waldur.py first: it creates the identity
provider, the people, the projects and the HPC Centre. Idempotent. Adds
  - FIRECREST_ALLOWED_API_URLS = the bridge, with audience waldur-ood-bridge
    (Waldur exchanges the user's token for it; OnDemand's Apache accepts
    nothing else on the bridge's path);
  - an offering whose FirecREST URL is the bridge, so Waldur's existing
    FirecREST client drives it, files included;
  - its own allocations of the same Slurm accounts, and offering users.
"""

import os

from waldur_core.configuration import config
from waldur_core.core.models import User
from waldur_core.structure.models import Customer, Project
from waldur_mastermind.marketplace import models as m
from waldur_mastermind.marketplace.enums import (
    SITE_AGENT_OFFERING,
    OfferingUserStates,
    ResourceStates,
)

BRIDGE_URL = f"http://localhost:{os.environ.get('OOD_PORT', '8090')}/pun/sys/waldur-bridge"
config.FIRECREST_ALLOWED_API_URLS = f"{BRIDGE_URL}|waldur-ood-bridge"

centre = Customer.objects.get(name="HPC Centre")
category = m.Category.objects.get(title="HPC")
offering, _ = m.Offering.objects.update_or_create(
    customer=centre,
    name="Cluster via Open OnDemand",
    defaults={
        "type": SITE_AGENT_OFFERING,
        "category": category,
        "state": m.Offering.States.ACTIVE,
        "shared": True,
        "description": "The same SLURM cluster, reached through the site's OnDemand portal.",
    },
)
offering.plugin_options = {
    **(offering.plugin_options or {}),
    "firecrest_api_url": BRIDGE_URL,
    # The OnDemand cluster id (clusters.d/hpc-demo.yml).
    "firecrest_system_name": "hpc-demo",
}
offering.save(update_fields=["plugin_options"])
plan, _ = m.Plan.objects.get_or_create(offering=offering, name="Default")

qos_normal, _ = m.SlurmOfferingQoS.objects.get_or_create(
    offering=offering, name="normal", defaults={"description": "Default"}
)
for name, fields in {
    "debug": {"max_time": 30, "default_time": 10, "max_nodes": 2},
    "batch": {"max_time": 2880, "default_time": 60, "max_nodes": 16},
}.items():
    partition, _ = m.OfferingPartition.objects.update_or_create(
        offering=offering, partition_name=name, defaults=fields
    )
    m.SlurmPartitionQoS.objects.update_or_create(
        partition=partition, qos=qos_normal, defaults={"is_default": True}
    )

for name in ("alice", "bob"):
    m.OfferingUser.objects.update_or_create(
        offering=offering,
        user=User.objects.get(username=name),
        defaults={"username": name, "state": OfferingUserStates.OK},
    )
for project_name, account in (("Climate", "alloc_climate"), ("Genomics", "alloc_genomics")):
    project = Project.objects.get(name=project_name)
    m.Resource.objects.update_or_create(
        offering=offering,
        backend_id=account,
        defaults={
            "project": project,
            "plan": plan,
            "name": f"{project_name} on OnDemand",
            "state": ResourceStates.OK,
        },
    )
print(f"offering 'Cluster via Open OnDemand' -> {BRIDGE_URL}")
