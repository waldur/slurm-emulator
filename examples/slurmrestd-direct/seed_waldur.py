# ruff: noqa: INP001 -- a script for `waldur shell`, not a package module
"""Seed a Waldur dev stack for the restricted HPC workspace (run via `waldur shell`).

  KC_PORT=8080 GATEWAY_PORT=8443 uv run waldur shell < seed_waldur.py

Idempotent. Creates
  - Keycloak (realm kcrealm, client "waldur") as the "keycloak" identity
    provider, matching users by preferred_username -> username;
  - SLURMRESTD_ALLOWED_API_URLS = the site gateway, with audience slurmrestd
    (Waldur exchanges the user's token for one issued for it);
  - users alice, bob (members of the allocations) and mallory (a Waldur user
    in no project, who has a cluster account outside Waldur);
  - an offering connected to the gateway only -- no FirecREST -- with
    partitions and QoS, and two allocations whose backend_id is the Slurm
    account up.sh seeded: Climate (alice, bob) -> alloc_climate, Genomics
    (alice) -> alloc_genomics;
  - offering users so the cluster username is the Keycloak login name.
"""

import os

import requests
from django.utils import timezone
from waldur_auth_social.models import IdentityProvider
from waldur_core.configuration import config
from waldur_core.core.models import User
from waldur_core.permissions.enums import PermissionEnum, RoleEnum
from waldur_core.permissions.models import Role
from waldur_core.structure.models import Customer, Project
from waldur_mastermind.marketplace import models as m
from waldur_mastermind.marketplace.enums import (
    SITE_AGENT_OFFERING,
    OfferingUserStates,
    ResourceStates,
)

KC_PORT = os.environ.get("KC_PORT", "8080")
GATEWAY_URL = f"http://localhost:{os.environ.get('GATEWAY_PORT', '8443')}"
REALM = f"http://localhost:{KC_PORT}/auth/realms/kcrealm"
CLIENT_SECRET = os.environ.get("WALDUR_CLIENT_SECRET", "waldur-poc-secret")

# --- Identity provider ------------------------------------------------------
discovery_url = f"{REALM}/.well-known/openid-configuration"
discovery = requests.get(discovery_url, timeout=10).json()
IdentityProvider.objects.update_or_create(
    provider="keycloak",
    defaults={
        "is_active": True,
        "client_id": "waldur",
        "client_secret": CLIENT_SECRET,
        "verify_ssl": False,
        "discovery_url": discovery_url,
        "userinfo_url": discovery["userinfo_endpoint"],
        "token_url": discovery["token_endpoint"],
        "auth_url": discovery["authorization_endpoint"],
        "logout_url": discovery["end_session_endpoint"],
        "issuer": discovery["issuer"],
        "jwks_url": discovery["jwks_uri"],
        "label": "HPC centre (Keycloak)",
        "user_field": "username",
        "user_claim": "preferred_username",
        "extra_scope": "",
    },
)
# "|slurmrestd": the gateway gets a token exchanged for that audience, never
# the sign-in token. An entry without an audience is ignored.
config.SLURMRESTD_ALLOWED_API_URLS = f"{GATEWAY_URL}|slurmrestd"
print(f"identity provider keycloak -> {REALM}; slurmrestd gateway {GATEWAY_URL}")

# --- People and projects ------------------------------------------------------
users = {}
for name in ("alice", "bob", "mallory"):
    user, _ = User.objects.update_or_create(
        username=name,
        defaults={
            "email": f"{name}@example.org",
            "first_name": name.capitalize(),
            "last_name": "Researcher",
            "is_active": True,
            "registration_method": "keycloak",
        },
    )
    user.set_unusable_password()
    if user.agreement_date is None:
        user.agreement_date = timezone.now()
    user.save()
    users[name] = user


def grant(scope, user, role):
    if not scope.has_user(user, role):
        scope.add_user_or_skip(user, role)


org, _ = Customer.objects.get_or_create(name="Research Institute")
centre, _ = Customer.objects.get_or_create(name="HPC Centre")
m.ServiceProvider.objects.get_or_create(customer=centre)
climate, _ = Project.objects.get_or_create(customer=org, name="Climate")
genomics, _ = Project.objects.get_or_create(customer=org, name="Genomics")
for project, members in ((climate, ("alice", "bob")), (genomics, ("alice",))):
    for name in members:
        grant(project, users[name], RoleEnum.PROJECT_MEMBER)
member_role = Role.objects.get(name=RoleEnum.PROJECT_MEMBER)
for permission in (PermissionEnum.LIST_RESOURCES, PermissionEnum.LIST_PROJECTS):
    member_role.add_permission(permission)

# --- Offering ----------------------------------------------------------------
category, _ = m.Category.objects.get_or_create(title="HPC")
offering, _ = m.Offering.objects.update_or_create(
    customer=centre,
    name="Cluster via slurmrestd",
    defaults={
        "type": SITE_AGENT_OFFERING,
        "category": category,
        "state": m.Offering.States.ACTIVE,
        "shared": True,
        "description": "SLURM cluster reached through the site's slurmrestd gateway.",
    },
)
offering.plugin_options = {
    **(offering.plugin_options or {}),
    "slurmrestd_api_url": GATEWAY_URL,
    "slurmrestd_api_version": "v0.0.45",
    "firecrest_system_name": "hpc-demo",
}
offering.save(update_fields=["plugin_options"])
plan, _ = m.Plan.objects.get_or_create(offering=offering, name="Default")

partitions = {
    "debug": {"max_time": 30, "default_time": 10, "max_nodes": 2},
    "batch": {"max_time": 2880, "default_time": 60, "max_nodes": 16},
    "gpu": {"max_time": 1440, "default_time": 60, "max_nodes": 4},
}
qos_normal, _ = m.SlurmOfferingQoS.objects.get_or_create(
    offering=offering, name="normal", defaults={"description": "Default"}
)
for name, fields in partitions.items():
    partition, _ = m.OfferingPartition.objects.update_or_create(
        offering=offering, partition_name=name, defaults=fields
    )
    m.SlurmPartitionQoS.objects.update_or_create(
        partition=partition, qos=qos_normal, defaults={"is_default": True}
    )

# --- Allocations and offering users -------------------------------------------
for name in ("alice", "bob"):
    m.OfferingUser.objects.update_or_create(
        offering=offering,
        user=users[name],
        defaults={"username": name, "state": OfferingUserStates.OK},
    )
for project, account in ((climate, "alloc_climate"), (genomics, "alloc_genomics")):
    m.Resource.objects.update_or_create(
        offering=offering,
        backend_id=account,
        defaults={
            "project": project,
            "plan": plan,
            "name": f"{project.name} allocation",
            "state": ResourceStates.OK,
        },
    )
print("offering 'Cluster via slurmrestd' with allocations alloc_climate, alloc_genomics")
