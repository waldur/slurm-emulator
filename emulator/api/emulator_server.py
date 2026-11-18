"""REST API server for waldur-site-agent integration."""

import asyncio
import os
import weakref
from datetime import datetime
from typing import Optional

from fastapi import FastAPI, HTTPException, Request
from pydantic import BaseModel, ConfigDict

from emulator import __version__
from emulator.api.slurmrestd.auth import DEFAULT_JWT_KEY, encode_jwt_hs256
from emulator.core import faults
from emulator.core.database import SlurmDatabase
from emulator.core.time_engine import TimeEngine
from emulator.core.usage_simulator import UsageSimulator
from emulator.periodic_limits.calculator import PeriodicLimitsCalculator
from emulator.periodic_limits.qos_manager import QoSManager
from emulator.scenarios.scenario_registry import ScenarioRegistry


def apply_settings_to_account(
    server: "EmulatorServer",
    resource_id: str,
    *,
    fairshare: Optional[int] = None,
    grp_tres_mins: Optional[dict[str, int]] = None,
    max_tres_mins: Optional[dict[str, int]] = None,
    grp_tres: Optional[dict[str, int]] = None,
    reset_raw_usage: bool = False,
    billing_weights: Optional[dict[str, float]] = None,
):
    """Apply periodic settings to an account, creating it if needed.

    Shared by the JSON API (``POST /api/apply-periodic-settings``) and the web
    UI so the mutation logic lives in exactly one place.
    """
    if not server.database.get_account(resource_id):
        server.database.add_account(resource_id, f"Account {resource_id}", "emulator")

    account_obj = server.database.get_account(resource_id)

    if fairshare is not None:
        account_obj.fairshare = fairshare
    if grp_tres_mins:
        for tres_type, value in grp_tres_mins.items():
            account_obj.limits[f"GrpTRESMins:{tres_type}"] = value
    if max_tres_mins:
        for tres_type, value in max_tres_mins.items():
            account_obj.limits[f"MaxTRESMins:{tres_type}"] = value
    if grp_tres:
        for tres_type, value in grp_tres.items():
            account_obj.limits[f"GrpTRES:{tres_type}"] = value
    if reset_raw_usage:
        server.database.reset_raw_usage(resource_id)
    if billing_weights:
        server.usage_simulator.billing_weights.update(billing_weights)

    server.database.save_state()
    return account_obj


# Pydantic models for API requests/responses
class PeriodicSettingsRequest(BaseModel):
    resource_id: str
    fairshare: Optional[int] = None
    grp_tres_mins: Optional[dict[str, int]] = None
    max_tres_mins: Optional[dict[str, int]] = None
    grp_tres: Optional[dict[str, int]] = None
    qos_threshold: Optional[dict[str, float]] = None
    qos_default: Optional[str] = "normal"
    qos_slowdown: Optional[str] = "slowdown"
    billing_weights: Optional[dict[str, float]] = None
    reset_raw_usage: Optional[bool] = False
    cluster: Optional[str] = "default"


class ResourceActionRequest(BaseModel):
    resource_id: str
    action: str
    qos: Optional[str] = None
    reason: Optional[str] = None
    cluster: Optional[str] = "default"


class UsageReportRequest(BaseModel):
    resource_id: str
    usage: dict[str, float]
    billing_period: str
    date: str
    users: Optional[dict[str, dict[str, float]]] = None
    raw_tres_usage: Optional[dict[str, int]] = None
    cluster: Optional[str] = "default"
    # Partition the usage ran in — selects the per-partition node power
    # (SLURM_EMULATOR_PARTITION_POWER_W) when no explicit ``energy`` is given.
    partition: Optional[str] = None


class ClusterCreateRequest(BaseModel):
    name: str
    control_host: str = "localhost"
    control_port: int = 6817
    classification: str = ""


class TokenRequest(BaseModel):
    username: str = "root"
    lifespan: int = 1800


class TimeSetRequest(BaseModel):
    date: str  # ISO 8601, e.g. "2024-05-20" or "2024-05-20T00:00:00"


class AccountCreateRequest(BaseModel):
    name: str
    description: str = "Created via API"
    organization: str = "emulator"
    allocation: Optional[int] = None


class JobInjectSpec(BaseModel):
    """One finished job, as ``UsageSimulator.inject_job`` records it.

    Unknown fields are refused (422), so a misspelt ``cpu_effciency``
    cannot silently leave a job fully busy. Non-finite numbers are left to
    ``build_job_record`` (400): a 422 would echo the NaN back in a body
    JSON cannot encode.
    """

    model_config = ConfigDict(extra="forbid")

    account: str
    user: str
    elapsed_hours: float
    cpus: int = 1
    gpus: int = 0
    mem_gb: Optional[int] = None
    partition: Optional[str] = None
    # Joules; omitted = power model (emulator/core/energy.py).
    energy: Optional[int] = None
    # Stored verbatim; sacct AdminComment / slurmrestd comment.administrator.
    admin_comment: str = ""
    # ISO 8601 job end; omitted = the simulated now.
    end: Optional[str] = None
    cluster: Optional[str] = None
    # Any finished base state: COMPLETED, CANCELLED, FAILED, TIMEOUT,
    # NODE_FAIL, PREEMPTED, BOOT_FAIL, DEADLINE, OUT_OF_MEMORY.
    state: str = "COMPLETED"
    # TotalCPU: a 0..1 share of cpus x elapsed, or seconds; not both.
    # Neither = every CPU busy for the whole run.
    cpu_efficiency: Optional[float] = None
    total_cpu_seconds: Optional[float] = None


class JobInjectRequest(BaseModel):
    jobs: list[JobInjectSpec]


class EmulatorServer:
    """FastAPI server for waldur-site-agent integration."""

    def __init__(self):
        self.app = FastAPI(title="SLURM Emulator API", version=__version__)

        # Initialize emulator components
        self.time_engine = TimeEngine()
        self.database = SlurmDatabase()
        self.usage_simulator = UsageSimulator(self.time_engine, self.database)
        self.limits_calculator = PeriodicLimitsCalculator(self.database, self.time_engine)
        self.qos_manager = QoSManager(self.database, self.time_engine)
        self.scenario_registry = ScenarioRegistry()

        # Load existing state
        self.database.load_state()

        # Seed usable QoS classes on first run so accounts can be assigned QoS.
        if self.database.bootstrap_default_qos():
            self.database.save_state()

        # Every request starts from the state file, as the slurmrestd plane and
        # the CLI commands do. The file is shared with them, and every write
        # here saves the whole database back: from a snapshot taken at startup
        # that would drop whatever they wrote since. Requests run one at a time
        # from the reload through their save; one lock per event loop, as an
        # asyncio.Lock binds to the first loop it has to wait in.
        request_locks: weakref.WeakKeyDictionary = weakref.WeakKeyDictionary()

        @self.app.middleware("http")
        async def fresh_state_per_request(request: Request, call_next):
            loop = asyncio.get_running_loop()
            lock = request_locks.get(loop)
            if lock is None:
                lock = request_locks[loop] = asyncio.Lock()
            async with lock:
                self.database.load_state()
                self.time_engine.reload_state()
                return await call_next(request)

        # Setup routes
        self._setup_routes()

        # Mount the web dashboard. Imported lazily to break the circular import
        # (the UI package imports helpers from this module).
        from emulator.api.ui import mount_ui  # noqa: PLC0415

        mount_ui(self.app, self)

    def _setup_routes(self):
        """Setup API routes."""

        @self.app.get("/")
        async def root():
            return {
                "message": "SLURM Emulator API",
                "version": __version__,
                "current_time": self.time_engine.get_current_time(),
                "current_period": self.time_engine.get_current_quarter(),
            }

        @self.app.post("/api/apply-periodic-settings")
        async def apply_periodic_settings(request: PeriodicSettingsRequest):
            """Apply periodic settings to account (from Waldur Mastermind)."""
            try:
                resource_id = request.resource_id

                apply_settings_to_account(
                    self,
                    resource_id,
                    fairshare=request.fairshare,
                    grp_tres_mins=request.grp_tres_mins,
                    max_tres_mins=request.max_tres_mins,
                    grp_tres=request.grp_tres,
                    reset_raw_usage=bool(request.reset_raw_usage),
                    billing_weights=request.billing_weights,
                )

                print(f"🔧 Applied periodic settings to {resource_id}")
                if request.fairshare:
                    print(f"   ⚖️  Fairshare: {request.fairshare}")
                if request.grp_tres_mins:
                    print(f"   🚫 GrpTRESMins: {request.grp_tres_mins}")
                if request.max_tres_mins:
                    print(f"   ⏱️  MaxTRESMins: {request.max_tres_mins}")
                if request.grp_tres:
                    print(f"   🔗 GrpTRES: {request.grp_tres}")
                if request.reset_raw_usage:
                    print("   🔄 Raw usage reset")

                return {
                    "status": "success",
                    "resource_id": resource_id,
                    "message": "Periodic settings applied successfully",
                    "timestamp": self.time_engine.get_current_time(),
                }

            except Exception as e:
                print(f"❌ Error applying periodic settings: {e}")
                raise HTTPException(status_code=500, detail=str(e)) from e

        @self.app.post("/api/downscale-resource")
        async def downscale_resource(request: ResourceActionRequest):
            """Downscale resource (QoS slowdown)."""
            try:
                resource_id = request.resource_id
                cluster = request.cluster

                if request.action == "set_qos" and request.qos:
                    success = self.qos_manager.set_account_qos(
                        resource_id, request.qos, cluster=cluster
                    )

                    if success:
                        print(f"🔴 Downscaled {resource_id}: QoS → {request.qos}")
                        if request.reason:
                            print(f"   Reason: {request.reason}")

                        return {
                            "status": "success",
                            "resource_id": resource_id,
                            "action": request.action,
                            "qos": request.qos,
                            "message": f"QoS set to {request.qos}",
                            "timestamp": self.time_engine.get_current_time(),
                        }
                    self._raise_qos_error("Failed to set QoS")
                self._raise_qos_error("Invalid action or missing QoS")

            except Exception as e:
                print(f"❌ Error downscaling resource: {e}")
                raise HTTPException(status_code=500, detail=str(e)) from e

        @self.app.post("/api/restore-resource")
        async def restore_resource(request: ResourceActionRequest):
            """Restore resource (QoS normal)."""
            try:
                resource_id = request.resource_id
                cluster = request.cluster

                success = self.qos_manager.restore_qos_for_new_period(resource_id, cluster=cluster)

                if success:
                    print(f"✅ Restored {resource_id}: QoS → normal")

                    return {
                        "status": "success",
                        "resource_id": resource_id,
                        "action": "restore_qos",
                        "qos": "normal",
                        "message": "QoS restored to normal",
                        "timestamp": self.time_engine.get_current_time(),
                    }
                self._raise_qos_error("Failed to restore QoS")

            except Exception as e:
                print(f"❌ Error restoring resource: {e}")
                raise HTTPException(status_code=500, detail=str(e)) from e

        @self.app.post("/api/submit-report")
        async def submit_report(request: UsageReportRequest):
            """Submit usage report (from site agent to Waldur)."""
            try:
                resource_id = request.resource_id
                cluster = request.cluster

                # Parse billing period
                billing_period = request.billing_period
                period = self._parse_billing_period(billing_period)

                when = datetime.fromisoformat(request.date.replace("Z", "+00:00"))
                partition = request.partition

                def inject(user: str, tres_usage: dict[str, float]) -> None:
                    # One usage record per user and report: every TRES key
                    # is converted to node-hours (billing 1:1, the rest via
                    # billing_weights) and summed. ``energy`` (joules) is not a
                    # billing input — it seeds the record's ``energy`` TRES
                    # exactly; when absent the power model fills it in.
                    usage = dict(tres_usage)
                    energy = usage.pop("energy", None)
                    node_hours = 0.0
                    for tres_type, usage_value in usage.items():
                        if tres_type == "billing":
                            node_hours += usage_value
                        else:
                            weight = self.usage_simulator.billing_weights.get(tres_type, 1.0)
                            node_hours += usage_value * weight
                    self.usage_simulator.inject_usage(
                        resource_id,
                        user,
                        node_hours,
                        when,
                        cluster=cluster,
                        partition=partition,
                        energy_joules=None if energy is None else int(energy),
                    )

                # Inject usage for each user
                if request.users:
                    for user, user_usage in request.users.items():
                        inject(user, user_usage)
                else:
                    # Use aggregate usage data
                    inject("aggregate_user", request.usage)

                print(f"📊 Received usage report for {resource_id}")
                print(f"   Period: {billing_period}")
                print(f"   Usage: {request.usage}")

                # Check thresholds after usage update
                threshold_status = self.limits_calculator.check_usage_thresholds(
                    resource_id, cluster=cluster
                )

                if (
                    threshold_status["recommended_action"]
                    and threshold_status["recommended_action"] != "set_qos_normal"
                ):
                    print(f"   ⚠️  Threshold check: {threshold_status['threshold_status']}")

                return {
                    "status": "success",
                    "resource_id": resource_id,
                    "message": "Usage report submitted successfully",
                    "threshold_status": threshold_status,
                    "timestamp": self.time_engine.get_current_time(),
                }

            except Exception as e:
                print(f"❌ Error submitting report: {e}")
                raise HTTPException(status_code=500, detail=str(e)) from e

        @self.app.get("/api/status")
        async def get_status(cluster: Optional[str] = None):
            """Get emulator status."""
            cl = cluster or self.database.current_cluster
            accounts = self.database.list_accounts()
            account_status = {}

            for account in accounts:
                if account.name == "root":
                    continue

                usage = self.database.get_total_usage(
                    account.name, self.time_engine.get_current_quarter(), cluster=cl
                )

                account_status[account.name] = {
                    "allocation": account.allocation,
                    "usage": usage,
                    "qos": account.qos,
                    "fairshare": account.fairshare,
                    "limits": account.limits,
                }

            return {
                "status": "running",
                "cluster": cl,
                "current_time": self.time_engine.get_current_time(),
                "current_period": self.time_engine.get_current_quarter(),
                "accounts": account_status,
            }

        @self.app.get("/api/clusters")
        async def list_clusters():
            """List all clusters."""
            clusters = self.database.list_clusters()
            return {
                "clusters": [
                    {
                        "name": c.name,
                        "control_host": c.control_host,
                        "control_port": c.control_port,
                        "classification": c.classification.value,
                        "rpc_version": c.rpc_version,
                        "id": c.id,
                    }
                    for c in clusters
                ]
            }

        @self.app.post("/api/clusters")
        async def create_cluster(request: ClusterCreateRequest):
            """Create a new cluster."""
            if self.database.get_cluster(request.name):
                raise HTTPException(
                    status_code=400, detail=f"Cluster '{request.name}' already exists"
                )
            self.database.add_cluster(
                request.name, request.control_host, request.control_port, request.classification
            )
            self.database.save_state()
            return {"status": "success", "cluster": request.name}

        @self.app.post("/api/token")
        async def issue_token(request: TokenRequest):
            """Mint a JWT for the slurmrestd emulator (scontrol token stand-in).

            Signed with SLURM_EMULATOR_JWT_KEY when set, else the shared
            dev key — either way the 6820 app accepts the result.
            """
            key = os.environ.get("SLURM_EMULATOR_JWT_KEY", DEFAULT_JWT_KEY)
            token = encode_jwt_hs256(request.username, request.lifespan, key)
            # Second key mirrors `scontrol token` stdout format.
            return {"token": token, "SLURM_JWT": f"SLURM_JWT={token}"}

        @self.app.post("/api/time/advance")
        async def advance_time(days: int = 0, months: int = 0, quarters: int = 0):
            """Advance emulator time."""
            old_time = self.time_engine.get_current_time()
            old_period = self.time_engine.get_current_quarter()

            self.time_engine.advance_time(days=days, months=months, quarters=quarters)

            new_time = self.time_engine.get_current_time()
            new_period = self.time_engine.get_current_quarter()

            print(f"⏭️  Time advanced: {old_time} → {new_time}")
            if old_period != new_period:
                print(f"📅 Period transition: {old_period} → {new_period}")

            return {
                "status": "success",
                "old_time": old_time,
                "new_time": new_time,
                "old_period": old_period,
                "new_period": new_period,
            }

        @self.app.post("/api/time/set")
        async def set_time(request: TimeSetRequest):
            """Jump emulator time to a specific date (ISO 8601)."""
            try:
                target = datetime.fromisoformat(request.date)
            except ValueError as e:
                raise HTTPException(status_code=400, detail=f"Invalid date: {e}") from e

            old_period = self.time_engine.get_current_quarter()
            self.time_engine.set_time(target)
            return {
                "status": "success",
                "new_time": self.time_engine.get_current_time(),
                "old_period": old_period,
                "new_period": self.time_engine.get_current_quarter(),
            }

        @self.app.post("/api/accounts")
        async def create_account(request: AccountCreateRequest):
            """Create an account (sacctmgr add account stand-in)."""
            if self.database.get_account(request.name):
                raise HTTPException(
                    status_code=400, detail=f"Account '{request.name}' already exists"
                )
            self.database.add_account(request.name, request.description, request.organization)
            if request.allocation is not None:
                self.database.get_account(request.name).allocation = request.allocation
            self.database.save_state()
            return {"status": "success", "account": request.name}

        @self.app.get("/api/faults")
        async def list_faults() -> list[faults.Fault]:
            """The faults still to hit a command; empty when none is left."""
            return faults.list_faults()

        @self.app.post("/api/faults")
        async def set_fault(fault: faults.Fault) -> list[faults.Fault]:
            """Set a fault, in place of any for the same command and verb."""
            faults.set_fault(fault)
            return faults.list_faults()

        @self.app.delete("/api/faults")
        async def clear_faults(
            command: Optional[str] = None, verb: Optional[str] = None
        ) -> list[faults.Fault]:
            """Clear every fault, those of one command, or the one for its verb."""
            if verb and not command:
                raise HTTPException(status_code=400, detail="verb needs a command")
            faults.clear_faults(command, verb)
            return faults.list_faults()

        @self.app.post("/api/inject-jobs")
        async def inject_jobs(request: JobInjectRequest):
            """Record finished jobs, one sacct row each (accounting stand-in).

            Each entry becomes one job with its own id, ``AllocTRES``
            ``cpu=<cpus>[,gres/gpu=<gpus>]``, ``Elapsed`` and
            ``AdminComment`` — what a real cluster's accounting holds after
            the job ran and an epilog annotated it.
            """
            try:
                job_ids = self.usage_simulator.inject_jobs(
                    [spec.model_dump(exclude_none=True) for spec in request.jobs]
                )
            except (TypeError, ValueError, OverflowError) as e:
                raise HTTPException(status_code=400, detail=str(e)) from e
            return {"status": "success", "job_ids": job_ids}

    def _parse_billing_period(self, billing_period: str) -> str:
        """Parse billing period string to quarter format."""
        # Handle various formats: "2024-01", "2024-01-01", etc.
        if len(billing_period) == 7:  # "2024-01"
            year, month = billing_period.split("-")
            quarter = (int(month) - 1) // 3 + 1
            return f"{year}-Q{quarter}"
        if len(billing_period) >= 10:  # "2024-01-01T..."
            date_part = billing_period[:10]
            year, month, _ = date_part.split("-")
            quarter = (int(month) - 1) // 3 + 1
            return f"{year}-Q{quarter}"
        return billing_period

    def _raise_qos_error(self, message: str) -> None:
        """Raise QoS-related HTTP exception."""
        raise HTTPException(status_code=400, detail=message)


def create_app() -> FastAPI:
    """Create FastAPI application."""
    server = EmulatorServer()
    return server.app


# For running with uvicorn
app = create_app()


if __name__ == "__main__":
    import uvicorn

    uvicorn.run("emulator_server:app", host="0.0.0.0", port=8080, reload=True)
