"""sbatch, ``squeue --json`` and ``scontrol --json show`` on the login node (SSH plane).

What a portal running on the cluster (Open OnDemand's ood_core, a bridge app)
calls instead of slurmrestd: sbatch with the script from a file or stdin and
``#SBATCH`` directives (slurm://src/sbatch/opt.c#_opt_batch_script), and the
CLI's JSON dumps, which carry slurmrestd's response shapes
(slurm://src/squeue/squeue.c#OPENAPI_JOB_INFO_RESP@26.05,25.11,25.05,24.11).
"""

import json

import pytest

from emulator.api.ssh import server
from emulator.commands.dispatcher import SlurmEmulator
from emulator.core.database import SlurmDatabase

SCRIPT = """#!/bin/bash
#SBATCH --job-name=from-directive
#SBATCH -p debug
#SBATCH --time=1:30:00   # an hour and a half
#SBATCH --mem=2G

#SBATCH --ntasks-per-node=2
hostname
#SBATCH --qos=ignored-after-the-first-command
"""


@pytest.fixture
def emu(state_env, cluster_fs, monkeypatch):  # noqa: ARG001
    monkeypatch.setenv("SLURM_EMULATOR_ACCOUNTING_ENFORCE", "none")
    for user in ("alice", "bob"):
        cluster_fs(user)
    cluster_fs("alice", "directives.sh", SCRIPT)
    return SlurmEmulator()


def _job(jid):
    db = SlurmDatabase()
    db.load_state()
    return db.get_job(jid)


class TestSbatch:
    def test_directives_apply_and_the_command_line_wins(self, emu):
        out, err, code = server._sbatch(emu, "alice", ["-J", "cli-name", "directives.sh"])
        assert (err, code) == ("", 0)
        # slurm://src/sbatch/sbatch.c#"Submitted batch job %u"
        assert out.startswith("Submitted batch job ")
        job = _job(out.split()[-1])
        assert job.name == "cli-name"  # command line over #SBATCH
        assert job.partition == "debug"
        assert job.time_limit == 90
        assert job.memory_per_node == 2048
        assert job.tasks_per_node == 2
        assert job.qos == "normal"  # directive after `hostname` is not read
        assert job.script == SCRIPT

    def test_parsable_prints_the_id_only(self, emu):
        out, _, code = server._sbatch(emu, "alice", ["--parsable", "job.sh"])
        assert code == 0
        assert out.strip().isdigit()

    def test_script_from_stdin(self, emu):
        out, _, code = server._sbatch(
            emu, "bob", ["--parsable", "-o", "out-%j.txt"], stdin="#!/bin/sh\necho hi\n"
        )
        assert code == 0
        job = _job(out.strip())
        assert job.user == "bob"
        assert job.standard_output == "out-%j.txt"
        assert job.script == "#!/bin/sh\necho hi\n"

    def test_absolute_script_path_is_on_the_cluster(self, emu):
        out, _, code = server._sbatch(emu, "bob", ["--parsable", "/home/alice/job.sh"])
        assert code == 0
        assert _job(out.strip()).script.startswith("#!/bin/bash")

    def test_missing_script(self, emu):
        out, err, code = server._sbatch(emu, "alice", ["nope.sh"])
        assert (out, code) == ("", 1)
        assert err == "sbatch: error: Unable to open file nope.sh\n"

    def test_script_without_shebang_is_refused(self, emu):
        _, err, code = server._sbatch(emu, "alice", [], stdin="hostname\n")
        assert code == 1
        assert "The first\nsbatch: error: line must start with #!" in err

    def test_unknown_option(self, emu):
        _, err, code = server._sbatch(emu, "alice", ["--frobnicate", "job.sh"])
        assert code == 1
        assert err.startswith("sbatch: unrecognized option '--frobnicate'\n")

    def test_common_options_the_emulator_does_not_model_are_accepted(self, emu):
        # slurm://src/common/slurm_opt.c#common_options
        script = "#!/bin/sh\n#SBATCH --mail-type=END --mem-per-cpu=1G -w node001\nhostname\n"
        out, err, code = server._sbatch(emu, "alice", ["--parsable", "--signal=B:USR1@60"], stdin=script)
        assert (err, code) == ("", 0)
        assert out.strip().isdigit()

    def test_unambiguous_prefix_and_clustered_flags(self, emu):
        # getopt_long: --part is --partition; -HQ is -H -Q.
        out, err, code = server._sbatch(emu, "alice", ["--part=batch", "-HQ", "--parsable", "job.sh"])
        assert (err, code) == ("", 0)
        assert _job(out.strip()).partition == "batch"

    def test_ambiguous_prefix(self, emu):
        _, err, code = server._sbatch(emu, "alice", ["--no=1", "job.sh"])
        assert code == 1
        assert err.startswith("sbatch: option '--no=1' is ambiguous\n")

    def test_unclosed_quote_in_a_directive_runs_to_the_end_of_the_line(self, emu):
        script = '#!/bin/sh\n#SBATCH --job-name="unclosed\nhostname\n'
        out, err, code = server._sbatch(emu, "alice", ["--parsable"], stdin=script)
        assert (err, code) == ("", 0)

    def test_script_outside_the_cluster_filesystem_is_not_read(self, emu):
        out, err, code = server._sbatch(emu, "alice", ["../../../../../../etc/hostname"])
        assert (out, code) == ("", 1)
        assert err.startswith("sbatch: error: Unable to open file")

    def test_request_no_node_can_hold_is_refused(self, emu):
        _, err, code = server._sbatch(emu, "alice", ["-N", "999", "job.sh"])
        assert code == 1
        assert err == (
            "sbatch: error: Batch job submission failed: "
            "Requested node configuration is not available\n"
        )

    def test_script_operand_decides_whether_stdin_is_read(self):
        assert server.sbatch_script_operand(["-p", "debug", "job.sh", "arg"]) == "job.sh"
        assert server.sbatch_script_operand(["--parsable", "-J", "x"]) is None


class TestSqueueJson:
    def test_filters_and_shape(self, emu):
        mine = server._sbatch(emu, "alice", ["--parsable", "-A", "root", "job.sh"])[0].strip()
        server._sbatch(emu, "bob", ["--parsable", "job.sh"])
        out, _, code = server._run_slurm("alice", ["squeue", "--json", "--me"])
        assert code == 0
        body = json.loads(out)
        assert [j["job_id"] for j in body["jobs"]] == [int(mine)]
        job = body["jobs"][0]
        assert job["user_name"] == "alice"
        assert job["job_state"] == ["PENDING"]
        assert {"meta", "errors", "warnings", "last_backfill", "last_update"} <= set(body)

        everyone = json.loads(server._run_slurm("alice", ["squeue", "--json"])[0])
        assert len(everyone["jobs"]) == 2

    def test_finished_jobs_only_with_states(self, emu):
        jid = server._sbatch(emu, "alice", ["--parsable", "job.sh"])[0].strip()
        server._run_slurm("alice", ["scancel", jid])
        default = json.loads(server._run_slurm("alice", ["squeue", "--json"])[0])
        assert default["jobs"] == []
        every = json.loads(server._run_slurm("alice", ["squeue", "--json", "--states=all"])[0])
        assert [j["job_state"] for j in every["jobs"]] == [["CANCELLED"]]

    def test_text_output_is_unchanged(self, emu):
        server._sbatch(emu, "alice", ["job.sh"])
        out, _, _ = server._run_slurm("alice", ["squeue"])
        assert out.startswith("JOBID PARTITION NAME USER ST TIME NODES NODELIST(REASON)\n")


class TestScontrolJson:
    def test_show_job(self, emu):
        jid = server._sbatch(emu, "alice", ["--parsable", "-J", "probe", "job.sh"])[0].strip()
        out, _, code = server._run_slurm("alice", ["scontrol", "--json", "show", "job", jid])
        assert code == 0
        [job] = json.loads(out)["jobs"]
        assert (job["job_id"], job["name"]) == (int(jid), "probe")

    def test_show_partitions_and_nodes(self, emu):
        parts = json.loads(
            server._run_slurm("alice", ["scontrol", "show", "partition", "--json"])[0]
        )
        assert parts["partitions"]
        assert {"name", "nodes", "cpus"} <= set(parts["partitions"][0])
        nodes = json.loads(server._run_slurm("alice", ["scontrol", "--json", "show", "nodes"])[0])
        assert nodes["nodes"]
        assert {"name", "state", "cpus", "partitions"} <= set(nodes["nodes"][0])

    def test_unknown_job(self, emu):
        out, err, code = server._run_slurm("alice", ["scontrol", "--json", "show", "job", "999"])
        assert (out, code) == ("", 1)
        assert "Invalid job id specified" in err
