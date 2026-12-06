import contextlib
import json
from pathlib import Path
import re
import subprocess
import tempfile
import unittest
from unittest.mock import patch

import plan


class JobSelectionTest(unittest.TestCase):
    def test_workflow_only_has_no_broker_e2e(self):
        for name in ("gosec-analysis", "dead-code", "e2e-tests", "ci"):
            with self.subTest(name=name):
                jobs = plan.jobs_for_path(f".github/workflows/{name}.yml")
                self.assertEqual(jobs, {"workflow-lint"})
        for name in ("unit-tests", "deployment-validation"):
            with self.subTest(name=name):
                jobs = plan.jobs_for_path(f".github/workflows/{name}.yml")
                self.assertIn("workflow-lint", jobs)
                self.assertFalse(jobs & (plan.E2E | {"docker-and-restricted-cluster", "cluster-chaos"}))

    def test_cli_and_backup_surface(self):
        self.assertEqual(plan.jobs_for_path("cmd/cursusctl/main.go"), {"operator-cli-tests"})
        expected = {"storage-cli-tests", "full-cluster-backup-restore"}
        self.assertEqual(plan.jobs_for_path("cmd/storage/main.go"), expected)
        self.assertEqual(plan.jobs_for_path("pkg/topic/storage_migration.go"), expected)

    def test_release_bundle_verifier_uses_helm_validation(self):
        for path in ("scripts/verify-release-candidate.py", "scripts/test-verify-release-candidate.py"):
            self.assertEqual(plan.jobs_for_path(path), {"helm"})

    def test_storage_and_replication_keep_fault_coverage(self):
        required = {
            "acknowledged-write-faults", "recovery-boundary-faults",
            "standalone-guest-power-loss", "raft-snapshot-restore",
            "clean-bootstrap-rolling-restart", "retained-bootstrap-recovery",
            "topic-storage-fault-e2e", "cluster-failure-e2e", "full-cluster-backup-restore",
        }
        for path in ("pkg/disk/handler.go", "pkg/cluster/replication/fsm/fsm_command.go", "pkg/topic/partition.go"):
            with self.subTest(path=path):
                jobs = plan.jobs_for_path(path)
                self.assertTrue(required <= jobs)
                self.assertNotIn("e2e", jobs)

    def test_full_validation_and_unknown_inputs(self):
        for path in ("go.mod", "pkg/wire/connection.go", "unclassified.txt"):
            self.assertEqual(plan.jobs_for_path(path), plan.ALL)
        for event in ("schedule", "workflow_dispatch"):
            jobs, _, _ = plan.select_jobs(event, {})
            self.assertEqual(jobs, plan.ALL | {"workflow-lint"})
        jobs, _, _ = plan.select_jobs("push", {"before": "0" * 40, "after": "1" * 40})
        self.assertEqual(jobs, (plan.ALL - plan.DEPLOYMENT) | {"workflow-lint"})

    def test_job_inventory_matches_reusable_workflows(self):
        workflows = Path(__file__).resolve().parents[1] / "workflows"
        expected = {
            "unit-tests": plan.UNIT | {"operator-cli-tests", "storage-cli-tests"},
            "e2e-tests": plan.E2E,
            "deployment-validation": plan.DEPLOYMENT,
        }
        for workflow, jobs in expected.items():
            text = (workflows / f"{workflow}.yml").read_text(encoding="utf-8")
            section = text.split("\njobs:\n", 1)[1]
            self.assertEqual(set(re.findall(r"^  ([a-z0-9-]+):$", section, re.M)), jobs)
            for job in jobs:
                self.assertIn(f"  {job}:\n    if: contains(fromJSON(inputs.jobs), '{job}')\n", section)

    def test_git_comparison_limits_selection_to_pr_changes(self):
        def git(*args):
            return subprocess.check_output(
                ["git", "-c", "user.name=CI Test", "-c", "user.email=ci@example.invalid",
                 "-c", "commit.gpgsign=false", *args],
                text=True,
            ).strip()

        def commit():
            git("add", "--all")
            git("commit", "-qm", "test fixture")
            return git("rev-parse", "HEAD")

        with tempfile.TemporaryDirectory() as temporary, contextlib.chdir(temporary):
            git("init", "-q", "-b", "main")
            storage = Path("pkg/disk/fixture.go")
            storage.parent.mkdir(parents=True)
            storage.write_text("package disk\n", encoding="utf-8")
            common = commit()

            # Main gets a storage change that should not appear in the PR diff.
            storage.write_text("package disk\n// storage change\n", encoding="utf-8")
            base = commit()

            git("switch", "-qc", "ci", common)
            workflow = Path(".github/workflows/dead-code.yml")
            workflow.parent.mkdir(parents=True)
            workflow.write_text("name: Dead Code\n", encoding="utf-8")
            head = commit()
            event = {"pull_request": {"base": {"sha": base}, "head": {"sha": head}}}
            self.assertEqual(plan.changed_paths("pull_request", event), [workflow.as_posix()])
            self.assertEqual(plan.select_jobs("pull_request", event)[0], {"workflow-lint"})

            # Moving a storage file to docs still affects the storage boundary.
            docs = Path("docs")
            docs.mkdir()
            git("mv", str(storage), str(docs / "old-storage.md"))
            renamed = commit()
            event["pull_request"]["head"]["sha"] = renamed
            jobs, _, _ = plan.select_jobs("pull_request", event)
            self.assertTrue(plan.DURABILITY <= jobs)
            self.assertIn("workflow-lint", jobs)

            push = {"before": head, "after": renamed}
            jobs, _, _ = plan.select_jobs("push", push)
            self.assertTrue(plan.DURABILITY <= jobs)
            self.assertNotIn("workflow-lint", jobs)
            self.assertFalse(jobs & plan.DEPLOYMENT)

    def test_pr_base_change_runs_plan(self):
        with patch.object(plan, "changed_paths", return_value=["pkg/disk/handler.go"]):
            event = {"action": "edited", "changes": {"base": {}}}
            self.assertTrue(plan.DURABILITY <= plan.select_jobs("pull_request", event)[0])
            self.assertEqual(plan.select_jobs("pull_request", {"action": "edited"})[0], set())

    def test_dead_code_reuses_shared_diff(self):
        for event_name, paths, expected_targets in (
            ("pull_request", ["docs/example.md"], []),
            ("pull_request", ["go.mod"], ["linux", "linux-e2e-faults"]),
            ("push", ["go.mod"], []),
        ):
            with self.subTest(event=event_name, paths=paths), tempfile.TemporaryDirectory() as temporary:
                directory = Path(temporary)
                event_path = directory / "event.json"
                event_path.write_text("{}", encoding="utf-8")
                output_path = directory / "output.txt"
                env = {
                    "GITHUB_EVENT_NAME": event_name,
                    "GITHUB_EVENT_PATH": str(event_path),
                    "GITHUB_OUTPUT": str(output_path),
                    "GITHUB_STEP_SUMMARY": str(directory / "summary.md"),
                }
                with (
                    patch.object(plan.os, "environ", env),
                    patch.object(plan, "changed_paths", return_value=paths) as diff,
                    patch.object(plan.subprocess, "check_output", return_value="base\n") as base,
                ):
                    plan.main()
                diff.assert_called_once_with(event_name, {})
                outputs = dict(
                    line.split("=", 1) for line in output_path.read_text(encoding="utf-8").splitlines()
                )
                targets = json.loads(outputs["dead-code-targets"])
                self.assertEqual([target["target"] for target in targets], expected_targets)
                if expected_targets:
                    base.assert_called_once_with(["git", "rev-parse", "HEAD^1"], text=True)
                    self.assertEqual(outputs["dead-code-base"], "base")
                else:
                    base.assert_not_called()
                    self.assertEqual(outputs["dead-code-base"], "")


if __name__ == "__main__":
    unittest.main()
