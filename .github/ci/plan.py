"""Select validation jobs from the complete Git diff for a GitHub Actions event."""

import json
import os
from pathlib import Path
import subprocess

import dead_code


DURABILITY = frozenset({
    "acknowledged-write-faults",
    "recovery-boundary-faults",
    "standalone-guest-power-loss",
    "cluster-core-e2e",
    "topic-storage-fault-e2e",
    "distributed-truncate-replica-recovery",
    "consumer-cleanup-fault-recovery",
    "consumer-cleanup-injection",
    "consumer-cleanup-contract-evidence",
    "consumer-history-recovery",
    "cooperative-broker-go",
    "raft-snapshot-restore",
    "clean-bootstrap-rolling-restart",
    "retained-bootstrap-recovery",
    "distributed-compaction-e2e",
    "consumer-history-replay-crash",
    "cluster-failure-e2e",
    "full-cluster-backup-restore",
})
CONSUMERS = frozenset({
    "cluster-core-e2e",
    "consumer-cleanup-convergence",
    "consumer-cleanup-fault-recovery",
    "consumer-cleanup-injection",
    "consumer-cleanup-contract-evidence",
    "consumer-history-recovery",
    "consumer-history-scaling",
    "consumer-history-replay-crash",
    "cluster-failure-e2e",
    "cooperative-broker-go",
})
UNIT = frozenset({"lint", "test", "supplemental-tests", "build", "command-tests"})
E2E = DURABILITY | CONSUMERS | {"e2e"}
DEPLOYMENT = frozenset({"helm", "docker-and-restricted-cluster", "cluster-chaos"})
ALL = UNIT | E2E | DEPLOYMENT
BROKER = {"lint", "test", "build", "command-tests"}


def jobs_for_path(path):
    if path.startswith(".github/ci/") and not path.startswith(".github/ci/test_"):
        return ALL | {"workflow-lint"}

    if path.startswith((".github/workflows/", ".github/actions/", ".github/ci/")) or path in {
        ".github/actionlint.yaml", ".github/actionlint.yml",
    }:
        # Broker-backed E2E always remains available through Run workflow.
        return {
            ".github/workflows/unit-tests.yml": UNIT | {"workflow-lint"},
            ".github/workflows/deployment-validation.yml": {"helm", "workflow-lint"},
        }.get(path, {"workflow-lint"})

    if path == "docs/operations/kubernetes-cluster.md":
        return {"helm"}
    if path in {"scripts/verify-release-candidate.py", "scripts/test-verify-release-candidate.py"}:
        return {"helm"}
    if path.startswith(("docs/", ".github/ISSUE_TEMPLATE/")) or path in {
        "README.md", ".github/pull_request_template.md", ".github/CONTRIBUTING.md",
        ".github/CODE_OF_CONDUCT.md", ".github/CODEOWNERS", ".github/dependabot.yml",
        ".github/cursus.png", ".github/cursus-readme.png",
    }:
        return set()

    if path.startswith("cmd/cursusctl/"):
        return {"operator-cli-tests"}
    if path.startswith("cmd/storage/") or path == "pkg/topic/storage_migration.go":
        return {"storage-cli-tests", "full-cluster-backup-restore"}
    if path.startswith(("cmd/cli/", "cmd/bench/")):
        return {"command-tests"}
    if path.startswith(("manifests/helm/", "manifests/helm-cluster/", "test/helm/")):
        return {"helm", "docker-and-restricted-cluster"}
    if path == ".github/kind-three-node.yaml":
        return {"docker-and-restricted-cluster"}
    if path in {"Dockerfile", "entrypoint.sh", ".dockerignore"}:
        return E2E | DEPLOYMENT
    if path == ".golangci.yml":
        return {"lint"}
    if path == "codecov.yml":
        return {"test"}

    if path.startswith("test/power-loss/"):
        return {"standalone-guest-power-loss"}
    if path.startswith(("test/publisher/", "test/consumer/", "test/e2e-benchmark/")):
        return {"supplemental-tests", "e2e"}
    if path.startswith("test/e2e-cluster/cooperative_"):
        return {"supplemental-tests", "cooperative-broker-go"}
    if path == "test/e2e-cluster/backup_restore_e2e_test.go":
        return {"full-cluster-backup-restore", "cluster-core-e2e"}
    if path.startswith(("test/e2e-cluster/", "test/e2e/", "test/cluster/", "test/docker-compose")):
        return E2E | {"supplemental-tests", "cluster-chaos"}

    if path.startswith(("internal/faultpoint/", "internal/e2efaults/")):
        return BROKER | DURABILITY | {"supplemental-tests", "cluster-chaos"}
    if path.startswith(("pkg/cluster/", "pkg/disk/", "pkg/topic/", "pkg/recovery/", "pkg/ackpolicy/")):
        return BROKER | DURABILITY | {"cluster-chaos", "docker-and-restricted-cluster"}
    if path.startswith(("pkg/controller/", "pkg/transaction/")):
        return BROKER | DURABILITY | CONSUMERS | {"cluster-chaos"}
    if path.startswith(("pkg/coordinator/", "pkg/stream/", "pkg/eventsource/", "pkg/aggregate/")):
        return BROKER | CONSUMERS | {
            "acknowledged-write-faults", "recovery-boundary-faults", "raft-snapshot-restore",
            "cluster-chaos",
        }
    if path.startswith("sdk/") and not path.startswith("sdk/internal/transport/"):
        return {"lint", "test"} | CONSUMERS
    if path.startswith(("pkg/observation/", "pkg/observationgrpc/")):
        return {"lint", "test", "cluster-core-e2e"}
    if path.startswith("contracts/"):
        return {"test", "cooperative-broker-go", "cluster-core-e2e"}

    # Unmapped inputs include shared Wire, broker startup, configuration,
    # generated APIs, dependencies and build tooling.
    return ALL


def changed_paths(event_name, event):
    if event_name == "pull_request":
        base = event["pull_request"]["base"]["sha"]
        head = event["pull_request"]["head"]["sha"]
        revision = f"{base}...{head}"
    elif event_name == "push":
        revision = f"{event['before']}..{event['after']}"
    else:
        raise ValueError(f"unsupported event {event_name}")

    # Disable rename detection so both the old and new paths are classified.
    result = subprocess.run(
        ["git", "diff", "--name-only", "--no-renames", "-z", revision, "--"],
        check=True, capture_output=True,
    )
    return [os.fsdecode(path) for path in result.stdout.split(b"\0") if path]


def select_jobs(event_name, event):
    if event_name in {"schedule", "workflow_dispatch"}:
        return full_validation("Full validation requested", ALL)

    # An edited PR normally changes only its title or description.
    if event_name == "pull_request" and event.get("action") == "edited" and "base" not in event.get("changes", {}):
        return set(), "PR metadata edit without a base change", []

    # Deployment validation has always run on pull requests, rather than pushes.
    excluded = DEPLOYMENT if event_name == "push" else frozenset()
    try:
        paths = changed_paths(event_name, event)
    except (KeyError, OSError, ValueError, subprocess.CalledProcessError):
        return full_validation("Git diff unavailable; full validation selected", ALL - excluded)

    by_job = {}
    for path in paths:
        for job in jobs_for_path(path) - excluded:
            by_job.setdefault(job, []).append(path)
    details = "\n".join(
        describe_selection(job, by_job[job]) for job in sorted(by_job)
    )
    return set(by_job), details or "No changed paths require these validation jobs", paths


def full_validation(reason, jobs):
    jobs = jobs | {"workflow-lint"}
    return jobs, f"{reason}\n\n" + "\n".join(f"- {job}" for job in sorted(jobs)), None


def describe_selection(job, paths):
    displayed = sorted(paths)[:5]
    remaining = len(paths) - len(displayed)
    suffix = f" and {remaining} more" if remaining else ""
    return f"- {job}: {', '.join(as_markdown_code(path) for path in displayed)}{suffix}"


def as_markdown_code(path):
    # Keep literal filenames out of Markdown syntax and workflow output keys.
    escaped = path.replace("\n", "\\n").replace("\r", "\\r").replace("`", "\\x60")
    return f"`{escaped}`"


def main():
    event = json.loads(Path(os.environ["GITHUB_EVENT_PATH"]).read_text(encoding="utf-8"))
    event_name = os.environ["GITHUB_EVENT_NAME"]
    selected, reason, paths = select_jobs(event_name, event)
    analysis_base = ""
    analysis_targets = []
    if event_name == "pull_request" and dead_code.changes_go_inputs(paths):
        # checkout uses GitHub's test merge commit. Analyze both sides of that merge.
        analysis_base = subprocess.check_output(["git", "rev-parse", "HEAD^1"], text=True).strip()
        analysis_targets = dead_code.select_targets(paths, analysis_base)
        reason += "\n- Dead code: " + ", ".join(target["target"] for target in analysis_targets)
    outputs = {
        "workflow-lint": json.dumps("workflow-lint" in selected),
        "unit": json.dumps(sorted(selected & (UNIT | {"operator-cli-tests", "storage-cli-tests"}))),
        "e2e": json.dumps(sorted(selected & E2E)),
        "deployment": json.dumps(sorted(selected & DEPLOYMENT)),
        "dead-code-base": analysis_base,
        "dead-code-targets": json.dumps(analysis_targets),
    }
    with Path(os.environ["GITHUB_OUTPUT"]).open("a", encoding="utf-8") as output:
        for key, value in outputs.items():
            print(f"{key}={value}", file=output)
    with Path(os.environ["GITHUB_STEP_SUMMARY"]).open("a", encoding="utf-8") as summary:
        print(f"## Selected validation\n\n{reason}", file=summary)


if __name__ == "__main__":
    main()
