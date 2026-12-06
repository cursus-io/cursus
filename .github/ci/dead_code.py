import argparse
import json
from pathlib import Path
import re
import subprocess

GO_OS = r"aix|android|darwin|dragonfly|freebsd|illumos|ios|js|linux|netbsd|openbsd|plan9|solaris|unix|wasip1|windows"
OS_FILENAME = re.compile(rf"_({GO_OS})(?:_[a-z0-9]+)?(?:_test)?\.go$")
OS_TAG = re.compile(rf"\b({GO_OS})\b")
LINUX_TARGETS = [
    {"target": "linux", "goos": "linux", "tags": ""},
    {"target": "linux-e2e-faults", "goos": "linux", "tags": "e2e_faults"},
]
PLATFORM_TARGETS = [
    {"target": "windows", "goos": "windows", "tags": ""},
    {"target": "darwin", "goos": "darwin", "tags": ""},
]


def has_os_constraint(source):
    for raw_line in source.splitlines():
        line = raw_line.strip()
        if line.startswith("package "):
            break
        if line.startswith(("//go:build ", "// +build ")) and OS_TAG.search(line):
            return True
    return False


def changes_go_inputs(paths):
    if paths is None:
        return True
    return any(
        path.endswith(".go") or path in ("go.mod", "go.sum", "go.work", "go.work.sum")
        for path in paths
    )


def select_targets(paths, base):
    if paths is None:
        return LINUX_TARGETS + PLATFORM_TARGETS

    if not changes_go_inputs(paths):
        return []

    for path in paths:
        if not path.endswith(".go"):
            continue
        if OS_FILENAME.search(path):
            return LINUX_TARGETS + PLATFORM_TARGETS
        for revision in (base, "HEAD"):
            # Added or removed files are absent from one of the two snapshots.
            source = subprocess.run(["git", "show", f"{revision}:{path}"], capture_output=True, check=False)
            if source.returncode == 0 and has_os_constraint(source.stdout.decode("utf-8", errors="replace")):
                return LINUX_TARGETS + PLATFORM_TARGETS
    return LINUX_TARGETS


def findings(path):
    packages = json.loads(Path(path).read_text(encoding="utf-8") or "[]") or []
    return {
        (package["Path"], function["Name"]): function["Position"]
        for package in packages
        for function in package["Funcs"]
    }


def report(base_path, pr_path):
    already_unreachable = findings(base_path)
    current = findings(pr_path)
    added = sorted(current.keys() - already_unreachable.keys())
    for package, name in added:
        position = current[package, name]
        print(f"{position['File']}:{position['Line']}:{position['Col']}: newly unreachable func: {package}.{name}")
    print(f"Newly unreachable functions: {len(added)}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("base_path")
    parser.add_argument("pr_path")
    args = parser.parse_args()
    report(args.base_path, args.pr_path)


if __name__ == "__main__":
    main()
