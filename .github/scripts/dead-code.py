import argparse
import json
import os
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


def platform_file(path, source):
    if OS_FILENAME.search(path):
        return True

    for raw_line in source.splitlines():
        line = raw_line.strip()
        if line.startswith("package "):
            break
        if line.startswith(("//go:build ", "// +build ")) and OS_TAG.search(line):
            return True
    return False


def select_targets(base):
    diff = subprocess.check_output(
        ["git", "diff", "--name-status", "--no-renames", "-z", base, "HEAD", "--"]
    )
    fields = iter(os.fsdecode(diff).rstrip("\0").split("\0")) if diff else iter(())
    changes = list(zip(fields, fields, strict=True))
    go_changes = [
        (status, path)
        for status, path in changes
        if path.endswith(".go") or path in ("go.mod", "go.sum", "go.work", "go.work.sum")
    ]
    if not go_changes:
        return []

    for status, path in go_changes:
        if not path.endswith(".go"):
            continue
        for revision in (base, "HEAD"):
            if (revision == base and status == "A") or (revision == "HEAD" and status == "D"):
                continue
            source = subprocess.check_output(["git", "show", f"{revision}:{path}"])
            if platform_file(path, source.decode("utf-8", errors="replace")):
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
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("targets").add_argument("base")
    report_args = commands.add_parser("report")
    report_args.add_argument("base_path")
    report_args.add_argument("pr_path")
    args = parser.parse_args()

    if args.command == "targets":
        print(json.dumps(select_targets(args.base), separators=(",", ":")))
    else:
        report(args.base_path, args.pr_path)


if __name__ == "__main__":
    main()
