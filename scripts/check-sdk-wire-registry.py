#!/usr/bin/env python3
"""Check SDK Wire v2 command names and IDs against the broker registry."""

import argparse
import re
from pathlib import Path


def broker_commands(source: str) -> dict[str, int]:
    constants = source.split("CommandUnknown Command = iota", 1)[1].split(")", 1)[0]
    entries = ["CommandUnknown", *re.findall(r"^\s+(Command\w+)\s*$", constants, re.M)]
    ids = {name: index for index, name in enumerate(entries)}
    names = re.findall(r'^\s*(Command\w+):\s*"([A-Z0-9_]+)"', source, re.M)
    commands = {name: ids[symbol] for symbol, name in names}
    if len(commands) != len(ids):
        raise ValueError("incomplete broker command registry")
    return commands


def sdk_commands(root: Path, sdk: str) -> dict[str, int]:
    if sdk == "java":
        file = root / "cursus-client/src/main/java/io/cursus/client/protocol/WireProtocol.java"
        declaration = file.read_text(encoding="utf-8").split("public enum Command {", 1)[1]
        rows = re.findall(r"^\s*([A-Z][A-Z0-9_]+)\((\d+)\)", declaration.split(";", 1)[0], re.M)
    else:
        file = root / "src/cursus/protocol/wire.py"
        declaration = file.read_text(encoding="utf-8").split("class Command(IntEnum):", 1)[1]
        rows = re.findall(
            r"^\s*([A-Z][A-Z0-9_]+)\s*=\s*(\d+)", declaration.split("\n\n\n", 1)[0], re.M
        )
    return {name: int(value) for name, value in rows}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("sdk", choices=("java", "python"))
    parser.add_argument("sdk_root", type=Path)
    args = parser.parse_args()
    core = Path(__file__).resolve().parents[1]
    expected = broker_commands((core / "pkg/wire/commands.go").read_text(encoding="utf-8"))
    actual = sdk_commands(args.sdk_root, args.sdk)
    differences = [
        f"{name}: broker={expected.get(name)}, {args.sdk}={actual.get(name)}"
        for name in sorted(expected.keys() | actual.keys())
        if expected.get(name) != actual.get(name)
    ]
    if differences:
        raise SystemExit("\n".join(differences))
    print(f"{args.sdk}: {len(expected)} Wire v2 command IDs match")


if __name__ == "__main__":
    main()
