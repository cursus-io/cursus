#!/usr/bin/env python3
"""Verify a local Cursus release bundle and describe the inputs for runtime tests."""

import argparse
import hashlib
import json
import re
import subprocess
import sys
from pathlib import Path


SHA256 = re.compile(r"[0-9a-f]{64}")
REVISION = re.compile(r"[0-9a-f]{40}")
IMAGE = re.compile(r"(?P<repository>[a-z0-9.-]+(?::[0-9]+)?/[a-z0-9._/-]+)@(?P<digest>sha256:[0-9a-f]{64})")


def checked_file(bundle, entry, suffix):
    name = entry["file"]
    if not isinstance(name, str) or not re.fullmatch(r"[A-Za-z0-9_.+-]+", name) or not name.endswith(suffix):
        raise ValueError(f"expected a bundle file name ending in {suffix}")
    expected = entry["sha256"]
    if not isinstance(expected, str) or not SHA256.fullmatch(expected):
        raise ValueError(f"{name} requires a lowercase SHA-256 checksum")
    path = bundle / name
    if path.is_symlink():
        raise ValueError(f"{name} must not be a symbolic link")
    with path.open("rb") as source:
        actual = hashlib.file_digest(source, "sha256").hexdigest()
    if actual != expected:
        raise ValueError(f"{name} checksum mismatch")
    return path


def command(*args):
    return subprocess.run(args, capture_output=True, check=True, text=True).stdout


def verify(bundle, manifest, run=command):
    if manifest["schema"] != 1:
        raise ValueError("unsupported release manifest schema")
    revisions = {}
    for component in ("core", "go", "java", "python"):
        revision = manifest["revisions"][component]
        if not isinstance(revision, str) or not REVISION.fullmatch(revision):
            raise ValueError(f"{component} requires a full commit SHA")
        revisions[component] = revision

    broker = manifest["broker"]
    image = IMAGE.fullmatch(broker)
    if image is None:
        raise ValueError("broker must be a registry image pinned by digest")
    chart = checked_file(bundle, manifest["chart"], ".tgz")
    java = checked_file(bundle, manifest["java"], ".jar")
    python = checked_file(bundle, manifest["python"], ".whl")

    run("docker", "pull", broker)
    inspected = json.loads(run("docker", "image", "inspect", broker))
    if len(inspected) != 1 or broker not in (inspected[0].get("RepoDigests") or []):
        raise ValueError("pulled broker image digest does not match the manifest")
    labels = inspected[0]["Config"].get("Labels") or {}
    if labels.get("org.opencontainers.image.revision") != revisions["core"]:
        raise ValueError("broker image revision does not match Core")

    rendered = run(
        "helm",
        "template",
        "cursus",
        str(chart),
        "--show-only",
        "templates/statefulset.yaml",
        "--set-string",
        f"image.repository={image['repository']}",
        "--set-string",
        f"image.digest={image['digest']}",
        "--set-string",
        f"image.revision={revisions['core']}",
        "--set",
        "cluster.internalAuthSecret=cursus-internal-auth,internalTLS.secretName=cursus-internal-tls,"
        "clientSecurity.tls.secretName=cursus-client-tls,clientSecurity.sasl.secretName=cursus-client-auth",
    )
    deployed_images = re.findall(r"""(?m)^\s+image:\s*["']?([^"'\s]+)["']?\s*$""", rendered)
    if len(deployed_images) < 2 or set(deployed_images) != {broker}:
        raise ValueError("cluster chart must use the exact broker digest for init and normal containers")

    return {
        "broker": broker,
        "revisions": revisions,
        "artifacts": {name: manifest[name] for name in ("chart", "java", "python")},
        "verified": ["artifact_checksums", "broker_oci_revision", "cluster_chart_image"],
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("manifest", type=Path)
    args = parser.parse_args()
    try:
        manifest_path = args.manifest.resolve(strict=True)
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        print(json.dumps(verify(manifest_path.parent, manifest), indent=2, sort_keys=True))
    except subprocess.CalledProcessError as exc:
        print(f"release verification: {exc.cmd[0]} failed: {exc.stderr.strip()}", file=sys.stderr)
        return 1
    except (KeyError, OSError, TypeError, ValueError) as exc:
        print(f"release verification: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
