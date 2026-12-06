#!/usr/bin/env python3
import hashlib
import json
import runpy
import tempfile
import unittest
from pathlib import Path


verify = runpy.run_path(Path(__file__).with_name("verify-release-candidate.py"))["verify"]


class ReleaseCandidateTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.bundle = Path(directory.name)
        self.image = "ghcr.io/cursus-io/cursus@sha256:" + "d" * 64
        self.manifest = {
            "schema": 1,
            "broker": self.image,
            "revisions": {component: "a" * 40 for component in ("core", "go", "java", "python")},
        }
        self.rendered_image = self.image
        self.oci_revision = "a" * 40
        for component, name in (("chart", "chart.tgz"), ("java", "sdk.jar"), ("python", "sdk.whl")):
            content = component.encode()
            (self.bundle / name).write_bytes(content)
            self.manifest[component] = {"file": name, "sha256": hashlib.sha256(content).hexdigest()}

    def run_command(self, *args):
        if args[:2] == ("docker", "pull"):
            self.assertEqual(args[2], self.image)
            return ""
        if args[:3] == ("docker", "image", "inspect"):
            return json.dumps([{
                "RepoDigests": [self.image],
                "Config": {"Labels": {"org.opencontainers.image.revision": self.oci_revision}},
            }])
        self.assertEqual(args[:2], ("helm", "template"))
        self.assertIn("image.digest=sha256:" + "d" * 64, args)
        return f'  image: "{self.image}"\n  image: "{self.rendered_image}"\n'

    def test_verifies_exact_inputs(self):
        result = verify(self.bundle, self.manifest, self.run_command)
        self.assertEqual(result["broker"], self.image)
        self.assertEqual(result["artifacts"]["java"], self.manifest["java"])

    def test_rejects_mutable_image_or_modified_artifact(self):
        self.manifest["broker"] = "ghcr.io/cursus-io/cursus:latest"
        with self.assertRaisesRegex(ValueError, "pinned by digest"):
            verify(self.bundle, self.manifest, self.run_command)
        self.manifest["broker"] = self.image
        (self.bundle / "sdk.jar").write_bytes(b"changed")
        with self.assertRaisesRegex(ValueError, "checksum mismatch"):
            verify(self.bundle, self.manifest, self.run_command)

    def test_rejects_different_oci_revision_or_rendered_image(self):
        self.oci_revision = "b" * 40
        with self.assertRaisesRegex(ValueError, "image revision"):
            verify(self.bundle, self.manifest, self.run_command)
        self.oci_revision = "a" * 40
        self.rendered_image = "ghcr.io/cursus-io/cursus:latest"
        with self.assertRaisesRegex(ValueError, "exact broker digest"):
            verify(self.bundle, self.manifest, self.run_command)

    def test_rejects_path_outside_the_bundle(self):
        self.manifest["java"]["file"] = "../sdk.jar"
        with self.assertRaisesRegex(ValueError, "bundle file name"):
            verify(self.bundle, self.manifest, self.run_command)


if __name__ == "__main__":
    unittest.main()
