import contextlib
import io
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

import dead_code


class DeadCodeTest(unittest.TestCase):
    def test_platform_targets_follow_changed_files(self):
        linux = dead_code.LINUX_TARGETS
        all_platforms = linux + dead_code.PLATFORM_TARGETS
        self.assertEqual(dead_code.select_targets(["docs/example.md"], "base"), [])
        self.assertEqual(dead_code.select_targets(["go.sum"], "base"), linux)
        self.assertEqual(dead_code.select_targets(["pkg/open_windows_amd64_test.go"], "base"), all_platforms)
        self.assertEqual(dead_code.select_targets(None, "base"), all_platforms)

        path = "pkg/open.go"
        for before, after, expected in (
            (b"package pkg\n", b"//go:build !linux\n\npackage pkg\n", all_platforms),
            (b"//go:build !windows\n\npackage pkg\n", b"package pkg\n", all_platforms),
            (b"//go:build e2e_faults\n\npackage pkg\n", b"package pkg\n", linux),
        ):
            with self.subTest(before=before, after=after):
                blobs = [
                    subprocess.CompletedProcess([], 0, stdout=before),
                    subprocess.CompletedProcess([], 0, stdout=after),
                ]
                with patch.object(dead_code.subprocess, "run", side_effect=blobs):
                    self.assertEqual(dead_code.select_targets([path], "base"), expected)

    def test_report_excludes_findings_already_on_base(self):
        def finding(name, line):
            return {"Name": name, "Position": {"File": "helper.go", "Line": line, "Col": 1}}

        with tempfile.TemporaryDirectory() as temporary:
            base = Path(temporary) / "base.json"
            head = Path(temporary) / "head.json"
            base.write_text(json.dumps([{"Path": "example.com/test", "Funcs": [finding("old", 4)]}]), encoding="utf-8")
            head.write_text(json.dumps([{"Path": "example.com/test", "Funcs": [
                finding("old", 7), finding("removedCaller", 10),
            ]}]), encoding="utf-8")
            output = io.StringIO()
            with contextlib.redirect_stdout(output):
                dead_code.report(base, head)
            self.assertEqual(output.getvalue().splitlines(), [
                "helper.go:10:1: newly unreachable func: example.com/test.removedCaller",
                "Newly unreachable functions: 1",
            ])


if __name__ == "__main__":
    unittest.main()
