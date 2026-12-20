"""Exercise duck-test's real dispatch and exit status with deterministic curl responses."""

import os
from pathlib import Path
import re
import subprocess
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[1]


class DuckTestExitStatus(unittest.TestCase):
    def run_cli(self, first="ok", second="ok", verbose=False):
        with tempfile.TemporaryDirectory() as directory:
            curl = Path(directory) / "curl"
            curl.write_text(
                "#!/usr/bin/env python3\n"
                "import os, sys\n"
                "body = sys.argv[sys.argv.index('-d') + 1]\n"
                "mode = os.environ['SECOND' if 'current_setting' in body else 'FIRST']\n"
                "responses = {\n"
                " 'ok': ('{\"status\":\"success\",\"rows\":[{\"endpoint\":\"mock\"}]}', 200),\n"
                " 'http': ('{\"status\":\"error\",\"message\":\"fixture failure\"}', 500),\n"
                " 'api': ('{\"status\":\"error\",\"message\":\"fixture failure\"}', 200),\n"
                " 'invalid': ('not JSON', 200),\n"
                " 'missing': ('{}', 200),\n"
                "}\n"
                "text, status = responses[mode]\n"
                "print(text)\n"
                "print(status)\n"
            )
            curl.chmod(0o755)
            env = dict(os.environ, PATH=directory + os.pathsep + os.environ["PATH"],
                       FIRST=first, SECOND=second, FLOCI_DUCK_TOKEN="")
            args = ["bash", str(ROOT / "duck-test"), "http"]
            if verbose:
                args.append("--verbose")
            return subprocess.run(args, env=env, capture_output=True, text=True, timeout=15)

    def assert_summary(self, result, passed, failed):
        self.assertEqual(result.returncode, 1 if failed else 0, result.stderr)
        summary = re.search(r"PASS:\s*(\d+)\s+FAIL:\s*(\d+)\s+SKIP:\s*(\d+)", result.stderr)
        self.assertIsNotNone(summary, result.stderr)
        self.assertEqual(tuple(map(int, summary.groups())), (passed, failed, 0))

    def test_success_counts_both_response_call_styles(self):
        self.assert_summary(self.run_cli(), 2, 0)

    def test_failure_when_body_is_discarded(self):
        self.assert_summary(self.run_cli(first="http"), 1, 1)

    def test_failure_when_body_is_extracted(self):
        result = self.run_cli(second="http")
        self.assertIn("[FAIL] S3 settings applied to session", result.stderr)
        self.assert_summary(result, 1, 1)

    def test_multiple_failures_accumulate(self):
        self.assert_summary(self.run_cli(first="http", second="http"), 0, 2)

    def test_api_error_with_http_success_fails(self):
        self.assert_summary(self.run_cli(second="api"), 1, 1)

    def test_invalid_or_missing_status_reaches_failure_summary(self):
        for mode in ["invalid", "missing"]:
            with self.subTest(mode=mode):
                self.assert_summary(self.run_cli(second=mode), 1, 1)

    def test_verbose_output_keeps_correct_counts(self):
        result = self.run_cli(verbose=True)
        self.assertIn('"status": "success"', result.stderr)
        self.assert_summary(result, 2, 0)


if __name__ == "__main__":
    unittest.main()
