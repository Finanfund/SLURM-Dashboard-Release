"""Exercise the real remote script with a fake sbatch; never allocate resources.

Also runnable with Linux stdlib Python alone, without installing pytest:
PYTHONPATH=src python3 tests/windows/test_submission_receipts.py
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

from slurm_dashboard.windows_host.submission import (
    SUBMISSION_SCRIPT,
    parse_submission_result,
    request_digest,
)

FAKE_SBATCH = '''#!/usr/bin/env python3
import os, pathlib, sys, time
if "--test-only" in sys.argv:
    if os.environ.get("FAKE_MODE") == "reject":
        print("sbatch: error: invalid partition", file=sys.stderr)
        sys.exit(1)
else:
    with pathlib.Path(os.environ["FAKE_CALLS"]).open("a") as stream:
        stream.write("submit\\n")
    if os.environ.get("FAKE_MODE") == "unknown":
        print("submission RPC response lost", file=sys.stderr)
        sys.exit(1)
    if os.environ.get("FAKE_MODE") == "wait":
        time.sleep(0.8)
    print("12345")
'''


class ReceiptParserTests(unittest.TestCase):
    def test_rejects_corruption_and_identity_changes(self) -> None:
        for output in (
            "{", "[]", '{"request_sha256":"different","state":"canceled"}',
            '{"request_sha256":"expected","state":"accepted","job_id":"0"}',
            '{"request_sha256":"expected","state":"rejected","job_id":"123"}',
            '{"request_sha256":"expected","state":"surprise"}',
        ):
            with self.subTest(output=output), self.assertRaises(ValueError):
                parse_submission_result(output, "expected")


@unittest.skipUnless(os.name == "posix", "the remote receipt script requires POSIX flock")
class RemoteReceiptTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        binary = self.root / "sbatch"
        binary.write_text(FAKE_SBATCH)
        binary.chmod(0o700)
        self.calls = self.root / "calls"
        self.environment = {
            **os.environ, "PATH": f"{self.root}:{os.environ['PATH']}",
            "FAKE_CALLS": str(self.calls),
        }
        self.script = SUBMISSION_SCRIPT.replace(
            'pathlib.Path("/var/tmp")', f"pathlib.Path({str(self.root)!r})",
        )
        self.command = ("sbatch", "--parsable", "--comment=profile@submit-test", "--wrap=true")
        self.digest = request_digest(self.command)
        self.receipt_path = (
            self.root / str(os.getuid()) / "test" / "control" / "submissions" / "submit-test.json"
        )

    def invoke(self, operation: str) -> dict[str, object]:
        completed = subprocess.run(
            (sys.executable, "-c", self.script), input=self.request(operation),
            text=True, capture_output=True, env=self.environment, timeout=5,
        )
        self.assertEqual(completed.returncode, 0, completed.stderr)
        value = json.loads(completed.stdout)
        parse_submission_result(completed.stdout, self.digest)
        return value

    def request(self, operation: str) -> str:
        return json.dumps({
            "operation": operation, "namespace": "test", "token": "submit-test",
            "command": self.command, "request_sha256": self.digest,
        })

    def test_lost_reply_restart_and_replay_use_one_submission(self) -> None:
        # Ignore the original response, as if SSH lost it, then use fresh
        # processes for recovery and replay rather than an in-memory cache.
        self.invoke("submit")
        self.assertEqual(self.invoke("inspect")["job_id"], "12345")
        self.assertEqual(self.invoke("submit")["job_id"], "12345")
        self.assertEqual(self.calls.read_text(), "submit\n")

    def test_cancel_before_arrival_prevents_a_late_submission(self) -> None:
        self.assertEqual(self.invoke("inspect")["state"], "missing")
        self.assertEqual(self.invoke("cancel")["state"], "canceled")
        self.assertEqual(self.invoke("submit")["state"], "canceled")
        self.assertFalse(self.calls.exists())

    def test_preflight_rejection_never_invokes_real_submit(self) -> None:
        self.environment["FAKE_MODE"] = "reject"
        value = self.invoke("submit")
        self.assertEqual(value["state"], "rejected")
        self.assertIn("invalid partition", str(value["detail"]))
        self.assertEqual(self.invoke("cancel")["state"], "rejected")
        self.assertFalse(self.calls.exists())

    def test_failed_submit_rpc_stays_unknown_and_cannot_replay(self) -> None:
        self.environment["FAKE_MODE"] = "unknown"
        self.assertEqual(self.invoke("submit")["state"], "submitting")
        self.assertEqual(self.invoke("cancel")["state"], "submitting")
        self.assertEqual(self.invoke("submit")["state"], "submitting")
        self.assertEqual(self.calls.read_text(), "submit\n")

    def test_concurrent_cancel_does_not_clear_an_inflight_submit(self) -> None:
        self.environment["FAKE_MODE"] = "wait"
        with subprocess.Popen(
            (sys.executable, "-c", self.script), stdin=subprocess.PIPE,
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=self.environment,
        ) as child:
            assert child.stdin is not None
            child.stdin.write(self.request("submit"))
            child.stdin.close()
            child.stdin = None
            deadline = time.monotonic() + 4
            while not self.calls.exists() and time.monotonic() < deadline:
                time.sleep(0.01)
            self.assertTrue(self.calls.exists())
            self.assertEqual(self.invoke("cancel")["state"], "submitting")
            stdout, stderr = child.communicate(timeout=4)
            self.assertEqual(child.returncode, 0, stderr)
            self.assertEqual(json.loads(stdout)["job_id"], "12345")
        self.assertEqual(self.calls.read_text(), "submit\n")

    def test_corrupt_or_wrong_request_receipt_fails_closed(self) -> None:
        self.invoke("submit")
        for content in ("{", '{"request_sha256":"wrong","state":"accepted"}'):
            self.receipt_path.write_text(content)
            completed = subprocess.run(
                (sys.executable, "-c", self.script), input=self.request("cancel"),
                text=True, capture_output=True, env=self.environment, timeout=5,
            )
            self.assertNotEqual(completed.returncode, 0)
        self.assertEqual(self.calls.read_text(), "submit\n")


if __name__ == "__main__":
    unittest.main()
