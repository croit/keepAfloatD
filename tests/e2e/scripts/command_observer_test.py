#!/usr/bin/env python3
"""Fixture regressions for optional root-only kernel evidence (#36)."""
import errno
import importlib.util
from pathlib import Path
import tempfile
import subprocess
import json
import sys
import unittest
from unittest.mock import patch

spec = importlib.util.spec_from_file_location("observer", Path(__file__).with_name("command-observer.py"))
observer = importlib.util.module_from_spec(spec)
spec.loader.exec_module(observer)


class KernelEvidenceTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.path = Path(self.temporary.name) / "42"
        self.path.mkdir()
        self.sample = {"pid": 42, "starttime": 123}
        (self.path / "schedstat").write_text("1 2 3")
        (self.path / "wchan").write_text("rtnl_lock")
        (self.path / "stack").write_text("[<0>] rtnl_lock+0x1/0x2\n[<0>] entry_SYSCALL_64+0x1/0x2\n")
        self.stat = patch.object(observer, "stat", return_value=("ip", self.sample))
        self.stat.start()
        self.addCleanup(self.stat.stop)

    def details(self):
        return observer.details(self.path, (42, 123), kernel_stack=True)

    def test_readable_stack_and_wait_channel(self):
        result = self.details()
        self.assertEqual(result["wchan"], {"symbol": "rtnl_lock"})
        self.assertEqual(result["stack"]["frames"], ["[<0>] rtnl_lock+0x1/0x2", "[<0>] entry_SYSCALL_64+0x1/0x2"])

    def test_default_mode_does_not_read_stack(self):
        with patch.object(observer, "read", wraps=observer.read) as reader:
            result = observer.details(self.path, (42, 123))
        self.assertNotIn("stack", result)
        self.assertFalse(any(call.args[0].name == "stack" for call in reader.call_args_list))

    def test_stack_errors_remain_explicit(self):
        original = observer.read
        for number in (errno.EACCES, errno.ENOENT, errno.ESRCH):
            def reader(path, limit=4096):
                if path.name == "stack":
                    raise OSError(number, "fixture")
                return original(path, limit)
            with self.subTest(errno=number), patch.object(observer, "read", side_effect=reader):
                self.assertEqual(self.details()["stack"], {"unavailable": "read_error", "errno": number})

    def test_empty_and_oversized_stack(self):
        (self.path / "stack").write_text("")
        self.assertEqual(self.details()["stack"], {"unavailable": "empty_or_restricted"})
        (self.path / "stack").write_text("x" * 4097)
        self.assertEqual(self.details()["stack"], {"unavailable": "read_limit"})

    def test_changed_identity_discards_evidence(self):
        with patch.object(observer, "stat", side_effect=[("ip", self.sample), ("ip", {"pid": 42, "starttime": 124})]):
            self.assertEqual(self.details(), {"unavailable": "identity_changed_during_read"})

    def test_preexisting_reuse_never_reads_stack(self):
        with patch.object(observer, "stat", return_value=("ip", {"pid": 42, "starttime": 124})), patch.object(observer, "read") as reader:
            self.assertEqual(self.details(), {"unavailable": "identity_changed_during_read"})
            reader.assert_not_called()

    def test_missing_process_never_reads_stack(self):
        with patch.object(observer, "stat", return_value=None), patch.object(observer, "read") as reader:
            self.assertEqual(self.details(), {"unavailable": "identity_changed_during_read"})
            reader.assert_not_called()

    def test_cli_fixture_captures_only_slow_ip_and_preserves_default(self):
        root = Path(self.temporary.name) / "proc"
        def process(pid, parent, comm, children):
            path = root / str(pid)
            task = path / "task" / str(pid)
            task.mkdir(parents=True)
            fields = ["S"] + ["0"] * 21
            fields[1], fields[17], fields[19] = str(parent), "1", str(pid * 10)
            content = f"{pid} ({comm}) " + " ".join(fields)
            for base in (path, task):
                (base / "stat").write_text(content)
                (base / "schedstat").write_text("1 2 3")
                (base / "wchan").write_text("rtnl_lock")
                (base / "stack").write_text("[<0>] rtnl_lock+0x1/0x2\n")
            (task / "children").write_text(children)
        process(100, 0, "keepafloatd", "101 102")
        process(101, 100, "ip", "")
        process(102, 100, "sleep", "")
        command = [sys.executable, str(Path(observer.__file__)), "--duration", "0.4", "--proc-root", str(root)]
        for flags in ([], ["--kernel-stacks"]):
            result = subprocess.run(command + flags, capture_output=True, text=True, timeout=2, check=True)
            events = [json.loads(line) for line in result.stdout.splitlines()]
            captures = [item for item in events if item["event"] == "slow_ip_kernel"]
            self.assertEqual(len(captures), 1 if flags else 0)
            self.assertEqual(events[-1]["reason"], "duration")
            self.assertTrue(events[-1]["ready"])
            if flags:
                self.assertEqual(captures[0]["identity"], [101, 1010])
                self.assertGreaterEqual(captures[0]["observed_age_ms"], 150)
                self.assertIn("frames", captures[0]["details"]["stack"])
    def test_kernel_threshold_applies_once_to_ip_only(self):
        self.assertFalse(observer.kernel_capture_due(False, "ip", 0.2, False))
        self.assertFalse(observer.kernel_capture_due(True, "other", 0.2, False))
        self.assertFalse(observer.kernel_capture_due(True, "ip", 0.149, False))
        self.assertTrue(observer.kernel_capture_due(True, "ip", 0.150, False))
        self.assertFalse(observer.kernel_capture_due(True, "ip", 0.200, True))


if __name__ == "__main__":
    unittest.main()
