#!/usr/bin/env python3
"""Black-box config replacement checks against a real daemon without an ExecReload hook."""

import argparse
import copy
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import sys
import tempfile
import time
import unittest

BINARY = None


class ConfigReloadTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory(prefix="keepafloatd-config-reload-")
        self.root = Path(self.directory.name)
        self.path = self.root / "config.yaml"
        self.marker = self.root / "health"
        ports = []
        listeners = []
        for _ in range(2):
            listener = socket.socket()
            listener.bind(("127.0.0.1", 0))
            listeners.append(listener)
            ports.append(listener.getsockname()[1])
        self.config = {
            "node_id": 1,
            "raft_listen": f"127.0.0.1:{ports[0]}",
            "client_submit_listen": f"127.0.0.1:{ports[1]}",
            "peers": [{
                "id": 1,
                "raft_address": f"127.0.0.1:{ports[0]}",
                "client_submit_address": f"127.0.0.1:{ports[1]}",
            }],
            "vips": [{"address": "192.0.2.100", "interface": "lo"}],
            "health": {
                "command": self.command("old"),
                "interval_ms": 100,
                "timeout_ms": 100,
                "stale_secs": 1,
            },
            "cluster_secret": "config-reload-fixture-secret-0123456789",
            "submit_timeout_ms": 100,
            "dry_run": True,
        }
        self.write(self.config)
        self.log = (self.root / "daemon.log").open("w")
        for listener in listeners:
            listener.close()
        self.notify = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
        notify_path = self.root / "notify"
        self.notify.bind(str(notify_path))
        self.notify.setblocking(False)
        environment = dict(os.environ, NOTIFY_SOCKET=str(notify_path), RUST_LOG="keepafloatd=info,openraft=warn")
        self.process = subprocess.Popen(
            [str(BINARY), "--config", str(self.path)],
            stdout=self.log, stderr=subprocess.STDOUT, env=environment,
        )
        self.addCleanup(self.directory.cleanup)
        self.addCleanup(self.stop)
        self.wait_for(lambda: "old\n" in self.events(), "initial health command did not run")

    def command(self, label):
        return ["/bin/sh", "-c", 'printf "%s\\n" "$1" >> "$2"', "health", label, str(self.marker)]

    def events(self):
        return self.marker.read_text() if self.marker.exists() else ""

    def write(self, config):
        self.path.write_text(json.dumps(config) + "\n")
        self.path.chmod(0o600)

    def wait_for(self, predicate, message, seconds=3.5):
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline:
            if predicate():
                return
            if self.process.poll() is not None:
                self.fail(f"daemon exited with {self.process.returncode}: {self.logs()}")
            time.sleep(0.02)
        self.fail(f"{message}: {self.logs()}")

    def logs(self):
        return (self.root / "daemon.log").read_text()[-3000:]

    def stop(self):
        if self.process.poll() is None:
            self.process.send_signal(signal.SIGTERM)
            try:
                self.process.wait(timeout=3)
            except subprocess.TimeoutExpired:
                self.process.kill()
                self.process.wait(timeout=1)
        self.log.close()
        self.notify.close()

    def test_health_command_changes_without_reload_support(self):
        changed = copy.deepcopy(self.config)
        changed["health"]["command"] = self.command("new")
        self.write(changed)
        self.wait_for(lambda: "new\n" in self.events(), "changed health command never became effective")
        self.assertIsNone(self.process.poll())

    def test_invalid_input_is_rejected_and_corrected_input_is_retried(self):
        self.path.write_text('{"health": [')
        self.wait_for(lambda: 'state="rejected"' in self.logs(), "invalid input was not reported")
        self.assertIn("old\n", self.events())
        changed = copy.deepcopy(self.config)
        changed["health"]["command"] = self.command("corrected")
        self.write(changed)
        self.wait_for(lambda: "corrected\n" in self.events(), "corrected input was not applied")

    def test_shared_policy_change_is_rejected_before_a_local_correction(self):
        shared = copy.deepcopy(self.config)
        shared["health"]["interval_ms"] = 110
        shared["health"]["command"] = self.command("unsafe")
        self.write(shared)
        self.wait_for(lambda: 'state="rejected"' in self.logs(), "shared change was not reported")
        self.assertNotIn("unsafe\n", self.events())
        local = copy.deepcopy(self.config)
        local["health"]["command"] = self.command("safe")
        self.write(local)
        self.wait_for(lambda: "safe\n" in self.events(), "safe correction was not applied")
        self.assertNotIn("unsafe\n", self.events())

    def test_secret_rotation_is_rejected_without_logging_the_key(self):
        shared = copy.deepcopy(self.config)
        secret = "must-not-appear-in-logs-0123456789abcdef"
        shared["cluster_secret"] = secret
        shared["health"]["command"] = self.command("unsafe")
        self.write(shared)
        self.wait_for(lambda: 'state="rejected"' in self.logs(), "secret change was not reported")
        self.assertNotIn(secret, self.logs())
        self.assertNotIn("unsafe\n", self.events())

    def test_sigterm_during_pending_update_does_not_start_a_replacement(self):
        changed = copy.deepcopy(self.config)
        changed["health"]["command"] = self.command("new")
        self.write(changed)
        self.wait_for(lambda: 'state="pending"' in self.logs(), "local change was not pending")
        self.process.send_signal(signal.SIGTERM)
        self.process.wait(timeout=3)
        self.assertEqual(self.process.returncode, 0)
        self.assertNotIn("new\n", self.events())

    def test_sighup_preserves_the_supervised_restart_exit(self):
        self.process.send_signal(signal.SIGHUP)
        self.process.wait(timeout=3)
        self.assertEqual(self.process.returncode, 1)

    def test_internal_reconfiguration_does_not_report_process_stopping(self):
        changed = copy.deepcopy(self.config)
        changed["health"]["command"] = self.command("new")
        self.write(changed)
        self.wait_for(lambda: "new\n" in self.events(), "changed health command never became effective")
        messages = []
        while True:
            try:
                messages.append(self.notify.recv(4096).decode())
            except BlockingIOError:
                break
        self.assertTrue(messages, "fixture did not receive daemon notifications")
        self.assertFalse(any("STOPPING=1" in message for message in messages), messages)

    def test_cleanup_only_does_not_start_health_or_a_runtime(self):
        self.stop()
        self.marker.unlink()
        result = subprocess.run(
            [str(BINARY), "--config", str(self.path), "--cleanup-only"],
            capture_output=True, text=True, timeout=3,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertFalse(self.marker.exists())

    def test_internal_reconfiguration_revokes_admission_before_cleanup(self):
        while True:
            try:
                self.notify.recv(4096)
            except BlockingIOError:
                break
        changed = copy.deepcopy(self.config)
        changed["health"]["command"] = self.command("new")
        self.write(changed)
        self.wait_for(lambda: "new\n" in self.events(), "changed health command never became effective")
        messages = []
        while True:
            try:
                messages.append(self.notify.recv(4096).decode())
            except BlockingIOError:
                break
        self.assertTrue(messages)
        self.assertEqual(messages[0], "STATUS=awaiting admission")


    def test_failed_status_withdrawal_cleans_up_without_starting_replacement(self):
        self.notify.close()
        changed = copy.deepcopy(self.config)
        changed["health"]["command"] = self.command("new")
        self.write(changed)
        self.process.wait(timeout=3.5)
        self.assertEqual(self.process.returncode, 1, self.logs())
        self.assertNotIn("new\n", self.events())
        self.assertIn("could not withdraw old-runtime admission status", self.logs())


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary", required=True, type=Path)
    options, remaining = parser.parse_known_args()
    BINARY = options.binary.resolve()
    unittest.main(argv=[sys.argv[0], *remaining])
