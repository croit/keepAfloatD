#!/usr/bin/env python3
"""Final journal audit must include failures during campaign teardown."""
import importlib.util
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch, Mock

spec = importlib.util.spec_from_file_location('recovery_latency', Path(__file__).with_name('recovery_latency.py'))
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)


class CampaignFixture(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.out = Path(temporary.name)
        self.log = self.out / 'daemon-1.log'
        self.log.write_text('INFO runtime ready\n')
        self.campaign = object.__new__(module.Campaign)
        self.campaign.out = self.out
        self.campaign.ips = {1: '192.0.2.1'}
        self.campaign.containers = ['owned-node']
        self.campaign.network = 'owned-network'
        self.campaign.report = {'passed': True}
        self.campaign.rows = []
        self.calls = []
        self.campaign.docker = self.docker
        self.late_error = None

    def docker(self, *args, **kwargs):
        self.calls.append(args)
        if args[0] == 'rm' and self.late_error:
            with self.log.open('a') as stream:
                stream.write(self.late_error + '\n')
        return ''

    def assert_cleaned(self):
        self.assertIn(('rm', '-f', 'owned-node'), self.calls)
        self.assertIn(('network', 'rm', 'owned-network'), self.calls)


class FinalJournalTests(CampaignFixture):
    def test_timeout_during_teardown_overrides_earlier_pass(self):
        self.late_error = 'ERROR VIP command timed out; restarting the daemon to prove the release'
        with self.assertRaisesRegex(RuntimeError, 'journal'):
            self.campaign.cleanup()
        self.assertFalse(self.campaign.report['passed'])
        self.assertEqual(self.campaign.report['journal_errors'], [{'node': 1, 'command_deadline_count': 1}])
        self.assert_cleaned()
        self.assertIn('"passed": false', (self.out / 'summary.json').read_text())

    def test_raw_child_timeout_is_also_rejected(self):
        for message in ('child command exceeded 250ms', 'child command timed out and child reap also timed out'):
            with self.subTest(message=message):
                self.log.write_text(message + '\n')
                self.campaign.report = {'passed': True}
                with self.assertRaises(RuntimeError):
                    self.campaign.cleanup()
                self.assertFalse(self.campaign.report['passed'])

    def test_unreadable_final_log_fails_closed(self):
        self.log.unlink()
        with self.assertRaisesRegex(RuntimeError, 'journal'):
            self.campaign.cleanup()
        self.assertFalse(self.campaign.report['passed'])
        self.assertEqual(self.campaign.report['journal_errors'][0]['node'], 1)
        self.assertIn('read_error', self.campaign.report['journal_errors'][0])
        self.assert_cleaned()

    def test_prior_failure_survives_the_final_audit(self):
        self.campaign.report = {'passed': False, 'failure': 'original scenario failure'}
        self.late_error = 'VIP command timed out'
        self.campaign.cleanup()
        self.assertEqual(self.campaign.report['failure'], 'original scenario failure')
        self.assertTrue(self.campaign.report.get('journal_errors'))
        self.assert_cleaned()

    def test_expected_address_absence_and_peer_warnings_are_not_deadlines(self):
        self.log.write_text('Error: ipv4: Address not found.\nWARN outbound stream not yet established\n')
        self.campaign.cleanup()
        self.assertTrue(self.campaign.report['passed'])
        self.assertFalse(self.campaign.report.get('journal_errors'))
        self.assert_cleaned()

    def test_cleanup_failures_still_remove_remaining_resources(self):
        for operation in ("logs", "rm", "network"):
            with self.subTest(operation=operation):
                self.calls = []
                self.campaign.report = {"passed": True}
                def fail_selected(*args, **kwargs):
                    self.calls.append(args)
                    if args[0] == operation:
                        raise RuntimeError("fixture cleanup failure")
                    return ""
                self.campaign.docker = fail_selected
                with self.assertRaisesRegex(RuntimeError, "cleanup"):
                    self.campaign.cleanup()
                self.assertFalse(self.campaign.report["passed"])
                self.assertTrue(self.campaign.report["cleanup_errors"])
                self.assert_cleaned()

    def test_audit_checks_every_member_without_copying_log_contents(self):
        self.campaign.ips[2] = "192.0.2.2"
        self.log.write_text("child command exceeded 250ms private-fixture-value\n")
        (self.out / "daemon-2.log").write_text("VIP command timed out\n")
        with self.assertRaises(RuntimeError):
            self.campaign.cleanup()
        self.assertEqual([row["node"] for row in self.campaign.report["journal_errors"]], [1, 2])
        self.assertNotIn("private-fixture-value", str(self.campaign.report))

    def test_cleanup_before_node_setup_preserves_initial_failure(self):
        del self.campaign.ips
        self.campaign.report = {'passed': False, 'failure': 'setup failed'}
        self.campaign.cleanup()
        self.assertFalse(self.campaign.report.get('journal_errors'))
        self.assertEqual(self.campaign.report['failure'], 'setup failed')


class GracefulTeardownTests(CampaignFixture):
    def test_all_daemons_stop_before_any_container_or_network_teardown(self):
        self.campaign.stop_daemons = lambda: self.calls.append(('stop-daemons',))
        self.campaign.cleanup()
        self.assertEqual(self.calls[0], ('stop-daemons',))
        self.assert_cleaned()

    def test_failed_graceful_stop_cannot_pass_but_resources_are_removed(self):
        def failed_stop():
            raise TimeoutError('supervisor cleanup not acknowledged')
        self.campaign.stop_daemons = failed_stop
        with self.assertRaisesRegex(RuntimeError, 'cleanup'):
            self.campaign.cleanup()
        self.assertFalse(self.campaign.report['passed'])
        self.assert_cleaned()

    def configure_supervisors(self):
        self.campaign.node_containers = {1: 'node-one', 2: 'node-two'}
        self.campaign.docker = lambda *a, **kw: 'true'

    def test_stop_waits_for_fresh_acknowledgements_from_every_supervisor(self):
        self.configure_supervisors()
        for node in (1, 2):
            (self.out / f'stopped-{node}').touch()
        sleeps = []
        def acknowledge(_):
            self.assertTrue(all((self.out / f'stop-{n}').exists() for n in (1, 2)))
            if not sleeps:
                self.assertFalse(any((self.out / f'stopped-{n}').exists() for n in (1, 2)))
            sleeps.append(1)
            (self.out / f'stopped-{len(sleeps)}').touch()
        with patch.object(module.time, 'sleep', acknowledge):
            self.campaign.stop_daemons(timeout=1)
        self.assertEqual(len(sleeps), 2)

    def test_stop_reports_an_exited_supervisor_without_acknowledgement(self):
        self.configure_supervisors()
        self.campaign.docker = lambda *a, **kw: 'false'
        with self.assertRaisesRegex(RuntimeError, 'supervisor'):
            self.campaign.stop_daemons(timeout=1)

    def test_stop_has_an_external_deadline(self):
        self.configure_supervisors()
        with self.assertRaises(TimeoutError):
            self.campaign.stop_daemons(timeout=0)

    def test_stop_before_container_setup_is_noop(self):
        self.campaign.stop_daemons(timeout=0)


class SupervisorAcknowledgementTests(CampaignFixture):
    def execute_supervisor(self, sleep, cleanup):
        process = Mock(pid=123)
        self.supervised_process = process
        process.poll.return_value = None
        code = module.NODE.replace("root=Path('/case')", "root=Path(" + repr(str(self.out)) + ")")
        with patch('http.server.HTTPServer'), patch('threading.Thread'), patch('socket.socket'), \
             patch('sys.argv', ['node.py', '1']), patch('subprocess.Popen', return_value=process), \
             patch('subprocess.run', side_effect=cleanup), patch('time.sleep', side_effect=sleep):
            exec(compile(code, '<node-supervisor>', 'exec'), {'__file__': '<node-supervisor>'})
        return process

    def test_acknowledgement_follows_daemon_wait_and_cleanup(self):
        stages = []
        def cleanup(*args, **kwargs):
            self.assertFalse((self.out / 'stopped-1').exists())
            self.supervised_process.wait.assert_called_once_with(timeout=180)
            stages.append('cleanup')
        def sleep(_):
            if not stages:
                (self.out / 'stop-1').touch()
                stages.append('stop-requested')
            else:
                self.assertEqual(stages, ['stop-requested', 'cleanup'])
                self.assertTrue((self.out / 'stopped-1').exists())
                raise StopIteration('finished')
        with self.assertRaises(StopIteration):
            self.execute_supervisor(sleep, cleanup)

    def test_failed_cleanup_never_acknowledges_stop(self):
        def sleep(_):
            (self.out / 'stop-1').touch()
        def failed(*args, **kwargs):
            raise RuntimeError('cleanup helper failed')
        with self.assertRaisesRegex(RuntimeError, 'cleanup helper'):
            self.execute_supervisor(sleep, failed)
        self.assertFalse((self.out / 'stopped-1').exists())

    def test_returning_node_clears_its_previous_acknowledgement(self):
        (self.out / 'stop-1').touch()
        (self.out / 'stopped-1').touch()
        sleeps = []
        def sleep(_):
            if not sleeps:
                self.assertTrue((self.out / 'stopped-1').exists())
                (self.out / 'stop-1').unlink()
                sleeps.append(1)
            else:
                self.assertFalse((self.out / 'stopped-1').exists())
                raise StopIteration('returned')
        with self.assertRaises(StopIteration):
            self.execute_supervisor(sleep, lambda *a, **k: None)

    def test_hold_prevents_cleanup_and_restart_while_service_threads_remain_running(self):
        sleeps = []
        cleanup = Mock()
        def sleep(_):
            sleeps.append(1)
            if len(sleeps) == 1:
                (self.out / "hold-supervisor-1").touch()
                self.supervised_process.poll.return_value = 9
            elif len(sleeps) == 2:
                self.assertEqual(cleanup.call_count, 0)
                (self.out / "hold-supervisor-1").unlink()
            else:
                cleanup.assert_called_once()
                raise StopIteration("released")
        with self.assertRaises(StopIteration):
            self.execute_supervisor(sleep, cleanup)


class ExpiryFaultTests(CampaignFixture):
    def setUp(self):
        super().setUp()
        self.campaign.prefix = "owned"
        self.campaign.rows = [{"owners": {"lost": [1]}}]
        self.campaign.wait_supervisor_hold = Mock()
        (self.out / "pid-1").write_text("123")

    def test_stopped_owner_is_resumed_and_supervisor_released_after_observation(self):
        phases = []
        def wait(label, started, predicate, budget):
            phases.append(label)
            self.assertEqual((self.out / "hold-supervisor-1").exists(), len(phases) < 3)
        self.campaign.wait = wait
        self.campaign.expiry_fault("STOP")
        self.assertEqual(phases, ["stopped-owner-first-client", "stopped-owner-without-cleanup", "stopped-owner-return"])
        self.assertTrue(any("kill -STOP 123" in call for call in self.calls))
        self.assertTrue(any("kill -CONT 123 2>/dev/null || test ! -e /proc/123" in call for call in self.calls))
        self.assertFalse((self.out / "hold-supervisor-1").exists())

    def test_failed_expiry_observation_still_resumes_the_owned_process(self):
        self.campaign.wait = Mock(side_effect=TimeoutError("expiry failed"))
        with self.assertRaisesRegex(TimeoutError, "expiry failed"):
            self.campaign.expiry_fault("STOP")
        self.assertFalse((self.out / "hold-supervisor-1").exists())
        self.assertTrue(any("kill -CONT 123 2>/dev/null || test ! -e /proc/123" in call for call in self.calls))

    def test_dead_owner_is_observed_before_supervisor_cleanup_or_restart(self):
        def wait(label, started, predicate, budget):
            if label == "dead-owner-without-cleanup":
                self.assertTrue((self.out / "hold-supervisor-1").exists())
        self.campaign.wait = wait
        self.campaign.expiry_fault("KILL")
        self.assertTrue(any("kill -KILL 123" in call for call in self.calls))
        self.assertFalse(any("CONT" in str(call) for call in self.calls))
        self.assertFalse((self.out / "hold-supervisor-1").exists())

    def test_invalid_pid_never_reaches_a_shell_or_holds_the_supervisor(self):
        (self.out / "pid-1").write_text("123; echo invalid")
        with self.assertRaises(ValueError):
            self.campaign.expiry_fault("STOP")
        self.assertFalse(self.calls)
        self.assertFalse((self.out / "hold-supervisor-1").exists())

    def test_unacknowledged_hold_never_injects_the_fault(self):
        self.campaign.wait_supervisor_hold.side_effect = TimeoutError("hold")
        with self.assertRaisesRegex(TimeoutError, "hold"):
            self.campaign.expiry_fault("STOP")
        self.assertFalse(self.calls)
        self.assertFalse((self.out / "hold-supervisor-1").exists())



    def test_hold_acknowledgement_wait_is_bounded(self):
        with patch.object(module.time, "monotonic", side_effect=[0, 6]):
            with self.assertRaisesRegex(TimeoutError, "hold acknowledgement"):
                module.Campaign.wait_supervisor_hold(self.campaign)

    def test_hold_acknowledgement_unblocks_fault_injection(self):
        (self.out / "held-supervisor-1").touch()
        module.Campaign.wait_supervisor_hold(self.campaign)


    def test_first_recovery_does_not_count_survivors_or_unreachable_addresses(self):
        row = {"owners": {"lost": [], "survivor": [2]}, "clients": {"lost": None, "survivor": 2}}
        self.assertFalse(self.campaign.first_recovered(row, ["lost"], (1,)))
        row["owners"]["lost"] = [2]
        self.assertFalse(self.campaign.first_recovered(row, ["lost"], (1,)))
        row["clients"]["lost"] = 2
        self.assertTrue(self.campaign.first_recovered(row, ["lost"], (1,)))
        row["owners"]["lost"] = [1, 2]
        self.assertFalse(self.campaign.first_recovered(row, ["lost"], (1,)))



if __name__ == '__main__':
    unittest.main()