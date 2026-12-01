"""Managed bridge ownership, per-trial freshness and failure cleanup offline."""
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from demo.scenic_dashboard import main as scenic_dashboard
from utils.dashboard import bridge_process as scenic_bridge_process
from utils.dashboard.bridge_process import ManagedBridgeProcess, managed_bridge_requested
from utils.dashboard.v2x import V2XCollector, V2X_BACKENDS
from demo.scenic_dashboard.tests.test_scenic_v2x_live import Bridge, vehicle


FAKE_BRIDGE = r'''
import json, os, socket, sys
server = socket.socket()
server.bind(('127.0.0.1', int(os.environ['METSR_BRIDGE_PORT'])))
server.listen()
clock = 0.
while True:
    peer, address = server.accept()
    with peer, peer.makefile('r') as reader:
        for line in reader:
            request = json.loads(line)
            result = dict(backend_implementation=next((arg for arg in sys.argv if arg in
                ('abstract_event_profile','veins_80211p_phy_mac','simu5g_cellular_uu','simu5g_lte_d2d_pc5')),
                'simu5g_lte_d2d_pc5'))
            if request['type'] == 'sync_tick':
                if 'eof' in sys.argv:
                    os._exit(7)
                result.update(tick_start_time_s=clock, tick_end_time_s=clock+request['duration_s'],
                              received_bsms=[], link_metrics=[])
                clock += request['duration_s']
            peer.sendall((json.dumps(dict(request_id=request['request_id'], status='ok', data=result))+'\n').encode())
'''


class ManagedBridgeTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.directory = Path(self.temp.name)
        helper = self.directory / 'fake_bridge.py'
        helper.write_text(FAKE_BRIDGE)
        self.options = dict(backend='sim5g_pc5', process_mode='managed',
            managed_command=[sys.executable, '-u', str(helper)], connect_timeout_s=2,
            request_timeout_s=2, shutdown_timeout_s=1, managed_num_vehicles=2,
            enb_position_m=[450, -4500, 395], max_vehicles=8, max_messages=4,
            traffic_mode='ego_neighbors', neighbor_count=2, radius_m=300, continuous=True)
        self.records = [vehicle(10, 0), vehicle(20, 5)]

    def collector(self, options=None):
        collector = V2XCollector(options or self.options)
        self.addCleanup(collector.close)
        return collector

    def start(self, collector, number):
        collector.start_run(self.directory / f'run{number}.jsonl',
            SimpleNamespace(run_number=number, round_number=number, phase='scenario', seed=33))

    def test_two_trials_and_new_batch_get_fresh_clock_ids_and_owned_processes(self):
        collector = self.collector()
        processes = []
        with patch('utils.dashboard.v2x.query_network_vehicles', return_value=self.records):
            for run in (1, 2):
                self.start(collector, run)
                process = collector._managed_process.process
                processes.append(process)
                collector.sample(object(), .1, 10)
                self.assertEqual(collector._tick, 1)
                self.assertEqual(set(collector._submitted_ids), {1, 2})
                collector.finish_run()
                self.assertIsNotNone(process.poll())
                self.assertEqual(collector.summary()['network_state'], 'fresh_per_trial')
            collector.close()
            next_batch = self.collector()
            self.start(next_batch, 3)
            next_batch.sample(object(), .1, 10)
            next_batch.close()
        self.assertNotEqual(processes[0].pid, processes[1].pid)
        for run in (1, 2, 3):
            rows = [json.loads(line) for line in (self.directory / f'run{run}.jsonl').read_text().splitlines()]
            tick = next(row for row in rows if row['type'] == 'tick')
            self.assertEqual(tick['actual_tick_start_time_s'], 0)
            self.assertEqual(tick['bridge_tick'], 0)
            manifest = json.loads((self.directory / f'run{run}_bridge/process.json').read_text())
            self.assertEqual(manifest['state'], 'stopped')

    def test_managed_endpoint_is_fresh_and_never_uses_configured_external_listener(self):
        with socket.socket() as external:
            external.bind(('127.0.0.1', 0))
            external.listen()
            external_port = external.getsockname()[1]
            collector = self.collector(dict(self.options, host='127.0.0.1', port=external_port))
            self.start(collector, 1)
            owned_port = collector._managed_process.metadata['port']
            self.assertNotEqual(owned_port, external_port)
            self.assertEqual(collector.client.port, owned_port)
            collector.close()
            external.settimeout(.1)
            with self.assertRaises(socket.timeout):
                external.accept()  # No probe/connect/kill of the pre-existing listener.
            self.assertEqual(external.getsockname()[1], external_port)

    def test_auto_launches_every_backend_with_fresh_trial_state(self):
        for index, (selector, implementation) in enumerate(V2X_BACKENDS.items()):
            with self.subTest(selector=selector):
                config = scenic_dashboard.validate_config({'v2x': {'enabled': True, 'backend': selector,
                    'process_mode': 'managed'}})
                self.assertEqual(config['v2x']['managed_command'], [])
                self.assertTrue(managed_bridge_requested(dict(config['v2x'], process_mode='auto')))
                collector = self.collector(dict(self.options, backend=selector, process_mode='auto',
                    managed_command=self.options['managed_command'] + [implementation]))
                for trial in (1, 2):
                    number = index * 2 + trial
                    self.start(collector, number)
                    collector.sample(object(), .1, 10, network_records=self.records)
                    self.assertEqual(collector._tick, 1)
                    self.assertAlmostEqual(collector._network_time_s, .1)
                    self.assertEqual(collector._submitted_ids, {1, 2})
                    self.assertEqual(collector.backend, implementation)
                    collector.finish_run()
                collector.close()

    def test_legacy_full_background_tracking_opt_in_migrates_and_requires_boolean(self):
        self.assertNotIn('track_all_background_vehicles', scenic_dashboard.default_config()['scenic'])
        self.assertEqual(scenic_dashboard.validate_config({'scenic': {'track_all_background_vehicles': True}})
                         ['scenic']['background_tracking_hz'], 20)
        for invalid in (1, 'false', None, []):
            with self.subTest(invalid=invalid), self.assertRaisesRegex(ValueError, 'must be a boolean'):
                scenic_dashboard.validate_config({'scenic': {'track_all_background_vehicles': invalid}})

    def test_managed_fresh_clock_guard_applies_to_abstract_and_packet_backends(self):
        for index, selector in enumerate(V2X_BACKENDS):
            with self.subTest(selector=selector):
                bridge = Bridge(selector)
                bridge.time = 3.
                manager = Mock(metadata={}, start=Mock(return_value=bridge))
                collector = V2XCollector(dict(self.options, backend=selector),
                                         process_factory=Mock(return_value=manager))
                try:
                    self.start(collector, index + 1)
                    with self.assertRaisesRegex(RuntimeError, 'managed launcher must create a fresh'):
                        collector.sample(object(), .1, 10, network_records=self.records)
                finally:
                    collector.close()

    def test_eof_is_not_retried_and_owned_process_is_cleaned(self):
        options = dict(self.options, managed_command=self.options['managed_command'] + ['eof'])
        collector = self.collector(options)
        self.start(collector, 1)
        process = collector._managed_process.process
        with patch('utils.dashboard.v2x.query_network_vehicles', return_value=self.records):
            with self.assertRaisesRegex(RuntimeError, 'closed the connection|response read failed'):
                collector.sample(object(), .1, 10)
        self.assertEqual(collector._tick, 0)
        self.assertIs(collector._managed_process.process, process)
        collector.close()
        self.assertIsNotNone(process.poll())
        rows = [json.loads(line) for line in (self.directory / 'run1.jsonl').read_text().splitlines()]
        self.assertEqual(sum(row['type'] == 'run_start' for row in rows), 1)
        self.assertEqual(sum(row['type'] == 'error' for row in rows), 1)

    def test_close_before_first_tick_cleans_process_and_is_idempotent(self):
        collector = self.collector()
        self.start(collector, 1)
        process = collector._managed_process.process
        collector.close()
        collector.close()
        self.assertIsNotNone(process.poll())

    def test_managed_capacity_counts_departed_radios_and_fails_before_an_exchange(self):
        collector = self.collector(dict(self.options, continuous=False))
        self.start(collector, 1)
        with patch('utils.dashboard.v2x.query_network_vehicles', return_value=self.records):
            collector.sample(object(), .1, 10)
        with patch('utils.dashboard.v2x.query_network_vehicles',
                   return_value=[vehicle(10, 0), vehicle(30, 5)]):
            with self.assertRaisesRegex(RuntimeError, 'managed_num_vehicles.*one trial'):
                collector.sample(object(), .2, 10)
        self.assertEqual(collector._tick, 1)
        self.assertEqual(collector.summary()['distinct_bridge_vehicles'], 2)
        collector.close()
        rows = [json.loads(line) for line in (self.directory / 'run1.jsonl').read_text().splitlines()]
        self.assertEqual(sum(row['type'] == 'tick' for row in rows), 1)

    def test_external_and_injected_auto_clients_never_launch_or_terminate_processes(self):
        for mode in ('external', 'auto'):
            bridge = Bridge('sim5g_pc5')
            with patch('utils.dashboard.bridge_process.subprocess.Popen') as launch:
                collector = V2XCollector(dict(self.options, process_mode=mode), client=bridge)
                collector.close()
                launch.assert_not_called()
            self.assertFalse(managed_bridge_requested(dict(self.options, process_mode=mode), injected_client=True))

    @unittest.skipUnless(os.name == 'posix', 'POSIX supervisor protects Linux/WSL worker exit')
    def test_supervisor_stops_on_parent_pipe_eof(self):
        process = ManagedBridgeProcess(self.options)
        process.start(self.directory / 'parent_exit')
        supervisor = process.process
        supervisor.stdin.close()  # Same EOF the OS sends after a forced worker exit.
        supervisor.wait(timeout=4)
        process.stop()
        self.assertIsNotNone(supervisor.poll())

    @unittest.skipUnless(sys.platform.startswith('linux'), 'Linux subreaper ownership')
    def test_supervisor_reaps_descendant_when_custom_launcher_exits_first(self):
        launcher = self.directory / 'exiting_launcher.py'
        pid_file = self.directory / 'native.pid'
        launcher.write_text("import subprocess, sys\nfrom pathlib import Path\n"
            "child = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(60)'])\n"
            "Path(sys.argv[1]).write_text(str(child.pid))\n")
        supervisor = subprocess.Popen([sys.executable, scenic_bridge_process.__file__,
            '--supervise', '1', sys.executable, str(launcher), str(pid_file)],
            start_new_session=True, stdin=subprocess.PIPE)
        try:
            self.assertEqual(supervisor.wait(timeout=4), 0)
            child_pid = int(pid_file.read_text())
            with self.assertRaises(ProcessLookupError):
                os.kill(child_pid, 0)
        finally:
            supervisor.stdin.close()
            if supervisor.poll() is None:
                import signal
                os.killpg(supervisor.pid, signal.SIGKILL)
                supervisor.wait(timeout=4)

    def test_keyboard_interrupt_during_start_is_preserved_after_cleanup(self):
        client = Mock()
        client.connect.side_effect = KeyboardInterrupt
        owned = ManagedBridgeProcess(self.options, client_factory=Mock(return_value=client))
        with self.assertRaises(KeyboardInterrupt):
            owned.start(self.directory / 'interrupted')
        self.assertIsNone(owned.process)
        client.close.assert_called_once()

    def test_invalid_managed_config_is_rejected_before_worker_launch(self):
        for change in ({'process_mode': 'kill_existing'}, {'managed_command': 'bash launch.sh'},
                       {'managed_num_vehicles': 0}, {'enb_position_m': [1, 2]},
                       {'shutdown_timeout_s': 0}):
            with self.subTest(change=change), self.assertRaises(ValueError):
                scenic_dashboard.validate_config({'v2x': change})

    def test_relative_bridge_directory_is_resolved_against_repository(self):
        config = scenic_dashboard.validate_config({'v2x': {'bridge_dir': 'omnetpp_bridge'}})
        self.assertEqual(Path(config['v2x']['bridge_dir']), scenic_dashboard._REPO_ROOT / 'omnetpp_bridge')


if __name__ == '__main__':
    unittest.main()
