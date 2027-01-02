"""Run with the installed wheel, from any directory, without simulator services."""

import csv
import json
import os
from pathlib import Path
import shutil
import socketserver
import subprocess
import sys
import tempfile
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import patch
from urllib.request import urlopen


class InstalledDemos(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        # Match the launcher's resolved paths even when Windows gives us a short temp path.
        self.work = Path(folder.name).resolve() / "demo run"
        self.work.mkdir()
        output = patch.dict(os.environ, METSR_OUTPUT=str(self.work / "output"))
        output.start()
        self.addCleanup(output.stop)

    def run_python(self, *args):
        result = subprocess.run([sys.executable, *args], cwd=self.work, text=True,
                                capture_output=True, timeout=30)
        self.assertEqual(result.returncode, 0, result.stderr)
        return result.stdout

    def test_modules_and_single_file_downloads(self):
        for name in ("v2x_veins_example", "cosim_example", "scenic_dashboard.main",
                     "autoware.launch_dashboard", "autoware.run"):
            with self.subTest(name=name):
                self.assertIn("usage:", self.run_python("-m", "metsr.demo." + name, "--help"))
                source = Path(__file__).resolve().parent / (name.replace(".", "/") + ".py")
                shutil.copyfile(source, self.work / source.name)
                self.assertIn("usage:", self.run_python(source.name, "--help"))
        self.assertIn("usage:", self.run_python("-m", "metsr.utils.start_blank_sim", "--help"))

    def test_town05_staging_and_custom_input(self):
        from metsr.demo import cosim_example as demo
        from metsr.utils import start_blank_sim, util

        self.assertTrue((util._DEFAULT_DOCKER_COMPOSE_DIR / "docker-compose.yml").is_file())
        options = demo.demo_options(demo.get_arguments([]).run_config)
        self.assertTrue(options.v2x)
        self.assertTrue(demo.get_all_roads(options.host_network_file)[0])
        self.assertTrue(options.network_file.startswith("data/"))
        folder = Path(demo.prepare_sim_dirs(options)[0])
        self.assertTrue(folder.is_relative_to(self.work))
        self.assertTrue((folder / "data/Data.properties").is_file())

        config = self.work / "custom.json"
        config.write_text(json.dumps({"parent_config": options.run_config, "network_file": "local.net.xml"}))
        local = self.work / "local.net.xml"
        shutil.copyfile(options.host_network_file, local)
        custom = demo.demo_options(config, seed=11)
        self.assertEqual(custom.host_network_file, local.resolve())
        self.assertEqual(custom.random_seeds, [11])
        self.assertNotEqual(custom.run_dirs, options.run_dirs)
        args = SimpleNamespace(config="run_cosim_CARLAT5.json", host="localhost", port=4567,
                               seed=23, name="blank", verbose=False)
        blank, run_folder = start_blank_sim.prepare_blank_config(args)
        self.assertTrue(Path(run_folder).is_relative_to(self.work))
        self.assertEqual(blank.ports, [4567])
        self.assertEqual(blank.random_seeds, [23])
        self.assertTrue(start_blank_sim.config_for_town("Town12").is_file())

    def test_dashboard_runtime_and_assets(self):
        from metsr.demo.scenic_dashboard import main
        from metsr.demo.scenic_dashboard.support import experiment_runner, cosim_runtime
        from metsr.demo.autoware.launch_dashboard import EXAMPLE
        from metsr.utils.cosim_support import TRACRDashboard

        experiment_runner._runtime_types(cosim_runtime)
        self.assertTrue(experiment_runner._TEMPLATE.is_file())
        self.assertTrue(TRACRDashboard._external_css())
        config = main.validate_config(json.loads(EXAMPLE.read_text(encoding="utf-8")))
        manager = main.BatchManager(self.work, config)
        self.addCleanup(manager.close)
        with main.make_server(manager) as server:
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                with urlopen(f"http://127.0.0.1:{server.server_port}/", timeout=5) as response:
                    self.assertIn(b"Scenic", response.read())
            finally:
                server.shutdown()
                thread.join(timeout=5)

    def test_seed_tick_with_loopback_bridge(self):
        requests = []

        class Bridge(socketserver.StreamRequestHandler):
            def handle(self):
                self.connection.settimeout(5)
                for line in self.rfile:
                    message = json.loads(line)
                    requests.append(message)
                    reply = {"request_id": message["request_id"], "status": "ok", "data": {}}
                    self.wfile.write((json.dumps(reply) + "\n").encode())

        with socketserver.TCPServer(("127.0.0.1", 0), Bridge) as server:
            server.timeout = 15
            thread = threading.Thread(target=server.handle_request, daemon=True)
            thread.start()
            self.run_python("-m", "metsr.demo.v2x_veins_example", "--port", str(server.server_address[1]),
                            "--vehicle_source", "town05_seed", "--ticks", "1", "--csv", "result.csv")
            thread.join(timeout=5)
        self.assertEqual([item["type"] for item in requests], ["hello", "sync_tick"])
        self.assertEqual(len(requests[1]["vehicles"]), 4)
        with (self.work / "result.csv").open(newline="") as handle:
            self.assertEqual(len(list(csv.DictReader(handle))), 1)


if __name__ == "__main__":
    unittest.main()
