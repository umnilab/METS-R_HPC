"""Saved PCLA rankings and read-only registry/API behavior, without simulators."""
import json
import math
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import unittest
from unittest.mock import patch
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
from demo.scenic_dashboard import main as scenic_dashboard
from demo.scenic_dashboard.support import agent_catalog as pcla_agents


class AgentCatalogTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        (self.root / "agent.py").touch()
        (self.root / "weights").mkdir()

    def registry(self, entries):
        (self.root / "agents.json").write_text(json.dumps(entries), encoding="utf-8")

    def test_saved_rankings_order_only_present_supported_selectors(self):
        entry = {"agent": "agent.py", "config": "weights"}
        self.registry({"tfv6": {"visiononly": entry}, "lbc": {"lb": entry},
                       "minddrive": {"3b": entry}, "orion": {"base": entry},
                       "custom": {"new": entry}, "autoware": {"v1": entry},
                       "missing": {"asset": {"agent": "absent.py", "config": "weights"}}})
        catalog = pcla_agents.pcla_catalog(self.root)
        self.assertEqual(catalog["warnings"], [])
        agents = catalog["agents"]
        self.assertEqual([a["selector"] for a in agents], [
            "tfv6_visiononly", "minddrive_3b", "custom_new", "lbc_lb",
            "alpamayo2_edge", "impromptu_vla", "missing_asset"])
        self.assertEqual([a["group"] for a in agents], [
            "benchmarked", "benchmarked", "unbenchmarked", "unbenchmarked",
            "unavailable", "unavailable", "unavailable"])
        self.assertAlmostEqual(agents[0]["steps_per_wall_second"], 2.431541430456879)
        self.assertEqual(agents[0]["benchmark_runs"], 3)
        self.assertIsNone(agents[3]["steps_per_wall_second"])
        self.assertEqual(agents[3]["benchmark_runs"], 0)
        self.assertIn("trained LBC RGBPointModel", agents[3]["note"])
        self.assertFalse(agents[-1]["available"])
        self.assertIn("absent.py", agents[-1]["note"])
        self.assertIn("Town06", catalog["scope"])
        self.assertIn("Town12", catalog["caveat"])

    def test_unsupported_family_is_excluded_and_marked_unsupported(self):
        entry = {"agent": "agent.py", "config": "weights"}
        self.registry({"orion": {"base": entry, "custom": entry}, "orioncustom": {"safe": entry}})
        catalog = pcla_agents.pcla_catalog(self.root)
        self.assertEqual([agent["selector"] for agent in catalog["agents"]],
                         ["orioncustom_safe", "alpamayo2_edge", "impromptu_vla"])
        self.assertEqual(catalog["unsupported_families"], ["orion"])
        self.assertEqual(pcla_agents.gpu_profile("orion_base")["status"], "unsupported")

    def test_saved_and_custom_orion_selectors_fail_before_launch(self):
        for selector in ("orion", "orion_base", "orion_custom_7", " Orion_BASE "):
            with self.subTest(selector=selector), self.assertRaisesRegex(
                    ValueError, "Orion is not supported.*Select another AV agent"):
                scenic_dashboard.validate_config({"scenic": {"ego_controller": "pcla", "pcla_agent": selector}})
        config = scenic_dashboard.validate_config({"scenic": {"ego_controller": "autopilot",
            "pcla_agent": "orion_base", "security_scenario": "none"}})
        self.assertEqual(config["scenic"]["ego_controller"], "autopilot")

    def test_seeded_registry_selectors_match_paths_before_extension(self):
        self.registry({"carl": {"carl": {"agent": "agent.py", "config": "model.ckpt"}},
                       "new": {"variant": {"agent": "agent.py", "config": "seed.bin", "seeds": [2, 9]}}})
        for name in ("model0.ckpt", "model1.ckpt", "seed2.bin"):
            (self.root / name).touch()
        agents = {a["selector"]: a for a in pcla_agents.pcla_catalog(self.root)["agents"]}
        self.assertEqual(set(agents), {"carl_carl_0", "carl_carl_1", "new_variant_2", "new_variant_9",
                                       "alpamayo2_edge", "impromptu_vla"})
        self.assertTrue(agents["carl_carl_0"]["available"])
        self.assertTrue(agents["new_variant_2"]["available"])
        self.assertFalse(agents["new_variant_9"]["available"])
        self.assertIn("seed9.bin", agents["new_variant_9"]["note"])

    def test_explicit_missing_registry_does_not_use_another_installation(self):
        entry = {"agent": "agent.py", "config": "weights"}
        self.registry({"lbc": {"lb": entry}})
        with patch.dict("os.environ", {"PCLA_HOME": str(self.root)}):
            catalog = pcla_agents.pcla_catalog(self.root / "missing")
        self.assertEqual({agent["selector"] for agent in catalog["agents"]}, {"impromptu_vla", "alpamayo2_edge"})
        self.assertFalse(any(agent["available"] for agent in catalog["agents"]))
        self.assertIn("missing", catalog["registry_path"])
        self.assertIn("Cannot read PCLA registry", catalog["warnings"][0])
        self.assertEqual(set(catalog["non_rgb_selectors"]), pcla_agents.NON_RGB_PCLA_SELECTORS)

    def test_camera_metadata_is_limited_to_known_current_non_rgb_agents(self):
        entry = {"agent": "agent.py", "config": "weights"}
        self.registry({"carl": {"carlv11": entry, "roach": entry, "plant": entry}})
        agents = {a["selector"]: a for a in pcla_agents.pcla_catalog(self.root)["agents"]}
        for selector, agent in agents.items():
            with self.subTest(selector=selector):
                if selector in pcla_agents.NON_RGB_PCLA_SELECTORS:
                    self.assertIs(agent["rgb_camera_inputs"], False)
                    self.assertIn("privileged", agent["camera_note"])
                elif selector in {"impromptu_vla", "alpamayo2_edge"}:
                    self.assertIs(agent["rgb_camera_inputs"], True)
                    self.assertIn("model server", agent["camera_note"])
                else:
                    self.assertIsNone(agent["rgb_camera_inputs"])
                    self.assertEqual(agent["camera_note"], "")
        self.assertTrue(any(s.startswith("carl_plant") for s in agents))

    def test_bad_registry_and_missing_snapshot_remain_reviewable(self):
        (self.root / "agents.json").write_text("not JSON", encoding="utf-8")
        self.assertTrue(pcla_agents.pcla_catalog(self.root)["warnings"])
        self.registry({"lbc": {"lb": {"agent": "agent.py", "config": "weights"}}})
        catalog = pcla_agents.pcla_catalog(self.root, benchmark_path=self.root / "absent.json")
        self.assertEqual(catalog["agents"][0]["group"], "unbenchmarked")
        self.assertIn("Saved benchmark unavailable", catalog["warnings"][0])

    def test_snapshot_retains_comparable_cohort_and_recomputable_aggregates(self):
        snapshot = json.loads(pcla_agents._BENCHMARK_PATH.read_text(encoding="utf-8"))
        self.assertEqual(snapshot["cohort"]["seeds"], [33, 34, 35])
        self.assertEqual(snapshot["cohort"]["timestep_s"], 0.1)
        self.assertEqual(snapshot["cohort"]["town"], "Town06")
        self.assertFalse(snapshot["cohort"]["dashboard"])
        complete = [v for v in snapshot["agents"].values() if v["status"] == "finished"]
        self.assertEqual(len(complete), 58)
        for entry in complete:
            self.assertEqual(entry["n_runs"], 3)
            self.assertEqual(entry["total_steps"], 300)
            self.assertTrue(math.isclose(entry["total_loop_s"], sum(entry["loop_wall_s"])))
            self.assertEqual(len(entry["source_sha256"]), 64)
        self.assertEqual(snapshot["agents"]["orion_base"]["status"], "failed")

    def test_malformed_measurement_rows_cannot_break_the_catalog(self):
        self.registry({"lbc": {"lb": {"agent": "agent.py", "config": "weights"}}})
        path = self.root / "benchmark.json"
        for entry in (None, [], "bad", {"status": "finished"},
                      {"status": "finished", "total_steps": 300, "total_loop_s": 0, "n_runs": 3},
                      {"status": "finished", "total_steps": "300", "total_loop_s": 1, "n_runs": 3}):
            with self.subTest(entry=entry):
                path.write_text(json.dumps({"source_directory": "fixture", "agents": {"lbc_lb": entry}}))
                catalog = pcla_agents.pcla_catalog(self.root, benchmark_path=path)
                self.assertEqual(catalog["agents"][0]["group"], "unbenchmarked")
                self.assertIn("Invalid saved benchmark", catalog["warnings"][0])
                json.dumps(catalog, allow_nan=False)

    def test_imports_with_standard_library_only(self):
        proc = subprocess.run([sys.executable, "-S", "-c",
            "import sys; sys.path.insert(0, 'src'); "
            "from demo.scenic_dashboard.support.agent_catalog import pcla_catalog; "
            "import sys; assert not ({'carla', 'scenic', 'torch', 'numpy'} & set(sys.modules))"],
            cwd=ROOT, text=True, capture_output=True, timeout=15)
        self.assertEqual(proc.returncode, 0, proc.stderr)

    def test_gpu_metadata_does_not_misrepresent_timing_as_memory(self):
        entry = {"agent": "agent.py", "config": "weights"}
        self.registry({"tfv4": {"aim": entry}, "lmdrive": {"llava": entry}, "private": {"new": entry}})
        catalog = pcla_agents.pcla_catalog(self.root)
        self.assertIn("No per-agent peak VRAM", catalog["gpu_caveat"])
        agents = {item["selector"]: item["gpu"] for item in catalog["agents"]}
        for gpu in agents.values():
            self.assertIsNone(gpu["minimum_vram_gib"])
        self.assertEqual(agents["tfv4_aim_1"]["shared_12gb"], "profile_first")
        self.assertEqual(agents["lmdrive_llava"]["shared_12gb"], "not_recommended")
        self.assertEqual(agents["private_new"]["shared_12gb"], "unknown")
        json.dumps(catalog, allow_nan=False)

    def test_builtins_are_present_without_registry_or_host(self):
        with patch.object(pcla_agents, "registry_root", return_value=None):
            catalog = pcla_agents.pcla_catalog()
        agents = {entry["selector"]: entry for entry in catalog["agents"]}
        self.assertEqual(set(agents), {"impromptu_vla", "alpamayo2_edge"})
        for entry in agents.values():
            self.assertFalse(entry["available"])
            self.assertEqual(entry["group"], "unavailable")
            self.assertIn("PCLA.py sensor host is missing", entry["note"])
            self.assertIn("no CARLA performance benchmark", entry["note"])
            self.assertTrue(entry["rgb_camera_inputs"])
            self.assertNotIn("Custom agent", entry["gpu"]["note"])
        entry = agents["impromptu_vla"]
        self.assertEqual(entry["label"], "Impromptu VLA 3B — experimental CARLA adapter")
        self.assertIn("separately configured model-server endpoint", entry["note"])
        self.assertIn("NeuroNCAP", entry["note"])
        entry = agents["alpamayo2_edge"]
        self.assertIn("NVIDIA Alpamayo 2 Edge", entry["label"])
        self.assertIn("six cameras", entry["note"])
        self.assertIn("16 GB", entry["gpu"]["requirement"])
        self.assertIn("12.06 GiB", entry["gpu"]["note"])
        self.assertEqual(entry["gpu"]["shared_12gb"], "not_recommended")
        self.assertEqual(entry["gpu"]["source"], "https://huggingface.co/nvidia/Alpamayo2-Edge")

    def test_impromptu_host_presence_does_not_claim_model_readiness_or_benchmark(self):
        (self.root / "PCLA.py").touch()
        (self.root / "agents.json").write_text("invalid registry", encoding="utf-8")
        entry = pcla_agents.pcla_catalog(self.root)["agents"][0]
        self.assertTrue(entry["available"])
        self.assertEqual(entry["group"], "unbenchmarked")
        self.assertIsNone(entry["steps_per_wall_second"])
        self.assertEqual(entry["benchmark_runs"], 0)
        self.assertIn("model readiness has not been checked", entry["note"])
        gpu = entry["gpu"]
        self.assertIsNone(gpu["minimum_vram_gib"])
        self.assertEqual(gpu["status"], "unmeasured")
        self.assertIn("Separate CUDA model server", gpu["requirement"])
        self.assertIn("7.51 GB (6.99 GiB)", gpu["note"])
        self.assertIn("not peak inference VRAM", gpu["note"])
        self.assertIn("shared 12 GB fit is unverified", gpu["note"])
        self.assertEqual(gpu["source"], "https://github.com/ahydchh/Impromptu-VLA")
        self.assertIn("3B_AD_finetune", gpu["weights_source"])

    def test_builtins_cannot_be_overridden_or_ranked_by_external_metadata(self):
        (self.root / "PCLA.py").touch()
        assets = {"agent": "absent.py", "config": "absent"}
        self.registry({"impromptu": {"vla": assets}, "alpamayo2": {"edge": assets}})
        benchmark = self.root / "benchmark.json"
        saved = {"status": "finished", "total_steps": 100, "total_loop_s": 1, "n_runs": 1}
        benchmark.write_text(json.dumps({"source_directory": "fixture", "agents": {
            "impromptu_vla": saved, "alpamayo2_edge": saved}}))
        catalog = pcla_agents.pcla_catalog(self.root, benchmark_path=benchmark)
        self.assertCountEqual([entry["selector"] for entry in catalog["agents"]], ["impromptu_vla", "alpamayo2_edge"])
        for entry in catalog["agents"]:
            self.assertTrue(entry["builtin"])
            self.assertTrue(entry["available"])
            self.assertEqual(entry["group"], "unbenchmarked")
            self.assertIsNone(entry["steps_per_wall_second"])
            self.assertIn("model readiness has not been checked", entry["note"])


class ControlProfileTests(unittest.TestCase):
    def test_known_families_require_their_control_cadence(self):
        for selector in ("lmdrive", "lmdrive_llama", "lmdrive_llava", "simlingo_simlingo", "tfv4_aim_1", "tfv4_lav_2",
                         "tfv3_transfuser", "tfv5_alltowns", "tfv6_visiononly", "lbc_lb", "wor_wor", "lav_fast",
                         "if_if", "neat_neat", "tt_tt", "minddrive_3b", "carl_plant", "plant2_plant2_0"):
            with self.subTest(selector=selector):
                accepted = scenic_dashboard.validate_config({"scenic": {"ego_controller": "pcla", "pcla_agent": selector,
                                                            "security_scenario": "none"}})
                self.assertEqual(accepted["scenic"]["timestep"], .05)
                for timestep in (.025, .1):
                    with self.subTest(timestep=timestep), self.assertRaisesRegex(
                            ValueError, "requires a 0.05-second timestep"):
                        scenic_dashboard.validate_config({
                            "scenic": {"ego_controller": "pcla", "pcla_agent": selector,
                                       "timestep": timestep, "security_scenario": "none"},
                            "connection": {"metsr_client_timestep": timestep},
                        })

    def test_other_families_keep_their_existing_vehicle_and_cadence_choice(self):
        for selector in ("impromptu_vla", "custom_private_7", "lmdrivecustom"):
            with self.subTest(selector=selector):
                self.assertIsNone(pcla_agents.control_profile(selector))
                config = scenic_dashboard.validate_config({
                    "scenic": {"ego_controller": "pcla", "pcla_agent": selector, "timestep": .1},
                    "connection": {"metsr_client_timestep": .1},
                })
                self.assertEqual(config["scenic"]["timestep"], .1)

    def test_cosimulation_clocks_must_match_even_at_integer_ratios(self):
        for scenic_dt, metsr_dt in ((.05, .1), (.05, .15), (.1, .05), (.05, .075)):
            with self.subTest(scenic_dt=scenic_dt, metsr_dt=metsr_dt):
                with self.assertRaisesRegex(ValueError, "metsr_client_timestep to equal timestep"):
                    scenic_dashboard.validate_config({
                        "scenic": {"ego_controller": "pcla", "timestep": scenic_dt, "pcla_agent": "custom_clock"},
                        "connection": {"metsr_client_timestep": metsr_dt},
                    })


class CameraCompatibilityTests(unittest.TestCase):
    def test_known_non_rgb_agents_reject_camera_threats_in_single_and_paired_runs(self):
        for selector in sorted(pcla_agents.NON_RGB_PCLA_SELECTORS):
            for threat in ("stop_sign_patch", "adversarial_perception"):
                for paired in (False, True):
                    with self.subTest(selector=selector, threat=threat, paired=paired):
                        with self.assertRaisesRegex(ValueError, "RGB"):
                            scenic_dashboard.validate_config({"scenic": {
                                "ego_controller": "pcla", "pcla_agent": selector, "security_scenario": threat},
                                "experiment": {"paired": paired}})

    def test_disabled_patch_and_non_camera_threats_remain_available(self):
        for paired in (False, True):
            config = scenic_dashboard.validate_config({"scenic": {"ego_controller": "pcla", "pcla_agent": "carl_roach_0",
                "security_scenario": "stop_sign_patch",
                "test_parameters": {"stop_sign": {"enabled": False}}},
                "experiment": {"paired": paired}})
            self.assertFalse(config["scenic"]["test_parameters"]["stop_sign"]["enabled"])
        for threat in ("none", "sensor_spoofing", "adversarial_driving", "traffic_control_spoofing"):
            with self.subTest(threat=threat):
                config = scenic_dashboard.validate_config({"scenic": {
                    "ego_controller": "pcla", "pcla_agent": "carl_roach_0", "security_scenario": threat}})
                self.assertEqual(config["scenic"]["security_scenario"], threat)

    def test_camera_policy_and_custom_selectors_are_not_blanket_rejected(self):
        for selector in ("lbc_lb", "tfv6_visiononly", "custom_private_7"):
            for threat in ("stop_sign_patch", "adversarial_perception"):
                with self.subTest(selector=selector, threat=threat):
                    config = scenic_dashboard.validate_config({"scenic": {
                        "ego_controller": "pcla", "pcla_agent": selector, "security_scenario": threat}})
                    self.assertEqual(config["scenic"]["pcla_agent"], selector)


class AgentCatalogApiTests(unittest.TestCase):
    def test_config_refresh_passes_directory_and_preserves_custom_config(self):
        with tempfile.TemporaryDirectory() as temp:
            config = scenic_dashboard.validate_config({"scenic": {"ego_controller": "pcla", "pcla_agent": "custom_private_7"},
                                          "connection": {"pcla_dir": "configured/PCLA"}})
            manager = scenic_dashboard.BatchManager(Path(temp), config)
            server = scenic_dashboard.make_server(manager)
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                base = f"http://127.0.0.1:{server.server_port}/api/config"
                with patch.object(scenic_dashboard, "pcla_catalog", return_value={"agents": []}) as catalog:
                    with urlopen(base, timeout=5) as response:
                        initial = json.load(response)
                    catalog.assert_called_with(manager.config["connection"]["pcla_dir"])
                    query = urlencode({"pcla_dir": "a path/with spaces"})
                    # Any web page can send the plain request, so it must not choose a path.
                    with self.assertRaises(HTTPError) as refused:
                        urlopen(base + "?" + query, timeout=5)
                    self.assertEqual(refused.exception.code, 403)
                    refused.exception.close()
                    self.assertEqual(catalog.call_count, 1)
                    request = Request(base + "?" + query, headers={"X-Scenic-Token": initial["token"]})
                    with urlopen(request, timeout=5) as response:
                        refreshed = json.load(response)
                    catalog.assert_called_with("a path/with spaces")
                    self.assertEqual(refreshed["config"], initial["config"])
                    self.assertEqual(refreshed["config"]["scenic"]["pcla_agent"], "custom_private_7")
                    self.assertEqual(refreshed["config"]["scenic"]["timestep"], 0.05)
                    self.assertEqual(refreshed["pcla_catalog"], {"agents": []})
            finally:
                server.shutdown()
                server.server_close()
                thread.join(timeout=5)


if __name__ == "__main__":
    unittest.main()
