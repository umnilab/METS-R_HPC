"""Offline integration checks for autopilot, local videos and real V2X logs."""
from contextlib import ExitStack
import json
from pathlib import Path
import tempfile
from types import MethodType, SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import numpy as np

from demo.scenic_dashboard import main as scenic_dashboard
from demo.scenic_dashboard.support import experiment_runner as scenic_runner
from utils.dashboard.recording import RunVideoRecorder
from utils.dashboard.v2x import (
    V2XCollector, V2X_BACKENDS, query_network_vehicles,
)
from demo.scenic_dashboard.tests._module_overrides import override_modules


def spec(number=1):
    return scenic_runner.RunSpec(number, 1, 33, None, False, "scenario", "none", "none")


class StreamManifestTests(unittest.TestCase):
    def test_demo_stream_uses_metsr_timestep_for_current_and_legacy_clients(self):
        from demo.scenic_dashboard.support import cosim_runtime
        from utils.visualization.client import VisualizationMixin

        args = SimpleNamespace(viz_stream_port=8765, viz_stream_host="localhost",
                               metsr_client_timestep=0.05, timestep=0.01)
        for legacy in (False, True):
            with self.subTest(legacy=legacy):
                client = SimpleNamespace()
                client.start_viz = (lambda: None) if legacy else MethodType(
                    VisualizationMixin.start_viz, client)
                with patch.object(cosim_runtime.scenic_runtime, "patch_metsr_client_viz_compat"), \
                        patch.object(cosim_runtime, "_start_viz_with_port_fallback",
                                     return_value={"url": "ws://localhost:8765"}) as start:
                    self.assertEqual(cosim_runtime._start_stream(client, args), "ws://localhost:8765")
                self.assertIs(client.start_viz.__func__, VisualizationMixin.start_viz)
                self.assertEqual(start.call_args.args[1]["step_size"], 0.05)
                # Road Speed uses the manifest dictionary and link samples;
                # vehicle trajectories alone leave every road grey.
                self.assertTrue(start.call_args.args[1]["include_links"])


class RecordingTests(unittest.TestCase):
    def codec(self, opened=True):
        writers = []

        def writer(*args):
            stream = Mock()
            stream.isOpened.return_value = opened
            writers.append(stream)
            return stream

        codec = SimpleNamespace(
            VideoWriter=Mock(side_effect=writer), VideoWriter_fourcc=Mock(return_value=123),
            IMREAD_COLOR=1, imdecode=Mock(return_value=np.zeros((48, 64, 3), dtype=np.uint8)),
        )
        return codec, writers

    def test_video_uses_simulation_time_and_records_holds_and_source_frames(self):
        codec, writers = self.codec()
        with tempfile.TemporaryDirectory() as directory:
            recorder = RunVideoRecorder(Path(directory) / "run", 10, cv2_module=codec)
            views = {"camera/front": ("Attacked ego image", b"png1", 100),
                     "birdseye": ("Bird's-eye", b"png2", 99)}
            recorder.capture(.1, views)
            recorder.capture(.11, views)  # Same output time slot: no double encoding.
            recorder.capture(.4, {"camera/front": ("Attacked ego image", b"png3", 106),
                                  "birdseye": ("Bird's-eye", b"png2", 99)})
            recorder.close()
            recorder.close()
            for writer in writers:
                self.assertEqual(writer.write.call_count, 4)
                writer.release.assert_called_once()
            manifest = json.loads((Path(directory) / "run" / "manifest.json").read_text())
            self.assertTrue(manifest["closed"])
            self.assertEqual(manifest["fps"], 10)
            self.assertEqual(manifest["videos"][0]["duration_s"], .4)
            self.assertEqual(manifest["videos"][0]["start_time_s"], .1)
            frames = [json.loads(line) for line in (Path(directory) / "run" / "frames.jsonl")
                      .read_text().splitlines()]
            front = [frame for frame in frames if frame["view"] == "camera/front"]
            self.assertEqual([frame["source_frame"] for frame in front], [100, 100, 100, 106])
            self.assertEqual([frame["repeated"] for frame in front], [False, True, True, False])
            self.assertEqual([frame["simulation_time_s"] for frame in front], [.1, .2, .3, .4])
            self.assertEqual(codec.imdecode.call_count, 3)

    def test_encoder_failure_is_actionable_and_timing_file_still_finalizes(self):
        codec, writers = self.codec(opened=False)
        with tempfile.TemporaryDirectory() as directory:
            recorder = RunVideoRecorder(Path(directory) / "run", 10, cv2_module=codec)
            with self.assertRaisesRegex(RuntimeError, "MJPEG video output"):
                recorder.capture(.1, {"front": ("Ego", b"png", 1)})
            recorder.close()
            writers[0].release.assert_called_once()
            self.assertTrue(json.loads((recorder.directory / "manifest.json").read_text())["closed"])

    def test_existing_run_directory_is_never_overwritten(self):
        codec, _ = self.codec()
        with tempfile.TemporaryDirectory() as directory:
            with self.assertRaises(FileExistsError):
                RunVideoRecorder(directory, 10, cv2_module=codec)

    def test_changed_attack_payload_for_same_sensor_frame_is_encoded(self):
        codec, writers = self.codec()
        with tempfile.TemporaryDirectory() as directory:
            recorder = RunVideoRecorder(Path(directory) / "run", 10, cv2_module=codec)
            recorder.capture(.1, {"front": ("Ego", b"clean", 5)})
            recorder.capture(.2, {"front": ("Ego", b"attacked", 5)})
            recorder.close()
            self.assertEqual(codec.imdecode.call_count, 2)
            rows = [json.loads(line) for line in (recorder.directory / "frames.jsonl").read_text().splitlines()]
            self.assertEqual([row["repeated"] for row in rows], [False, False])


class NetworkClient:
    """Two ID-zero vehicles in separate ownership classes, plus private ego 2."""
    def __init__(self):
        self.omit = False

    def query_on_road_vehicles(self):
        return dict(status="ok", privateVehicleIds=[0], publicVehicleIds=[0])

    def query_cosim_vehicle(self):
        return dict(status="ok", data=[dict(vehicleId=2, isPrivate=True)])

    def query_vehicle(self, id, private_veh, transform_coords):
        assert transform_coords is True  # Simu5G needs projected metres, never WGS84 degrees.
        return dict(status="ok", data=[] if self.omit else [
            dict(vehicleId=value, x=float(value) * 10, y=20, speed=5, bearing=90)
            for value in id])


class Simu5GTests(unittest.TestCase):
    def options(self):
        return dict(host="localhost", port=9099, connect_timeout_s=1, request_timeout_s=1,
                    every_n_steps=2, max_vehicles=80, max_messages=3, traffic_mode="all_pairs")

    def bridge(self, backend="simu5g_lte_d2d_pc5"):
        return SimpleNamespace(connect=Mock(), close=Mock(), sync_tick=Mock(return_value=dict(
            backend_implementation=backend, received_bsms=[dict(sender_id=1, receiver_id=2)],
            link_metrics=[dict(latency_ms=7.5)],
        )))

    def test_collection_keeps_network_clock_across_runs_and_actual_bridge_results(self):
        bridge = self.bridge()
        with tempfile.TemporaryDirectory() as directory:
            collector = V2XCollector(self.options(), client=bridge)
            try:
                collector.start_run(Path(directory) / "one.jsonl", spec())
                collector.sample(NetworkClient(), .1, ego_vehicle_id=2)
                first = bridge.sync_tick.call_args.kwargs
                self.assertEqual(first["tick"], 0)
                self.assertEqual(first["duration_s"], .1)
                self.assertEqual(len(first["bsm_messages"]), 3)
                self.assertEqual(len({node["vehicle_id"] for node in first["vehicles"]}), 3)
                self.assertEqual(str(first["vehicles"][0]["metsr_vehicle_id"]), "2")
                collector.sample(NetworkClient(), .15, ego_vehicle_id=2)
                self.assertAlmostEqual(bridge.sync_tick.call_args.kwargs["duration_s"], .05)
                collector.start_run(Path(directory) / "two.jsonl", spec(2))
                collector.sample(NetworkClient(), .1, ego_vehicle_id=2)
                second = bridge.sync_tick.call_args.kwargs
                self.assertEqual(second["tick"], 2)
                self.assertNotIn("tx_time_s", second["bsm_messages"][0])
                self.assertAlmostEqual(collector.summary()["bridge_time_s"], .25)
                self.assertEqual(collector.summary()["packets_received"], 1)
            finally:
                collector.close()
            rows = [json.loads(line) for line in (Path(directory) / "one.jsonl").read_text().splitlines()]
            self.assertEqual(rows[0]["network_state"], "continuous_across_runs")
            self.assertEqual(rows[1]["result"]["link_metrics"], [dict(latency_ms=7.5)])
            self.assertEqual(rows[-1]["messages_sent"], 6)
            self.assertEqual(rows[-1]["packets_received"], 2)
            bridge.close.assert_called_once()

    def test_actual_sidecar_clock_is_preserved_and_reused_sidecar_requires_restart(self):
        bridge = self.bridge()
        bridge.sync_tick.return_value.update(tick_start_time_s=0.0, tick_end_time_s=.1)
        with tempfile.TemporaryDirectory() as directory:
            collector = V2XCollector(self.options(), client=bridge)
            try:
                collector.start_run(Path(directory) / "run.jsonl", spec())
                collector.sample(NetworkClient(), .1)
                first = bridge.sync_tick.call_args.kwargs["bsm_messages"][0]
                self.assertNotIn("tx_time_s", first)
                self.assertEqual(collector.summary()["bridge_time_s"], .1)
                self.assertEqual(collector.summary()["bridge_clock_source"], "sidecar")
                bridge.sync_tick.return_value.update(tick_start_time_s=.1, tick_end_time_s=.2)
                collector.sample(NetworkClient(), .2)
                second = bridge.sync_tick.call_args.kwargs["bsm_messages"][0]
                self.assertEqual(second["tx_time_s"], .1)
                self.assertEqual(second["sec_mark"], 100)
            finally:
                collector.close()
        bridge.sync_tick.return_value.update(tick_start_time_s=100.0, tick_end_time_s=100.1)
        with tempfile.TemporaryDirectory() as directory:
            collector = V2XCollector(self.options(), client=bridge)
            try:
                collector.start_run(Path(directory) / "run.jsonl", spec())
                with self.assertRaisesRegex(RuntimeError, "Restart it before"):
                    collector.sample(NetworkClient(), .1)
            finally:
                collector.close()
            rows = [json.loads(line) for line in (Path(directory) / "run.jsonl").read_text().splitlines()]
            self.assertEqual(rows[1]["actual_tick_start_time_s"], 100.)

    def test_capacity_exhaustion_fails_the_run_with_actionable_restart_command(self):
        bridge = self.bridge()
        bridge.sync_tick.return_value["link_metrics"] = [
            dict(drop_reason="simu5g_vehicle_capacity_exhausted", sender_id=1, receiver_id=2)]
        with tempfile.TemporaryDirectory() as directory:
            collector = V2XCollector(self.options(), client=bridge)
            try:
                collector.start_run(Path(directory) / "run.jsonl", spec())
                with self.assertRaisesRegex(RuntimeError, "METSR_SIMU5G_NUM_VEHICLES"):
                    collector.sample(NetworkClient(), .1)
                self.assertEqual(collector.summary()["distinct_bridge_vehicles"], 3)
            finally:
                collector.close()
            self.assertIn("capacity exhausted", (Path(directory) / "run.jsonl").read_text())

    def test_message_limit_preserves_selected_network_vehicles(self):
        options = dict(self.options(), max_messages=1)
        bridge = self.bridge()
        with tempfile.TemporaryDirectory() as directory:
            collector = V2XCollector(options, client=bridge)
            try:
                collector.start_run(Path(directory) / "run.jsonl", spec())
                collector.sample(NetworkClient(), .1)
                request = bridge.sync_tick.call_args.kwargs
                self.assertEqual(len(request["bsm_messages"]), 1)
                self.assertEqual(len(request["vehicles"]), 3)
                self.assertEqual(collector.summary()["distinct_bridge_vehicles"], 3)
            finally:
                collector.close()

    def test_all_four_selected_backends_record_correct_sensor_and_radio_metadata(self):
        metadata = {
            "abstract": ("abstract", "abstract", "analytical_queue_contention"),
            "veins": ("dsrc", "802.11p", "packet_phy_mac"),
            "sim5g_uu": ("cv2x", "5g_nr_uu", "packet_nr_uu"),
            "sim5g_pc5": ("cv2x", "cv2x_pc5", "packet_lte_d2d_multicast"),
        }
        for selector, implementation in V2X_BACKENDS.items():
            with self.subTest(backend=selector), tempfile.TemporaryDirectory() as directory:
                bridge = self.bridge(implementation)
                # Legacy saved require_simu5g=True must not override a user's
                # explicit abstract/Veins backend selection.
                collector = V2XCollector(dict(self.options(), backend=selector), client=bridge)
                try:
                    collector.start_run(Path(directory) / "run.jsonl", spec())
                    collector.sample(NetworkClient(), .1)
                    request = bridge.sync_tick.call_args.kwargs
                    sensor, radio, fidelity = metadata[selector]
                    for message in request["bsm_messages"]:
                        self.assertEqual(message["sensor_type"], sensor)
                        self.assertEqual(message["radio_mode"], radio)
                        self.assertEqual(message["fidelity"], fidelity)
                        self.assertEqual(message["backend_implementation"], implementation)
                    for vehicle in request["vehicles"]:
                        self.assertEqual(vehicle["sensor_type"], sensor)
                    self.assertEqual(collector.summary()["selected_backend"], selector)
                    self.assertEqual(collector.summary()["backend"], implementation)
                finally:
                    collector.close()
                rows = [json.loads(line) for line in (Path(directory) / "run.jsonl").read_text().splitlines()]
                self.assertEqual(rows[0]["selected_backend"], selector)
                self.assertEqual(rows[0]["fidelity"], fidelity)
                self.assertEqual(rows[-1]["requested_backend_implementation"], implementation)

    def test_other_backends_and_missing_implementation_are_never_silent_fallbacks(self):
        for selector, expected in V2X_BACKENDS.items():
            for actual in (*V2X_BACKENDS.values(), "range_fallback", None):
                if actual == expected:
                    continue
                with self.subTest(selected=selector, actual=actual), tempfile.TemporaryDirectory() as directory:
                    options = dict(self.options(), backend=selector, require_simu5g=False)
                    collector = V2XCollector(options, client=self.bridge(actual))
                    try:
                        collector.start_run(Path(directory) / "run.jsonl", spec())
                        with self.assertRaisesRegex(RuntimeError, "Selected V2X backend"):
                            collector.sample(NetworkClient(), .1)
                        self.assertEqual(collector.summary()["steps"], 0)
                    finally:
                        collector.close()

    def test_handshake_mismatch_rejected_before_collection_and_connection_closed(self):
        for selector, implementation in V2X_BACKENDS.items():
            with self.subTest(backend=selector):
                bridge = self.bridge(implementation)
                bridge.bridge_info = dict(backend_implementation="some_other_backend")
                with self.assertRaisesRegex(RuntimeError, "bridge handshake reported"):
                    V2XCollector(dict(self.options(), backend=selector), client=bridge)
                bridge.close.assert_called_once()
                bridge.sync_tick.assert_not_called()

    def test_correct_handshake_does_not_skip_verifying_later_tick_results(self):
        for selector, implementation in V2X_BACKENDS.items():
            with self.subTest(backend=selector), tempfile.TemporaryDirectory() as directory:
                bridge = self.bridge("changed_backend")
                bridge.bridge_info = dict(data=dict(backendImplementation=implementation))
                collector = V2XCollector(dict(self.options(), backend=selector), client=bridge)
                try:
                    self.assertEqual(collector.summary()["backend"], implementation)
                    collector.start_run(Path(directory) / "run.jsonl", spec())
                    with self.assertRaisesRegex(RuntimeError, "bridge tick result reported"):
                        collector.sample(NetworkClient(), .1)
                finally:
                    collector.close()

    def test_omitted_backend_requires_exact_pc5(self):
        options = self.options()
        collector = V2XCollector(options, client=self.bridge())
        try:
            self.assertEqual(collector.selector, "sim5g_pc5")
            self.assertEqual(collector.options["backend"], "sim5g_pc5")
            self.assertEqual(collector.expected_backend, "simu5g_lte_d2d_pc5")
        finally:
            collector.close()
        for invalid in (None, "", "simu5g", "range_fallback", {}, 1):
            with self.subTest(backend=invalid), self.assertRaisesRegex(ValueError, "v2x.backend"):
                V2XCollector(dict(options, backend=invalid), client=self.bridge())

    def test_fresh_sidecar_requirement_only_applies_to_packet_backends(self):
        for selector, implementation in V2X_BACKENDS.items():
            with self.subTest(backend=selector), tempfile.TemporaryDirectory() as directory:
                bridge = self.bridge(implementation)
                bridge.sync_tick.return_value.update(tick_start_time_s=100.0, tick_end_time_s=100.1)
                collector = V2XCollector(dict(self.options(), backend=selector), client=bridge)
                try:
                    collector.start_run(Path(directory) / "run.jsonl", spec())
                    if selector == "abstract":
                        collector.sample(NetworkClient(), .1)
                        self.assertEqual(collector.summary()["bridge_time_s"], 100.1)
                    else:
                        with self.assertRaisesRegex(RuntimeError, "Restart it before"):
                            collector.sample(NetworkClient(), .1)
                finally:
                    collector.close()

    def test_incomplete_network_states_do_not_silently_become_empty_collection(self):
        client = NetworkClient()
        client.omit = True
        with self.assertRaisesRegex(ValueError, "Incomplete vehicle states"):
            query_network_vehicles(client)

    def test_failed_connection_is_closed(self):
        bridge = self.bridge()
        bridge.connect.side_effect = RuntimeError("unreachable bridge")
        with self.assertRaisesRegex(RuntimeError, "unreachable"):
            V2XCollector(self.options(), client=bridge)
        bridge.close.assert_called_once()


class AutopilotTests(unittest.TestCase):
    def test_compile_uses_native_autopilot_without_pcla_vehicle_profile(self):
        config = scenic_dashboard.default_config()
        config["scenic"].update(ego_controller="autopilot", pcla_agent="lmdrive", security_scenario="none")
        with patch.object(scenic_runner, "control_profile", side_effect=AssertionError("PCLA profile accessed")):
            params = scenic_runner.compile_parameters(config, spec(), Path("run"))
        self.assertEqual(params["ego_controller"], "autopilot")
        self.assertIsNone(params["ego_blueprint"])

    def test_autopilot_batch_finishes_without_importing_pcla(self):
        self.run_autopilot_batch(live_visuals=True)

    def test_autopilot_without_visuals_finishes_without_importing_pcla(self):
        self.run_autopilot_batch(live_visuals=False)

    def run_autopilot_batch(self, *, live_visuals):
        from scenic_integration import controllers
        from demo.scenic_dashboard import support as package
        scenario = SimpleNamespace(generate=Mock(return_value=(object(), None)))
        compiler = Mock(return_value=scenario)
        simulator = SimpleNamespace(
            world=Mock(), metsr_client=Mock(),
            simulate=Mock(return_value=SimpleNamespace(result=SimpleNamespace(records={}))),
            destroy=Mock(),
        )
        constructor = Mock(return_value=simulator)
        cosim_runtime = SimpleNamespace(
            RunRuntime=SimpleNamespace(_carla_module=Mock(return_value=object())),
            scenic_runtime=SimpleNamespace(wsl_windows_host=Mock(), write_scenic_records=Mock()),
            _simulator_kwargs=lambda args, cls, output: {},
            _verify_carla_opendrive=Mock(), _start_stream=Mock(return_value="ws://localhost:1234"),
            discover_stop_signs=Mock(),
        )
        runtimes = []

        class Observer:
            def __init__(self, args, trial, *ignored):
                self.args, self.spec = args, trial
                self.summary = None
                self.closed = False
                runtimes.append(self)

            def finish(self, status="finished", error=""):
                self.summary = dict(status=status, error=error, run=self.spec.run_number,
                                    phase=self.spec.phase, congestion_score_s=0)
                return self.summary

            def close(self):
                self.closed = True

        modules = {
            "scenic": SimpleNamespace(setDebuggingOptions=Mock(), scenarioFromFile=compiler),
            "scenic.core.utils": SimpleNamespace(setSeed=Mock()),
            "scenic.simulators.cosim": SimpleNamespace(CosimSimulator=constructor,
                simulator=SimpleNamespace(CosimSimulation=object(), runtime_utils=object())),
        }
        with tempfile.TemporaryDirectory() as directory, ExitStack() as stack:
            config = scenic_dashboard.default_config()
            config["performance"]["live_visuals"] = live_visuals
            config["scenic"].update(ego_controller="autopilot", security_scenario="none", mobility_demand_rate=0)
            config["connection"]["pcla_dir"] = "missing-pcla-directory"
            for key in ("opendrive_map", "sumo_map"):
                path = Path(directory) / key
                path.touch()
                config["connection"][key] = str(path)
            stack.enter_context(override_modules(modules))
            stack.enter_context(patch.object(package, "cosim_runtime", cosim_runtime, create=True))
            import_pcla = stack.enter_context(patch.object(controllers, "_import_pcla",
                                                           side_effect=AssertionError("PCLA imported")))
            for module, function in (("bubble_index", "install_bubble_index"),
                                     ("bubble_mapping", "install_bubble_mapping"),
                                     ("network_cache", "install_network_cache"),
                                     ("geometry_cache", "install_geometry_cache"),
                                     ("spawn_lookup", "install_spawn_lookup"),
                                     ("polygon_sampling", "install_polygon_sampling")):
                stack.enter_context(patch(f"scenic_integration.{module}.{function}", return_value=Mock()))
            stack.enter_context(patch.object(scenic_runner, "probe_carla_connection", return_value=dict(
                resolved_host="127.0.0.1", town_map="Town12")))
            stack.enter_context(patch.object(scenic_runner, "configure_metsr_boundary_api"))
            routing = stack.enter_context(patch(
                "demo.scenic_dashboard.support.town12_traffic.install_destination_routing", return_value=Mock()))
            dashboard_factory = Mock()
            stack.enter_context(patch.object(scenic_runner, "_runtime_types", return_value=(dashboard_factory, Observer)))
            stack.enter_context(patch.object(scenic_runner, "_install_native_hooks", return_value=Mock()))
            stack.enter_context(patch("builtins.print"))
            self.assertEqual(scenic_runner.run_batch(config, Path(directory) / "session"), 0)
            import_pcla.assert_not_called()
            simulator.simulate.assert_called_once()
            self.assertTrue(runtimes[0].closed)
            self.assertEqual(compiler.call_args.kwargs["params"]["ego_controller"], "autopilot")
            simulator.destroy.assert_called_once()
            routing.assert_called_once_with()
            routing.return_value.assert_called_once_with()
            if not live_visuals:
                dashboard_factory.assert_not_called()
                cosim_runtime._start_stream.assert_not_called()
                self.assertTrue((Path(directory) / "session/results.csv").is_file())


class ObserverArtifactTests(unittest.TestCase):
    @staticmethod
    def observer_class():
        # Building the adapter classes needs no simulator or dashboard imports.
        return scenic_runner._runtime_types(SimpleNamespace(ScenicDashboard=object, RunRuntime=object))[1]

    def test_recording_uses_displayed_post_attack_snapshots_and_overhead_source_ids(self):
        observer = self.observer_class()
        recorder = Mock()
        recorder.due.return_value = True
        runtime = SimpleNamespace(
            args=SimpleNamespace(timestep=.05), stats=SimpleNamespace(steps=4), recorder=recorder,
            _update_camera=Mock(),
            camera_views={"rgb_front": ("Agent input after patch", b"actual-attacked-image", 51)},
            panel=SimpleNamespace(latest_camera=object(), latest_camera_frame=52),
            overhead_png=b"ego-overhead",
            _birdseye_recording_snapshot=(b"ego-overhead", 52),
        )
        actor = object()
        observer._record_video(runtime, actor)
        runtime._update_camera.assert_called_once_with(actor)
        recorder.capture.assert_called_once_with(.2, {
            "rgb_front": ("Agent input after patch", b"actual-attacked-image", 51),
            "birdseye": ("Ego bird's-eye view", b"ego-overhead", 52),
        })

    def test_cleanup_flushes_final_v2x_interval_and_closes_every_resource_on_error(self):
        observer = self.observer_class()
        collector = Mock()
        collector.sample.side_effect = RuntimeError("sidecar disconnected at final frame")
        tap, panel, recorder, metrics = Mock(), Mock(), Mock(), Mock()
        simulation = SimpleNamespace(metsr_client=object())
        runtime = SimpleNamespace(
            closed=False, recorder=recorder, v2x_collector=collector, _v2x_failed=False,
            stats=SimpleNamespace(steps=3), args=SimpleNamespace(timestep=.05),
            simulation=simulation, ego_vehicle_id=42, _owns_tap=True, tap=tap, panel=panel,
            _release_teardown=Mock(), network_metrics=metrics, _publish_network_metrics=Mock(),
            summary={}, _save_artifact_summary=Mock(),
        )
        runtime._sample_network_metrics = observer._sample_network_metrics.__get__(runtime, observer)
        with self.assertRaisesRegex(RuntimeError, "final frame"):
            observer.close(runtime)
        self.assertTrue(runtime.closed)
        self.assertAlmostEqual(collector.sample.call_args.args[1], .15)
        collector.finish_run.assert_called_once()
        recorder.close.assert_called_once()
        tap.close.assert_called_once()
        panel.close.assert_called_once()
        runtime._release_teardown.assert_called_once()
        metrics.sample.assert_called_once_with(simulation.metsr_client, 3 * .05, ego_speed_mps=None)
        runtime._publish_network_metrics.assert_called_once()
        runtime._save_artifact_summary.assert_called_once_with({})
        observer.close(runtime)
        recorder.close.assert_called_once()

    def test_selected_stop_with_non_rgb_policy_still_has_observer_front_camera(self):
        class Base:
            def _update_camera(self, actor):
                self.overhead_png = b"overhead"
                self.camera_views = {}

        cosim_runtime = SimpleNamespace(ScenicDashboard=object, RunRuntime=Base,
                                image_array_to_png=lambda pixels: pixels,
                                scenic_runtime=SimpleNamespace(_CarlaSensorState=lambda actors: actors))
        observer_class = scenic_runner._runtime_types(cosim_runtime)[1]
        runtime = object.__new__(observer_class)
        runtime.spec = SimpleNamespace(candidate=object())
        runtime.tap = SimpleNamespace(camera_specs=[], snapshots=lambda: {})
        runtime.panel = Mock(vehicle_camera_enabled=False, latest_vehicle_camera=object(),
                             latest_vehicle_camera_frame=51, latest_camera_snapshot=None,
                             latest_vehicle_camera_snapshot=SimpleNamespace(
                                 pixels=b"ego-observer-image", frame=51))
        runtime.panel.vehicle_camera_snapshot_png.side_effect = lambda snapshot: snapshot.pixels
        runtime.dashboard = Mock()
        actor = SimpleNamespace(id=10)
        runtime._update_camera(actor)
        self.assertTrue(runtime.panel.vehicle_camera_enabled)
        self.assertEqual(runtime.panel.ensure_sensors.call_count, 2)
        runtime.panel.ensure_sensors.assert_called_with({"10": actor}, preferred_vehicle_ids=["10"])
        self.assertEqual(runtime.camera_views["ego_front"], ("Ego front camera", b"ego-observer-image", 51))
        runtime.panel.latest_vehicle_camera_frame = 52
        runtime.panel.latest_vehicle_camera_snapshot = SimpleNamespace(pixels=b"next-ego-image", frame=52)
        runtime._update_camera(actor)
        self.assertEqual(runtime.camera_views["ego_front"][1:], (b"next-ego-image", 52))
        runtime.dashboard.configure_camera_views.assert_called_once()


if __name__ == "__main__":
    unittest.main()
