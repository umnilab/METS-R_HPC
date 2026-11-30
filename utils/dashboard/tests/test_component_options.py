"""Exercise shared dashboard components with application-specific options."""
from contextlib import nullcontext
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from utils.dashboard.panels import PanelVisibility
from utils.dashboard import profiling
from utils.dashboard.traffic import traffic_parameters
from utils.dashboard.v2x import V2XCollector, V2X_BACKENDS


class PanelOptionsTests(unittest.TestCase):
    def test_custom_panels_read_their_own_file_and_retain_last_complete_state(self):
        with tempfile.TemporaryDirectory() as temporary:
            controls = PanelVisibility(temporary, {"map": False}, keys=("map", "camera"),
                                       filename="controls.json", interval_s=0)
            self.assertEqual(controls.refresh(), {"map": False, "camera": True})
            path = Path(temporary) / "controls.json"
            path.write_text(json.dumps({"map": True, "camera": False}))
            self.assertEqual(controls.refresh(), {"map": True, "camera": False})
            path.write_text(json.dumps({"map": False}))
            self.assertEqual(controls.refresh(), {"map": True, "camera": False})
            self.assertFalse((Path(temporary) / "dashboard_panels.json").exists())

    def test_explicit_path_needs_no_session_directory(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "views.json"
            path.write_text(json.dumps({"chart": False}))
            controls = PanelVisibility(path=path, keys=("chart",))
            self.assertFalse(controls.enabled("chart"))

    def test_ambiguous_keys_and_non_boolean_defaults_are_rejected(self):
        for keys in ((), ("map", "map"), ("",), "map"):
            with self.subTest(keys=keys), self.assertRaises(ValueError):
                PanelVisibility("unused", keys=keys)
        with self.assertRaisesRegex(ValueError, "booleans"):
            PanelVisibility("unused", {"map": "false"}, keys=("map",))


class TrafficRegionTests(unittest.TestCase):
    def test_same_map_supports_two_caller_selected_centers(self):
        # The geometry is deliberately unrelated to the demonstration maps.
        network = '''<net><location netOffset="100,200"/>
          <edge id="a" type="highway"><lane id="a_0" width="2"
            shape="102,202 108,208"><param key="origId" value="west_1"/></lane></edge>
          <edge id="b" type="highway"><lane id="b_0" width="2"
            shape="122,202 128,208"><param key="origId" value="east_1"/></lane></edge>
        </net>'''
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "map.net.xml"
            path.write_text(network)
            west = traffic_parameters(path, "to_city_center", bounds=(0, 0, 10, 10))
            east = traffic_parameters(path, "to_city_center", bounds=(20, 0, 30, 10))
            self.assertEqual(west, {"traffic_origin_roads": ("east",),
                                    "traffic_destination_roads": ("west",)})
            self.assertEqual(east, {"traffic_origin_roads": ("west",),
                                    "traffic_destination_roads": ("east",)})

    def test_invalid_regions_fail_before_reading_the_map(self):
        for bounds in (None, (0, 1, 2), (0, 0, 0, 1), (2, 0, 1, 1),
                       (0, 0, float("inf"), 1), (False, 0, 2, 1)):
            with self.subTest(bounds=bounds), self.assertRaisesRegex(ValueError, "bounds"):
                traffic_parameters("nonexistent.net.xml", "uniform", bounds=bounds)


class V2XPrefixTests(unittest.TestCase):
    def test_message_namespace_reaches_bridge_requests_and_artifacts(self):
        options = dict(backend="abstract", host="unused", port=1,
                       connect_timeout_s=1, request_timeout_s=1,
                       max_vehicles=2, max_messages=2, traffic_mode="all_pairs")
        records = [dict(vehicleId=identity, x=float(identity), y=0, speed=1, bearing=90,
                        private_veh=True) for identity in (1, 2)]
        for prefix in (None, "research"):
            with self.subTest(prefix=prefix), tempfile.TemporaryDirectory() as temporary:
                bridge = SimpleNamespace(connect=Mock(), close=Mock(), sync_tick=Mock(
                    return_value=dict(backend_implementation=V2X_BACKENDS["abstract"],
                                      received_bsms=[], link_metrics=[])))
                kwargs = {} if prefix is None else {"message_prefix": prefix}
                collector = V2XCollector(options, client=bridge, **kwargs)
                path = Path(temporary) / "v2x.jsonl"
                try:
                    collector.start_run(path, SimpleNamespace(run_number=7, round_number=1,
                                                              phase="study", seed=11))
                    collector.sample(None, .1, network_records=records)
                    messages = bridge.sync_tick.call_args.kwargs["bsm_messages"]
                    expected = [f"{prefix or 'dashboard'}:7:0:{index}" for index in range(2)]
                    self.assertEqual([message["message_id"] for message in messages], expected)
                finally:
                    collector.close()
                logged = [json.loads(line) for line in path.read_text().splitlines()]
                tick = next(row for row in logged if row["type"] == "tick")
                self.assertEqual([message["message_id"] for message in tick["transmitted_bsms"]], expected)

    def test_empty_message_prefix_is_rejected_before_connection(self):
        bridge = SimpleNamespace(connect=Mock())
        with self.assertRaisesRegex(ValueError, "message_prefix"):
            V2XCollector({}, client=bridge, message_prefix=" ")
        bridge.connect.assert_not_called()


class ProfileOptionsTests(unittest.TestCase):
    def test_custom_label_reaches_sampler_metadata_and_text_report(self):
        session = SimpleNamespace(root_frame=Mock(return_value=None), sample_count=0,
                                  duration=.01, save=Mock())
        profiler = SimpleNamespace(start=Mock(), stop=Mock(return_value=session),
                                   last_session=session, output_text=Mock(return_value="tree"),
                                   output_html=Mock(return_value="<html>profile</html>"))
        engine = SimpleNamespace(__version__="test", Profiler=Mock(return_value=profiler))
        callback = Mock(return_value=0)
        with tempfile.TemporaryDirectory() as temporary, \
                patch.object(profiling, "_dependencies", return_value=engine), \
                patch.object(profiling, "_instrument_carla", return_value=nullcontext()), \
                patch.object(profiling, "_save_session"):
            result = profiling.run_profiled_batch({"profiling": {"enabled": True}},
                                                  temporary, callback, label="Research viewer")
            self.assertEqual(result, 0)
            callback.assert_called_once_with()
            profiler.start.assert_called_once_with(target_description="Research viewer experiment batch")
            folder = Path(temporary) / "profiling"
            self.assertTrue((folder / "report.txt").read_text().startswith("Research viewer - "))
            self.assertEqual(json.loads((folder / "summary.json").read_text())["label"],
                             "Research viewer")

    def test_shared_module_categories_and_historical_profiles_are_recognized(self):
        cases = (("/repo/utils/dashboard/metrics.py", "sample", "Dashboard"),
                 ("/repo/utils/dashboard/v2x.py", "sample", "V2X"),
                 ("/repo/utils/dashboard/bridge_process.py", "start", "V2X"),
                 ("/repo/utils/dashboard/traffic.py", "traffic_parameters", "Scenic"),
                 ("/repo/utils/dashboard/profiling.py", "_carla_native_call", "CARLA"))
        for path, function, category in cases:
            with self.subTest(path=path):
                self.assertEqual(profiling._category((path, 1, function)), category)


if __name__ == "__main__":
    unittest.main()
