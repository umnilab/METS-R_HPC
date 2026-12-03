"""Snapshot cadence and geographic precision, without live simulator servers."""

import json
import math
import struct
import sys
from types import MethodType, ModuleType, SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from demo.scenic_dashboard.support import cosim_runtime
from utils.dashboard.render import render_with_records
from utils.visualization import client as visualization_client, protocol


class ScenicStreamTests(unittest.TestCase):
    def arguments(self, **overrides):
        values = dict(viz_stream_port=8765, viz_stream_host="127.0.0.1",
                      metsr_client_timestep=0.05, timestep=0.05, render_every=2,
                      viz_coord_scale=10_000_000)
        values.update(overrides)
        return SimpleNamespace(**values)

    def test_current_and_legacy_clients_receive_render_cadence_and_precision(self):
        for legacy in (False, True):
            with self.subTest(legacy=legacy):
                client = SimpleNamespace()
                client.start_viz = (lambda: None) if legacy else MethodType(
                    visualization_client.VisualizationMixin.start_viz, client)
                with patch.object(cosim_runtime.scenic_runtime, "patch_metsr_client_viz_compat"), \
                        patch.object(cosim_runtime, "_start_viz_with_port_fallback",
                                     return_value={"url": "ws://localhost:8765"}) as start:
                    cosim_runtime._start_stream(client, self.arguments())
                settings = start.call_args.args[1]
                self.assertEqual(settings["tick_interval"], 2)
                self.assertEqual(settings["step_size"], .05)
                self.assertEqual(settings["coord_scale"], 10_000_000)
                self.assertTrue(settings["include_links"])

    def test_cadence_converts_scenic_steps_to_metsr_ticks_and_preserves_old_defaults(self):
        for args, interval in (
            (self.arguments(render_every=4, metsr_client_timestep=.1), 2),
            (SimpleNamespace(viz_stream_port=8765, viz_stream_host="localhost",
                             metsr_client_timestep=.05), 1),
        ):
            with self.subTest(args=args):
                client = SimpleNamespace(start_viz=lambda step_size=None: None)
                with patch.object(cosim_runtime.scenic_runtime, "patch_metsr_client_viz_compat"), \
                        patch.object(cosim_runtime, "_start_viz_with_port_fallback",
                                     return_value={}) as start:
                    cosim_runtime._start_stream(client, args)
                settings = start.call_args.args[1]
                self.assertEqual(settings["tick_interval"], interval)
                if not hasattr(args, "viz_coord_scale"):
                    self.assertEqual(settings["coord_scale"], 100000)

    def test_manifest_and_wire_keep_centimetre_precision_without_larger_packets(self):
        # Exercise the real start_viz/render encoder while all network and
        # thread entry points are replaced. This also checks kwargs forwarding
        # through the port-fallback helper used by the demo.
        client = visualization_client.VisualizationMixin()
        client.sim_folder = None
        client._initialize_visualization()
        client._wait_for_viz_stream_server = Mock()
        client.query_road = Mock(return_value={"roadIds": [], "data": []})
        client.query_zone = Mock()
        client.query_chargingStation = Mock()
        record = dict(vehicleId=17, vehicleClass=0, x=-87.123456789,
                      y=40.123456789, prevX=-87.123457219, prevY=40.123455749,
                      speed=1.2, bearing=12)
        client.query_visualization_vehicles = Mock(return_value=[record])
        client.query_active_roads = Mock(return_value={"roadIds": []})
        client.query_tick = Mock(side_effect=[2, 4])
        server_module = ModuleType("websockets.sync.server")
        server_module.serve = Mock()
        with patch.dict(sys.modules, {"websockets.sync.server": server_module}), \
                patch.object(visualization_client.threading, "Thread"), \
                patch.object(cosim_runtime.scenic_runtime, "patch_metsr_client_viz_compat"):
            cosim_runtime._start_stream(client, self.arguments())
        manifest = client.viz_stream_manifest
        self.assertEqual(manifest["coordScale"], 10_000_000)
        self.assertEqual(manifest["tickInterval"], 2)
        self.assertEqual(manifest["stepSize"], .05)
        websocket = Mock()
        client.viz_stream_clients = [websocket]
        for tick in (2, 4):
            result = client.render(client_wait_timeout=0)
            self.assertEqual(result["tick"], tick)
            packet = websocket.send.call_args.args[0]
            magic, version, scale, origin_x, origin_y, interval, _ = struct.unpack_from(
                ">4siiddii", packet)
            self.assertEqual((magic, version, scale, interval), (b"MRTB", 9, 10_000_000, 2))
            self.assertEqual(struct.unpack_from(">i", packet, 36)[0], tick)
            # v9 header, fifteen scalar frame fields, first vehicle-group count.
            offset = struct.calcsize(">4siiddii") + 15 * 4
            self.assertEqual(struct.unpack_from(">i", packet, offset)[0], 1)
            vehicle_id, x0, y0, x1, y1 = struct.unpack_from(">iiiii", packet, offset + 4)
            self.assertEqual(vehicle_id, 17)
            for (x, y), (expected_x, expected_y) in (
                ((x0, y0), (record["prevX"], record["prevY"])),
                ((x1, y1), (record["x"], record["y"])),
            ):
                longitude_error = (origin_x + x / scale - expected_x) * math.cos(
                    math.radians(expected_y))
                latitude_error = origin_y + y / scale - expected_y
                self.assertLess(math.hypot(longitude_error, latitude_error) * 111_320, .02)
            old_packet, *_ = protocol._viz_chunk([record], tick, 100000, 0, 0, 2, 1)
            self.assertEqual(len(packet), len(old_packet))

    def test_legacy_startup_keeps_renderer_in_sync_with_manifest(self):
        # Scenic's bundled client has a v8 renderer and no step_size argument.
        # Replacing only start_viz advertises v9 while still sending v8 chunks.
        # It also lacks the newer renderer's public query/wait method names.
        client = SimpleNamespace(sim_folder=None, start_viz=lambda: None,
            render=Mock(side_effect=AssertionError("Legacy v8 renderer used with a v9 manifest")),
            _viz_stream_no_client_error=lambda timeout: "No viewer connected")
        visualization_client.VisualizationMixin._initialize_visualization(client)
        client._wait_for_viz_stream_server = Mock()
        client.query_road = Mock(return_value={"roadIds": [], "data": []})
        client.query_zone = client.query_chargingStation = Mock()
        client.query_active_roads = Mock(return_value={"roadIds": []})
        client.query_on_road_vehicles = Mock(return_value={"privateVehicleIds": [17]})
        client.query_cosim_vehicle = Mock(return_value={"data": []})
        record = dict(vehicleId=17, vehicleClass=3, isPrivate=True,
                      x=-87.123456789, y=40.123456789, speed=5., roadId=123)
        client.query_vehicle = Mock(return_value={"data": [record]})
        client.query_tick = Mock(side_effect=[2, 4, 0])
        server_module = ModuleType("websockets.sync.server")
        server_module.serve = Mock()
        with patch.dict(sys.modules, {"websockets.sync.server": server_module}), \
                patch.object(visualization_client.threading, "Thread"), \
                patch.object(cosim_runtime.scenic_runtime, "patch_metsr_client_viz_compat"):
            cosim_runtime._start_stream(client, self.arguments())

        with self.assertRaisesRegex(RuntimeError, "No viewer connected"):
            client.render(client_wait_timeout=0)
        websocket = Mock()
        client.viz_stream_clients = [websocket]
        for tick in (2, 4, 0):
            client.query_vehicle.reset_mock()
            records = None if tick == 2 else [record]
            result = render_with_records(client, network_records=records, transform_coords=False)
            self.assertEqual((result["tick"], result["vehicle_count"]), (tick, 1))
            self.assertEqual(client.query_vehicle.call_count, 1 if tick == 2 else 0)
            packet = websocket.send.call_args.args[0]
            self.assertEqual(struct.unpack_from(">i", packet, 4)[0], client.viz_stream_manifest["version"])
            expected, *_ = protocol._viz_chunk([record], tick, 10_000_000, 0, 0, 2, 1)
            self.assertEqual(packet, expected)

        # A trial clock rewind must resend the same schema before its new frame.
        messages = [json.loads(call.args[0]) for call in websocket.send.call_args_list
                    if isinstance(call.args[0], str)]
        self.assertEqual([message["type"] for message in messages],
                         ["chunkMeta", "chunkMeta", "reset", "manifest", "chunkMeta"])
        self.assertEqual(messages[-2]["manifest"], client.viz_stream_manifest)


if __name__ == "__main__":
    unittest.main()
