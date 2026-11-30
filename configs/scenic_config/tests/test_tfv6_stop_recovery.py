"""Bounded stop recovery keeps native emergency checks and sensor inputs intact."""
import ast
from collections import deque
from copy import deepcopy
from dataclasses import dataclass
import importlib.util
import logging
import json
import math
import numbers
import os
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch


_ROOTS = [Path(value) for value in (os.environ.get("PCLA_HOME"), "D:/git/PCLA", "/mnt/d/git/PCLA") if value]
_LEAD = next((root / "pcla_agents/transfuserv6/lead" for root in _ROOTS
              if (root / "pcla_agents/transfuserv6/lead/inference/sensor_agent.py").is_file()),
             Path("missing_tfv6_source"))
_AVAILABLE = _LEAD.is_dir() and importlib.util.find_spec("numpy")


def _native_nodes(path, names):
    """Execute only the installed native functions/classes, never model imports."""
    tree = ast.parse(path.read_text(encoding="utf-8"))
    nodes = [node for node in tree.body if getattr(node, "name", None) in names]
    for parent in nodes:
        for node in ast.walk(parent):
            if isinstance(node, (ast.FunctionDef, ast.ClassDef)):
                # Keep the identity type-check decorator location so inspect
                # sees the complete native function for the source guard.
                node.decorator_list = [decorator for decorator in node.decorator_list
                                       if isinstance(decorator, ast.Name) and decorator.id == "beartype"]
            if isinstance(node, ast.FunctionDef):
                node.returns = None
                for arg in (*node.args.posonlyargs, *node.args.args, *node.args.kwonlyargs):
                    arg.annotation = None
    module = ast.fix_missing_locations(ast.Module(body=nodes, type_ignores=[]))
    import numpy as np
    namespace = dict(np=np, deepcopy=deepcopy, deque=deque, LOG=logging.getLogger(__name__),
                     beartype=lambda value: value)
    exec(compile(module, str(path), "exec"), namespace)
    return namespace


def _native_agent_fixture(utility, *, mutate_step=False):
    """Compile real methods into minimal classes, retaining super's closure."""
    paths = [(_LEAD / "common/base_agent.py", "BaseAgent", {"tick"}),
             (_LEAD / "inference/sensor_agent.py", "SensorAgent", {"tick", "run_step"})]
    namespace = dict(beartype=lambda value: value,
                     torch=SimpleNamespace(inference_mode=lambda: (lambda value: value)),
                     common_utils=utility)
    for path, name, methods in paths:
        tree = ast.parse(path.read_text(encoding="utf-8"))
        cls = next(node for node in tree.body if isinstance(node, ast.ClassDef) and node.name == name)
        cls.body = [node for node in cls.body if isinstance(node, ast.FunctionDef) and node.name in methods]
        cls.bases = [ast.Name(id="BaseAgent", ctx=ast.Load())] if name == "SensorAgent" else []
        cls.decorator_list = []
        for node in cls.body:
            node.returns = None
            for arg in (*node.args.posonlyargs, *node.args.args, *node.args.kwonlyargs):
                arg.annotation = None
            if mutate_step and name == "SensorAgent" and node.name == "run_step":
                increment = next(item for item in node.body if isinstance(item, ast.AugAssign))
                increment.value = ast.copy_location(ast.Constant(value=2), increment.value)
        exec(compile(ast.fix_missing_locations(ast.Module(body=[cls], type_ignores=[])),
                     str(path), "exec"), namespace)
    return namespace["SensorAgent"]()


def _native_box_type():
    """Use the installed frozen dataclass, without importing a GPU model."""
    path = _LEAD / "tfv6/center_net_decoder.py"
    tree = ast.parse(path.read_text(encoding="utf-8"))
    node = next(node for node in tree.body if isinstance(node, ast.ClassDef)
                and node.name == "PredictedBoundingBox")
    future = ast.parse("from __future__ import annotations").body[0]
    namespace = dict(__name__=__name__, dataclass=dataclass, beartype=lambda value: value,
                     math=math, numbers=numbers)
    exec(compile(ast.fix_missing_locations(ast.Module(body=[future, node], type_ignores=[])),
                 str(path), "exec", dont_inherit=True), namespace)
    return namespace["PredictedBoundingBox"]


@unittest.skipUnless(_AVAILABLE, "Installed TFv6 source and NumPy required")
class RecoveryTests(unittest.TestCase):
    def setUp(self):
        import numpy as np
        from scenic_integration import tfv6_stop_recovery as adapter
        self.np, self.adapter = np, adapter
        native = _native_nodes(_LEAD / "inference/sensor_agent.py", {"ForceMovePostProcessor"})
        transforms = _native_nodes(_LEAD / "common/common_utils.py",
                                  {"euler_deg_to_mat", "lidar_to_ego_coordinate"})
        self.transform = transforms["lidar_to_ego_coordinate"]
        extent_x, extent_y = 2.4508416652679443, 1.0641621351242065
        self.config = SimpleNamespace(
            ego_extent_x=extent_x, ego_extent_y=extent_y,
            safety_box_x_min=extent_x, safety_box_x_max=extent_x + 2.5,
            safety_box_y_min=-.8 * extent_y, safety_box_y_max=.8 * extent_y,
            safety_box_z_min=.5, safety_box_z_max=1.5,
            use_two_lidars=True, lidar_pos_1=[0., 0., 2.5], lidar_pos_2=[0., 0., 2.5],
            lidar_rot_1=[0., 0., -90.], lidar_rot_2=[0., 0., -270.],
            detect_boxes=True, carla_leaderboard_mode=True,
        )
        self.settings = SimpleNamespace(sensor_agent_creeping=True,
                                        sensor_agent_stuck_threshold=1100,
                                        sensor_agent_stuck_move_duration=20,
                                        sensor_agent_stuck_throttle=.4,
                                        throttle_modality="target_speed", brake_modality="target_speed",
                                        brake_threshold=.9)
        self.native_lidar = deque([np.array([[10., 10., 1.]])], maxlen=1)
        self.processor = native["ForceMovePostProcessor"](self.config, self.settings, self.native_lidar)
        self.prediction = SimpleNamespace(
            pred_target_speed_scalar=np.array([[0.]]),
            pred_target_speed_distribution=np.array([[.999, .001, 0.]]),
            pred_bounding_box_vehicle_system=[], throttle=0., brake=1.,
        )
        self.tick_original = Mock(side_effect=lambda input_data, vehicle: input_data)
        self.forward_original = Mock(side_effect=lambda data: self.prediction)
        self.agent = SimpleNamespace(
            tick=self.tick_original, closed_loop_inference=SimpleNamespace(
                forward=self.forward_original, config_training=self.config),
            force_move_post_processor=self.processor, training_config=self.config,
            config_expert=deepcopy(self.config), config_closed_loop=self.settings,
            lidar_pc_queue=self.native_lidar,
        )
        self.host = SimpleNamespace(agent_instance=self.agent, cleanup=Mock(return_value="cleaned"))
        self.contract = dict(selector="tfv6_visiononly", fixed_delta_seconds=.05,
                             last_carla_frame=100, stop_completion=dict(
                                 mode="bumper_completion", active=True, completed_stops=1,
                                 completion_latched=True,
                                 last_completion=dict(carla_frame=100, dwell_s=1.)))
        self.contract["sensor_alignment"] = dict(
            mode="frame_aligned", status="installed", last_requested_frame=None, last_delivered_frames={},
            sensor_modes={tag: dict(mode="exact_frame", max_age_frames=0, period_s=.05)
                          for tag in ("lidar1", "lidar2", "rgb_1", "gps", "imu", "speed")})
        self.guard = patch.object(adapter, "_validate_native_contract", return_value=dict(
            lidar_transform=self.transform, source_hashes={"test": "actual_native_force_move_and_transform"}))
        self.guard.start()
        self.addCleanup(self.guard.stop)
        self.restore = None

    def install(self, mode="bounded_creep"):
        # The adapter is installed before the first completed stop. Prime the
        # preceding native control frame, then publish completion as the later
        # stop-adjust wrapper does in the actual processing order.
        completion = self.contract["stop_completion"]
        pending = completion["completed_stops"]
        completion["completed_stops"] = 0
        self.restore = self.adapter.install_tfv6_stop_recovery(self.host, self.contract, mode=mode)
        self.addCleanup(self.restore)
        force_move, stuck = self.processor.force_move, self.processor.stuck_detector
        self.processor.adjust(0., 0., 1.)
        self.processor.force_move, self.processor.stuck_detector = force_move, stuck
        completion["completed_stops"] = pending
        return self.restore

    def raw_batch(self, frame, ego_points=None):
        # Inverse of the actual native transform, including its z-pos/2 offset.
        points = self.np.array([[10., 10., 1.]] if ego_points is None else ego_points, dtype=float).reshape(-1, 3)
        result = {}
        for index in (1, 2):
            yaw = math.radians(getattr(self.config, f"lidar_rot_{index}")[2])
            rotation = self.np.array([[math.cos(yaw), -math.sin(yaw), 0.],
                                     [math.sin(yaw), math.cos(yaw), 0.], [0., 0., 1.]])
            sensor = (points - self.np.array([0., 0., 1.25])) @ rotation
            result[f"lidar{index}"] = (frame, self.np.column_stack((sensor, self.np.ones(len(points)))))
        return result

    def step(self, frame, *, batch=None, forward=True, speed=0., throttle=0., brake=1.):
        self.contract["last_carla_frame"] = frame
        alignment = self.contract.get("sensor_alignment")
        if isinstance(alignment, dict):
            alignment.update(status="aligned", last_requested_frame=frame,
                             last_delivered_frames={tag: frame for tag in alignment["sensor_modes"]})
        if batch is None:
            batch = self.raw_batch(frame)
        tick_result = self.agent.tick(batch, None)
        self.assertIs(tick_result, batch)
        if forward:
            self.assertIs(self.agent.closed_loop_inference.forward(data={}), self.prediction)
        return self.processor.adjust(speed, throttle, brake)

    @property
    def audit(self):
        return self.contract["stop_recovery"]

    def test_valid_completed_stop_starts_one_bounded_native_creep(self):
        self.install()
        self.assertEqual(self.step(101), (.4, 0.))
        self.assertEqual(self.audit["attempted_stops"], 1)
        self.assertEqual(self.audit["started_recoveries"], 1)
        self.assertTrue(self.audit["owned_recovery"])
        self.assertEqual(self.settings.sensor_agent_stuck_threshold, 1100)
        self.assertEqual(self.processor.force_move, 19)
        self.assertEqual(self.audit["last_attempt"]["start_frame"], 101)
        self.assertEqual(self.audit["last_attempt"]["deadline_frame"], 121)

    def test_requires_completed_stop_and_only_immediately_next_frame(self):
        for completion, frame in ((None, 101), (100, 100), (100, 102)):
            with self.subTest(completion=completion, frame=frame):
                self.setUp()
                if completion is None:
                    self.contract["stop_completion"]["completed_stops"] = 0
                    self.contract["stop_completion"]["last_completion"] = None
                self.install()
                self.assertEqual(self.step(frame), (0., 1.))
                self.assertEqual(self.audit["started_recoveries"], 0)

    def test_native_lidar_buffer_and_post_attack_payloads_are_never_modified(self):
        self.install()
        batch = self.raw_batch(101)
        snapshot = {key: value[1].copy() for key, value in batch.items()}
        point_cloud = self.native_lidar[-1]
        self.assertEqual(self.step(101, batch=batch), (.4, 0.))
        self.tick_original.assert_called_once_with(batch, None)
        self.assertIs(self.processor.lidar_buffer, self.native_lidar)
        self.assertIs(self.native_lidar[-1], point_cloud)
        for key, sample in batch.items():
            self.np.testing.assert_array_equal(sample[1], snapshot[key])

    def test_front_point_discarded_by_native_and_filter_blocks_supplemental_guard(self):
        self.install()
        point = self.np.array([[3., 0., 1.]])
        native_mask = ((abs(point[:, 0]) > self.config.ego_extent_x)
                       & (abs(point[:, 1]) > self.config.ego_extent_y))
        self.assertFalse(native_mask[0])
        self.assertEqual(self.step(101, batch=self.raw_batch(101, point)), (0., 1.))
        self.assertEqual(self.audit["started_recoveries"], 0)
        self.assertGreater(self.audit["raw_lidar"]["safety_hits"], 0)

    def test_private_or_filter_removes_ego_interior_only(self):
        self.install()
        self.assertEqual(self.step(101, batch=self.raw_batch(101, [[0., 0., 1.], [10., 10., 1.]])), (.4, 0.))
        self.assertEqual(self.audit["raw_lidar"]["safety_hits"], 0)

    def test_only_ego_returns_do_not_establish_a_clear_exterior_scan(self):
        self.install()
        self.assertEqual(self.step(101, batch=self.raw_batch(101, [[0., 0., 1.]])), (0., 1.))
        self.assertEqual(self.audit["raw_lidar"]["status"], "no_exterior_returns")
        self.assertEqual(self.audit["started_recoveries"], 0)

    def test_missing_stale_empty_and_nonfinite_raw_lidar_refuse_recovery(self):
        for case in ("missing", "stale", "future", "empty", "nonfinite", "badshape"):
            with self.subTest(case=case):
                self.setUp()
                self.install()
                batch = self.raw_batch(101)
                if case == "missing":
                    del batch["lidar2"]
                elif case in ("stale", "future"):
                    batch["lidar2"] = (100 if case == "stale" else 102, batch["lidar2"][1])
                elif case == "empty":
                    batch["lidar2"] = (101, self.np.empty((0, 4)))
                elif case == "nonfinite":
                    batch["lidar2"][1][0, 0] = self.np.nan
                else:
                    batch["lidar2"] = (101, self.np.ones((4,)))
                self.assertEqual(self.step(101, batch=batch), (0., 1.))
                self.assertEqual(self.audit["started_recoveries"], 0)

    def test_fresh_empty_detector_list_is_valid_but_missing_or_stale_is_not(self):
        for case in ("empty", "missing", "stale"):
            with self.subTest(case=case):
                self.setUp()
                self.install()
                if case == "missing":
                    self.prediction.pred_bounding_box_vehicle_system = None
                result = self.step(101, forward=case != "stale")
                self.assertEqual(result, (.4, 0.) if case == "empty" else (0., 1.))
                self.assertEqual(self.audit["started_recoveries"], int(case == "empty"))

    def test_every_nearby_nonstop_class_refuses_recovery(self):
        for clazz in (0, 1, 2, 4, 5, 6, 7, 99):
            with self.subTest(clazz=clazz):
                self.setUp()
                self.install()
                self.prediction.pred_bounding_box_vehicle_system = [SimpleNamespace(
                    x=5., y=2., w=1., h=1., clazz=clazz, norm=math.hypot(5., 2.))]
                self.assertEqual(self.step(101), (0., 1.))
                self.assertEqual(self.audit["started_recoveries"], 0)

    def test_refusal_snapshot_is_bounded_and_survives_later_observations(self):
        self.install()
        self.prediction.pred_bounding_box_vehicle_system = [SimpleNamespace(
            x=5., y=2., w=1., h=1., clazz=0)] * 5000
        self.assertEqual(self.step(101), (0., 1.))
        attempt = self.audit["last_attempt"]
        self.assertEqual(attempt["reason"], "nearby_detection")
        self.assertEqual(attempt["prediction"]["detection_count"], 5000)
        self.assertEqual(attempt["prediction"]["nearby_detection_count"], 5000)
        self.assertEqual(attempt["prediction"]["nearby_classes"], [0])
        self.assertEqual(attempt["raw_lidar"]["status"], "valid")
        self.assertEqual(attempt["raw_lidar"]["safety_hits"], 0)
        self.assertEqual(attempt["alignment"]["status"], "aligned")
        self.assertEqual(attempt["alignment"]["last_requested_frame"], 101)
        snapshot = json.dumps(attempt, allow_nan=False, sort_keys=True)
        self.assertLess(len(snapshot), 2500)
        self.prediction.pred_bounding_box_vehicle_system = []
        self.step(102)
        self.assertEqual(json.dumps(attempt, allow_nan=False, sort_keys=True), snapshot)
        self.assertEqual(self.audit["fresh_prediction"]["detection_count"], 0)

    def test_completed_stop_box_and_distant_vehicle_do_not_count_as_nearby_hazards(self):
        self.install()
        self.prediction.pred_bounding_box_vehicle_system = [
            SimpleNamespace(x=2.6, y=0., w=1., h=1., clazz=3, norm=2.6),
            SimpleNamespace(x=35., y=0., w=1., h=1., clazz=0, norm=35.),
        ]
        self.assertEqual(self.step(101), (.4, 0.))

    def test_actual_native_signed_box_extents_preserve_hazard_screening(self):
        native_box = _native_box_type()
        for width, height, x, expected in ((-2., 3., 35., (.4, 0.)),
                                           (2., -3., 23., (0., 1.)),
                                           (-2., -3., 5., (0., 1.))):
            with self.subTest(width=width, height=height, x=x):
                self.setUp()
                self.install()
                box = native_box(x=x, y=0., w=width, h=height, yaw=.2,
                                 velocity=0., brake=0., clazz=0, score=.9)
                self.prediction.pred_bounding_box_vehicle_system = [box]
                self.assertEqual(self.step(101), expected)
                captured = self.audit["last_attempt"]["prediction"]
                self.assertEqual(captured["status"], "valid")
                self.assertEqual(captured["signed_extent_count"], 1)
                self.assertEqual(captured["first_signed_extent_box"]["type"], "PredictedBoundingBox")
                self.assertEqual(captured["first_signed_extent_box"]["w"], width)
                self.assertEqual(captured["first_signed_extent_box"]["h"], height)
                self.assertIs(self.prediction.pred_bounding_box_vehicle_system[0], box)
                self.assertEqual((box.w, box.h), (width, height))

    @unittest.skipUnless(importlib.util.find_spec("shapely"), "Shapely required for native rectangle proof")
    def test_native_nms_signed_rectangle_has_same_geometry_as_magnitudes(self):
        import shapely
        import shapely.affinity
        from shapely.geometry import Polygon

        namespace = _native_nodes(_LEAD / "inference/inference_utils.py", {"rect_polygon"})
        namespace.update(shapely=shapely, Polygon=Polygon)
        rectangle = namespace["rect_polygon"]
        for width, height in ((-2., 3.), (2., -3.), (-2., -3.)):
            signed = rectangle(23., 2., width, height, .2)
            positive = rectangle(23., 2., abs(width), abs(height), .2)
            self.assertTrue(signed.equals(positive))
            self.assertEqual(math.hypot(width, height), math.hypot(abs(width), abs(height)))

    def test_actual_native_invalid_box_remains_fail_closed_with_bounded_field_evidence(self):
        native_box = _native_box_type()
        for field, value in (("x", float("nan")), ("w", float("inf")), ("clazz", 99)):
            with self.subTest(field=field):
                self.setUp()
                self.install()
                values = dict(x=35., y=0., w=-2., h=3., yaw=0., velocity=0., brake=0., clazz=0, score=.9)
                values[field] = value
                box = native_box(**values)
                self.prediction.pred_bounding_box_vehicle_system = [box]
                self.assertEqual(self.step(101), (0., 1.))
                captured = self.audit["last_attempt"]["prediction"]
                self.assertEqual(captured["status"], "invalid_prediction")
                self.assertEqual(captured["detection_count"], 1)
                self.assertEqual(captured["first_invalid_box"]["invalid_fields"], [field])
                self.assertEqual(captured["first_invalid_box"]["type"], "PredictedBoundingBox")
                self.assertLess(len(json.dumps(captured, allow_nan=False)), 1500)

    def test_invalid_model_target_or_disabled_detector_never_means_clear(self):
        for case in ("nan_target", "missing_target", "disabled_detector", "disabled_leaderboard"):
            with self.subTest(case=case):
                self.setUp()
                self.install()
                if case == "nan_target":
                    self.prediction.pred_target_speed_scalar = self.np.array([[self.np.nan]])
                elif case == "missing_target":
                    self.prediction.pred_target_speed_scalar = None
                elif case == "disabled_detector":
                    self.config.detect_boxes = False
                else:
                    self.config.carla_leaderboard_mode = False
                self.assertEqual(self.step(101), (0., 1.))
                self.assertEqual(self.audit["started_recoveries"], 0)

    def test_native_lidar_emergency_brake_wins_and_ends_recovery_immediately(self):
        self.install()
        self.native_lidar.append(self.np.array([[3., 0., 1.]]))
        for frame in range(101, 121):
            self.assertEqual(self.step(frame), (0., 1.))
        self.assertEqual(self.audit["started_recoveries"], 1)
        self.assertEqual(self.step(121), (0., 1.))
        self.assertEqual(self.processor.force_move, 0)
        self.assertFalse(self.audit["owned_recovery"])
        self.assertEqual(self.audit["last_attempt"]["end_frame"], 101)
        self.assertEqual(self.audit["last_attempt"]["reason"], "native_emergency_brake")

    def test_clear_recovery_ends_after_twenty_native_calls_without_retry(self):
        self.install()
        for frame in range(101, 121):
            self.assertEqual(self.step(frame), (.4, 0.))
        self.assertEqual(self.processor.force_move, 0)
        self.assertFalse(self.audit["owned_recovery"])
        self.assertEqual(self.audit["last_attempt"]["end_frame"], 120)
        self.assertEqual(self.audit["last_attempt"]["reason"], "native_interval_ended")
        for frame in range(121, 125):
            self.assertEqual(self.step(frame), (0., 1.))
        self.assertEqual(self.audit["started_recoveries"], 1)
        self.host.cleanup(destroy_vehicle=False)
        self.assertEqual(self.audit["last_reason"], "native_interval_ended")
        self.assertEqual(self.audit["last_attempt"]["reason"], "native_interval_ended")

    def test_active_recovery_aborts_for_model_recovery_hazard_or_speed(self):
        for case in ("target", "hazard", "speed", "brake"):
            with self.subTest(case=case):
                self.setUp()
                self.install()
                self.assertEqual(self.step(101), (.4, 0.))
                kwargs = {}
                if case == "target":
                    self.prediction.pred_target_speed_scalar = self.np.array([[.1]])
                elif case == "hazard":
                    self.prediction.pred_bounding_box_vehicle_system = [SimpleNamespace(
                        x=4., y=0., w=1., h=1., clazz=1, norm=4.)]
                elif case == "speed":
                    kwargs["speed"] = 1.01
                else:
                    kwargs["brake"] = .5
                self.assertEqual(self.step(102, **kwargs), (0., kwargs.get("brake", 1.)))
                self.assertFalse(self.audit["owned_recovery"])
                self.assertEqual(self.processor.force_move, 0)

    def test_signed_stationary_deadband_matches_completion_at_start_and_during_creep(self):
        # The first value reproduces recovery002's observed signed jitter.
        for speed in (-0.0005239, -.05, .05):
            with self.subTest(speed=speed):
                self.setUp()
                self.install()
                self.assertEqual(self.step(101, speed=speed), (.4, 0.))
                self.assertEqual(self.step(102, speed=speed), (.4, 0.))
                self.assertTrue(self.audit["owned_recovery"])
                self.assertEqual(self.audit["reverse_tolerance_mps"], .05)
                self.assertEqual(self.audit["stationary_start_speed_mps"], .05)
                self.assertEqual(self.audit["last_attempt"]["speed_mps"], speed)

    def test_true_reverse_overspeed_and_nonfinite_speed_abort_with_distinct_reasons(self):
        for speed, reason in ((-.051, "reverse_motion"), (1.00001, "speed_limit"),
                              (float("nan"), "invalid_speed"), (float("inf"), "invalid_speed")):
            with self.subTest(speed=speed):
                self.setUp()
                self.install()
                self.assertEqual(self.step(101), (.4, 0.))
                self.assertEqual(self.step(102, speed=speed), (0., 1.))
                self.assertFalse(self.audit["owned_recovery"])
                self.assertEqual(self.audit["last_attempt"]["reason"], reason)
                self.assertEqual(self.processor.force_move, 0)

    def test_speed_upper_boundary_allows_existing_creep_but_not_stationary_start(self):
        self.install()
        self.assertEqual(self.step(101), (.4, 0.))
        self.assertEqual(self.step(102, speed=1.), (.4, 0.))
        self.assertTrue(self.audit["owned_recovery"])
        for speed, reason in ((-.051, "reverse_motion"), (.051, "not_stationary_at_start"),
                              (1., "not_stationary_at_start")):
            with self.subTest(start_speed=speed):
                self.setUp()
                self.install()
                self.assertEqual(self.step(101, speed=speed), (0., 1.))
                self.assertEqual(self.audit["started_recoveries"], 0)
                self.assertEqual(self.audit["last_reason"], reason)

    def test_duplicate_missing_reversed_or_gapped_clock_cannot_continue(self):
        for frame in (101, None, 100, 103):
            with self.subTest(frame=frame):
                self.setUp()
                self.install()
                self.assertEqual(self.step(101), (.4, 0.))
                self.assertEqual(self.step(frame), (0., 1.))
                self.assertFalse(self.audit["owned_recovery"])
                self.assertEqual(self.processor.force_move, 0)

    def test_refused_attempt_is_not_retried_for_same_completed_stop(self):
        self.install()
        self.prediction.pred_bounding_box_vehicle_system = None
        self.assertEqual(self.step(101), (0., 1.))
        self.prediction.pred_bounding_box_vehicle_system = []
        for frame in range(102, 106):
            self.assertEqual(self.step(frame), (0., 1.))
        self.assertEqual(self.audit["attempted_stops"], 1)
        self.assertEqual(self.audit["started_recoveries"], 0)

    def test_native_general_stuck_recovery_remains_at_1100_threshold(self):
        self.contract["stop_completion"]["completed_stops"] = 0
        self.contract["stop_completion"]["last_completion"] = None
        self.install()
        self.processor.stuck_detector = 1099
        self.assertEqual(self.step(101), (0., 1.))
        self.assertEqual(self.step(102), (.4, 0.))
        self.assertEqual(self.audit["started_recoveries"], 0)
        self.assertEqual(self.settings.sensor_agent_stuck_threshold, 1100)
        self.assertFalse(self.audit["owned_recovery"])

    def test_existing_native_creep_is_not_claimed_or_cleared(self):
        self.processor.force_move = 10
        self.install()
        self.assertEqual(self.step(101), (.4, 0.))
        self.assertEqual(self.processor.force_move, 9)
        self.assertEqual(self.audit["started_recoveries"], 0)
        self.assertFalse(self.audit["owned_recovery"])

    def test_native_failure_identity_and_cleanup_restore_hooks(self):
        original_adjust = self.processor.adjust
        cleanup = self.host.cleanup
        restore = self.install()
        failure = RuntimeError("native inference failed")
        self.forward_original.side_effect = failure
        with self.assertRaises(RuntimeError) as caught:
            self.step(101)
        self.assertIs(caught.exception, failure)
        self.assertEqual(self.host.cleanup(destroy_vehicle=False), "cleaned")
        self.assertIs(self.agent.tick, self.tick_original)
        self.assertIs(self.agent.closed_loop_inference.forward, self.forward_original)
        self.assertEqual(self.processor.adjust, original_adjust)
        cleanup.assert_called_once_with(destroy_vehicle=False)
        restore()

    def test_retained_later_wrappers_are_inert_after_restoration(self):
        restore = self.install()
        wrapped_tick = self.agent.tick
        wrapped_forward = self.agent.closed_loop_inference.forward
        wrapped_adjust = self.processor.adjust
        wrapped_cleanup = self.host.cleanup
        later_tick = lambda *a, **kw: wrapped_tick(*a, **kw)
        later_forward = lambda *a, **kw: wrapped_forward(*a, **kw)
        later_adjust = lambda *a, **kw: wrapped_adjust(*a, **kw)
        later_cleanup = lambda *a, **kw: wrapped_cleanup(*a, **kw)
        self.agent.tick = later_tick
        self.agent.closed_loop_inference.forward = later_forward
        self.processor.adjust = later_adjust
        self.host.cleanup = later_cleanup
        self.assertEqual(self.host.cleanup(destroy_vehicle=False), "cleaned")
        self.assertIs(self.agent.tick, later_tick)
        self.assertIs(self.agent.closed_loop_inference.forward, later_forward)
        self.assertIs(self.processor.adjust, later_adjust)
        self.assertIs(self.host.cleanup, later_cleanup)
        self.assertEqual(self.step(101), (0., 1.))
        self.assertEqual(self.audit["started_recoveries"], 0)
        restore()

    def test_native_default_has_no_model_dependency(self):
        contract = dict(selector="tfv6_visiononly")
        with patch.dict(os.environ, {}, clear=True):
            restore = self.adapter.install_tfv6_stop_recovery(SimpleNamespace(), contract)
        self.assertEqual(contract["stop_recovery"]["mode"], "native")
        restore()

    def test_install_rejects_missing_native_failed_or_restored_alignment(self):
        for case in ("missing", "native", "failed", "restored", "slow_sensor"):
            with self.subTest(case=case):
                self.setUp()
                if case == "missing":
                    del self.contract["sensor_alignment"]
                elif case == "native":
                    self.contract["sensor_alignment"]["mode"] = "native_pcla"
                elif case == "failed":
                    self.contract["sensor_alignment"]["status"] = "failed"
                elif case == "restored":
                    self.contract["sensor_alignment"]["restored"] = True
                else:
                    self.contract["sensor_alignment"]["sensor_modes"]["rgb_1"]["max_age_frames"] = 1
                cleanup, tick = self.host.cleanup, self.agent.tick
                with self.assertRaisesRegex(RuntimeError, "frame_aligned collector"):
                    self.adapter.install_tfv6_stop_recovery(self.host, self.contract, mode="bounded_creep")
                self.assertIs(self.host.cleanup, cleanup)
                self.assertIs(self.agent.tick, tick)

    def test_attempt_and_active_recovery_require_current_complete_aligned_batch(self):
        for active in (False, True):
            for defect in ("stale_camera", "missing_camera", "stale_request", "native_mode", "failed", "restored"):
                with self.subTest(active=active, defect=defect):
                    self.setUp()
                    self.install()
                    if active:
                        self.assertEqual(self.step(101), (.4, 0.))
                    frame = 102 if active else 101
                    # Set up otherwise fresh observations without using step(),
                    # which models a successful collector delivery.
                    self.contract["last_carla_frame"] = frame
                    alignment = self.contract["sensor_alignment"]
                    alignment.update(status="aligned", last_requested_frame=frame,
                                     last_delivered_frames={tag: frame for tag in alignment["sensor_modes"]})
                    if defect == "stale_camera":
                        alignment["last_delivered_frames"]["rgb_1"] = frame - 1
                    elif defect == "missing_camera":
                        del alignment["last_delivered_frames"]["rgb_1"]
                    elif defect == "stale_request":
                        alignment["last_requested_frame"] = frame - 1
                    elif defect == "native_mode":
                        alignment["mode"] = "native_pcla"
                    elif defect == "failed":
                        alignment["status"] = "failed"
                    else:
                        alignment["restored"] = True
                    self.agent.tick(self.raw_batch(frame), None)
                    self.agent.closed_loop_inference.forward(data={})
                    self.assertEqual(self.processor.adjust(0., 0., 1.), (0., 1.))
                    self.assertFalse(self.audit["owned_recovery"])
                    self.assertEqual(self.audit["last_reason"], "sensor_batch_not_aligned")

    def test_actual_native_force_move_and_transform_source_guards_accept_and_reject_changes(self):
        for method, key in ((self.processor.adjust, "force_adjust"),
                            (self.transform, "lidar_transform"),
                            (self.transform.__globals__["euler_deg_to_mat"], "rotation")):
            with self.subTest(key=key):
                self.adapter._validate_source(method, key)
        with self.assertRaisesRegex(RuntimeError, "source/bytecode differs"):
            self.adapter._validate_source(lambda *args: (0., 0.), "force_adjust")

    def actual_agent(self, *, mutate_step=False):
        utility = SimpleNamespace(lidar_to_ego_coordinate=self.transform,
                                  euler_deg_to_mat=self.transform.__globals__["euler_deg_to_mat"])
        agent = _native_agent_fixture(utility, mutate_step=mutate_step)
        agent.__dict__.update({name: value for name, value in vars(self.agent).items() if name != "tick"})
        return agent

    def test_unpatched_complete_native_contract_and_class_closure_validate(self):
        agent = self.actual_agent()
        self.guard.stop()
        self.assertEqual(agent.tick.__func__.__code__.co_freevars, ("__class__",))
        verified = self.adapter._validate_native_contract(agent, self.processor)
        self.assertIs(verified["lidar_transform"], self.transform)
        self.assertEqual(set(verified["source_hashes"]), set(self.adapter._HASHES))
        host = SimpleNamespace(agent_instance=agent, cleanup=Mock())
        restore = self.adapter.install_tfv6_stop_recovery(host, self.contract, mode="bounded_creep")
        self.addCleanup(restore)
        self.assertTrue(self.contract["stop_recovery"]["active"])
        restore()
        self.assertNotIn("tick", vars(agent))

    def test_source_and_live_bytecode_changes_fail_before_hooks_are_changed(self):
        self.guard.stop()
        for mutation in ("source", "live_bytecode"):
            with self.subTest(mutation=mutation):
                agent = self.actual_agent(mutate_step=mutation == "live_bytecode")
                if mutation == "source":
                    agent.run_step = lambda *args, **kwargs: None
                host = SimpleNamespace(agent_instance=agent, cleanup=Mock())
                original_tick = agent.tick
                original_forward = agent.closed_loop_inference.forward
                original_adjust = self.processor.adjust
                original_cleanup = host.cleanup
                with self.assertRaisesRegex(RuntimeError, "source/bytecode differs"):
                    self.adapter.install_tfv6_stop_recovery(host, self.contract, mode="bounded_creep")
                self.assertEqual(agent.tick, original_tick)
                self.assertIs(agent.closed_loop_inference.forward, original_forward)
                self.assertEqual(self.processor.adjust, original_adjust)
                self.assertIs(host.cleanup, original_cleanup)
                self.assertNotIn("stop_recovery", self.contract)

    def test_low_or_missing_zero_speed_probability_refuses_recovery(self):
        for probability in (.9, .5, None, self.np.nan):
            with self.subTest(probability=probability):
                self.setUp()
                self.install()
                self.prediction.pred_target_speed_distribution = (
                    None if probability is None else self.np.array([[probability, 0.]]))
                self.assertEqual(self.step(101), (0., 1.))
                self.assertEqual(self.audit["started_recoveries"], 0)

    def test_nonzero_probability_components_must_be_finite_and_normalized(self):
        for distribution in ([.999, self.np.nan], [.999, self.np.inf], [.999, -.001], [.999, .2]):
            with self.subTest(distribution=distribution):
                self.setUp()
                self.install()
                self.prediction.pred_target_speed_distribution = self.np.array([distribution])
                self.assertEqual(self.step(101), (0., 1.))
                self.assertEqual(self.audit["started_recoveries"], 0)

    def test_owned_recovery_aborts_on_new_raw_obstacle_missing_scan_or_completion_restore(self):
        for reason in ("obstacle", "missing", "completion_restored"):
            with self.subTest(reason=reason):
                self.setUp()
                self.install()
                self.assertEqual(self.step(101), (.4, 0.))
                batch = self.raw_batch(102, [[3., 0., 1.]]) if reason == "obstacle" else self.raw_batch(102)
                if reason == "missing":
                    del batch["lidar1"]
                if reason == "completion_restored":
                    self.contract["stop_completion"]["active"] = False
                self.assertEqual(self.step(102, batch=batch), (0., 1.))
                self.assertFalse(self.audit["owned_recovery"])
                self.assertEqual(self.processor.force_move, 0)

    def test_native_downstream_stop_sign_brake_still_wins(self):
        native = _native_nodes(_LEAD / "inference/sensor_agent.py", {"StopSignPostProcessor"})
        native.update(carla=SimpleNamespace(
            Location=lambda **kwargs: SimpleNamespace(**kwargs),
            Vector3D=lambda *args: args, BoundingBox=lambda *args: SimpleNamespace(),
            Rotation=lambda *args: args), TransfuserBoundingBoxClass=SimpleNamespace(STOP_SIGN=3))
        settings = SimpleNamespace(slower_for_stop_sign=True, slower_for_stop_sign_dist_threshold=1.,
                                   slower_for_stop_sign_cool_down=120, slower_for_stop_sign_count=40,
                                   slower_for_stop_sign_throttle_threshold=.1)
        box = SimpleNamespace(x=.5, y=0., w=1., h=1., yaw=0., clazz=3, norm=.5)
        stop = native["StopSignPostProcessor"](SimpleNamespace(max_x_meter=64.), settings,
                                               deque([[box]], maxlen=1))
        self.install()
        creep = self.step(101, speed=.02)
        self.assertEqual(creep, (.4, 0.))
        self.assertEqual(stop.adjust(.02, *creep), (0., True))


@unittest.skipUnless(_AVAILABLE, "Installed TFv6 source and NumPy required")
class DepartureTests(unittest.TestCase):
    """Provisional hill-start allowance is constrained by current sensor evidence."""

    NATIVE_LAUNCH_SPEEDS = [0., 0., -.00029579672034058175, -.000400874428197736,
                            -.02374624311488031, -.004591818180917458, -.028780340342378197,
                            -.028922496164830322, -.04825330324251405, -.04504439014809994,
                            -.05760993989566849, -.040287268485766456,
                            .0027920244723352483, .11796613691363161]
    setUp = RecoveryTests.setUp
    audit = RecoveryTests.audit

    def install(self, mode="bounded_departure"):
        return RecoveryTests.install(self, mode)

    def raw_batch(self, frame, ego_points=None, speed=0.):
        # Points are in the native shifted-z frame. These far returns establish
        # both half-scan directions, without putting points in a clearance box.
        points = [[10., 10., 1.], [-10., 10., 1.]] if ego_points is None else ego_points
        batch = RecoveryTests.raw_batch(self, frame, points)
        batch["speed"] = (frame, {"speed": speed})
        return batch

    def step(self, frame, *, batch=None, speed=0., **kwargs):
        if batch is None:
            batch = self.raw_batch(frame, speed=speed)
        return RecoveryTests.step(self, frame, batch=batch, speed=speed, **kwargs)

    def test_recorded_native_hill_start_reaches_forward_motion_within_bounds(self):
        # Actual signed speeds from live_002 at62.55..63.20, every.05s.
        # World displacement reached -11.838mm; conservative sampled backward
        # travel below is17.895mm. This replays controller semantics, not physics.
        self.install()
        for index, speed in enumerate(self.NATIVE_LAUNCH_SPEEDS):
            self.assertEqual(self.step(101 + index, speed=speed), (.4, 0.))
        self.assertTrue(self.audit["owned_recovery"])
        self.assertTrue(self.audit["motion"]["forward_motion_seen"])
        self.assertAlmostEqual(self.audit["motion"]["cumulative_backward_m"], .017895287432382005)
        self.assertEqual(self.settings.sensor_agent_stuck_throttle, .4)
        self.assertEqual(self.settings.sensor_agent_stuck_move_duration, 20)
        self.assertEqual(self.settings.sensor_agent_stuck_threshold, 1100)

    def test_previous_recovery003_reverse_speed_is_allowed_only_during_bounded_launch(self):
        self.install()
        self.assertEqual(self.step(101), (.4, 0.))
        self.assertEqual(self.step(102, speed=-.05322678231287298), (.4, 0.))
        self.assertEqual(self.step(103, speed=-.080001), (0., 1.))
        self.assertEqual(self.audit["last_reason"], "reverse_motion")
        self.assertFalse(self.audit["owned_recovery"])
        self.assertEqual(self.step(104), (0., 1.))
        self.assertEqual(self.audit["attempted_stops"], 1)

    def test_rear_and_full_width_front_obstacles_use_physical_height(self):
        for x, y, reason in ((-3., 0., "rear_lidar_obstacle"),
                              (3., 1.15, "departure_front_obstacle")):
            with self.subTest(x=x):
                self.setUp()
                self.install()
                self.assertEqual(self.step(101), (.4, 0.))
                # Native shifted z=-.75 -> physical ego z=.5. This obstacle
                # lies outside the old native safety height slice.
                batch = self.raw_batch(102, [[10., 10., 1.], [-10., 10., 1.], [x, y, -.75]])
                self.prediction.pred_target_speed_scalar = self.np.array([[.5]])
                self.assertEqual(self.step(102, batch=batch, throttle=.7, brake=0.), (0., 1.))
                self.assertEqual(self.audit["raw_lidar"]["safety_hits"], 0)
                self.assertEqual(self.audit["last_reason"], reason)
                self.assertEqual(self.audit["last_abort_control"]["brake"], 1.)

    def test_missing_rear_returns_refuse_and_stale_speed_aborts(self):
        self.install()
        self.assertEqual(self.step(101, batch=self.raw_batch(101, [[10., 10., 1.]])), (0., 1.))
        self.assertEqual(self.audit["last_reason"], "departure_scan_coverage_unavailable")
        self.setUp()
        self.install()
        self.assertEqual(self.step(101), (.4, 0.))
        batch = self.raw_batch(102)
        batch["speed"] = (101, {"speed": 0.})
        self.assertEqual(self.step(102, batch=batch), (0., 1.))
        self.assertEqual(self.audit["raw_lidar"]["status"], "missing_current_speed")
        self.assertFalse(self.audit["owned_recovery"])

    def test_speed_mismatch_nonfinite_and_frame_gap_cannot_accrue_or_continue_motion(self):
        for defect in ("mismatch", "nan", "gap"):
            with self.subTest(defect=defect):
                self.setUp()
                self.install()
                self.assertEqual(self.step(101), (.4, 0.))
                frame = 103 if defect == "gap" else 102
                batch = self.raw_batch(frame, speed=.01 if defect == "mismatch" else 0.)
                if defect == "nan":
                    batch["speed"][1]["speed"] = self.np.nan
                self.assertEqual(self.step(frame, batch=batch), (0., 1.))
                self.assertEqual(self.audit["last_attempt"]["motion"]["cumulative_backward_m"], 0.)
                json.dumps(self.audit, allow_nan=False)

    def test_cumulative_rollback_and_next_step_reserve_end_attempt(self):
        self.install()
        self.assertEqual(self.step(101), (.4, 0.))
        for frame in range(102, 120):
            output = self.step(frame, speed=-.079)
            if not self.audit["owned_recovery"]:
                break
            self.assertEqual(output, (.4, 0.))
        self.assertEqual(output, (0., 1.))
        self.assertEqual(self.audit["last_reason"], "rollback_distance_limit")
        self.assertLess(self.audit["last_attempt"]["motion"]["elapsed_s"], .8)
        self.assertLessEqual(self.audit["last_attempt"]["motion"]["cumulative_backward_m"], .03)

    def test_launch_allowance_expires_after_time_or_first_forward_motion(self):
        for forward in (False, True):
            with self.subTest(forward=forward):
                self.setUp()
                self.install()
                self.assertEqual(self.step(101), (.4, 0.))
                if forward:
                    self.assertEqual(self.step(102, speed=.11), (.4, 0.))
                    frame = 103
                else:
                    for frame in range(102, 117):
                        self.assertEqual(self.step(frame), (.4, 0.))
                    frame = 117
                self.assertEqual(self.step(frame, speed=-.051), (0., 1.))
                self.assertEqual(self.audit["last_reason"], "reverse_motion")

    def test_time_and_forward_travel_are_hard_assistance_bounds(self):
        for moving, reason in ((False, "deadline"), (True, "forward_distance_limit")):
            with self.subTest(moving=moving):
                self.setUp()
                self.install()
                self.assertEqual(self.step(101), (.4, 0.))
                for frame in range(102, 142):
                    output = self.step(frame, speed=.9 if moving else 0.)
                    if not self.audit["owned_recovery"]:
                        break
                self.assertEqual(output, (0., 1.))
                self.assertEqual(self.audit["last_reason"], reason)
                self.assertLessEqual(frame, 141)
                self.assertLessEqual(self.audit["last_attempt"]["motion"]["cumulative_forward_m"], .75)
                self.assertEqual(self.step(frame + 1), (0., 1.))
                self.assertEqual(self.audit["started_recoveries"], 1)

    def test_transient_positive_targets_preserve_controls_and_continuous_budget(self):
        self.install()
        self.assertEqual(self.step(101), (.4, 0.))
        for frame, target in ((102, .4), (103, 0.), (104, .4), (105, 0.)):
            self.prediction.pred_target_speed_scalar = self.np.array([[target]])
            self.prediction.pred_target_speed_distribution = self.np.array([[.5, .5, 0.]]) if target else self.np.array([[.999, .001, 0.]])
            output = self.step(frame, speed=.02, throttle=.73 if target else 0., brake=0. if target else 1.)
            self.assertEqual(output, (.73, 0.) if target else (.4, 0.))
            self.assertTrue(self.audit["owned_recovery"])
            self.assertEqual(self.audit["last_attempt"]["deadline_frame"], 141)
        self.assertEqual(self.audit["motion"]["last_frame"], 105)
        self.assertAlmostEqual(self.audit["motion"]["cumulative_forward_m"], .004)
        for frame in (106, 107, 108):
            self.prediction.pred_target_speed_scalar = self.np.array([[.8]])
            self.prediction.pred_target_speed_distribution = self.np.array([[.5, .5, 0.]])
            self.assertEqual(self.step(frame, throttle=.73, brake=.05), (.73, .05))
        self.assertFalse(self.audit["owned_recovery"])
        self.assertEqual(self.audit["last_reason"], "sustained_model_recovery")
        self.prediction.pred_target_speed_scalar = self.np.array([[0.]])
        self.assertEqual(self.step(109), (0., 1.))
        self.assertEqual(self.audit["started_recoveries"], 1)

    def test_actual_positive_target_full_brake_does_not_handoff_or_reset_attempt(self):
        # TF98 departure20s_001 at8.80/8.85/8.90: the third target exceeded
        # .5m/s, but its native speed controller already commanded full brake.
        # The next target was zero and the original target-only handoff stalled.
        decisions = [(.50390625, .8740234375, .31592080663173056, 1., 0.),
                     (.54931640625, .86279296875, .44001682370871376, .6920721400381894, 0.),
                     (.52734375, .8681640625, .6166149524517003, 0., 1.)]
        self.install()
        self.assertEqual(self.step(101), (.4, 0.))
        for frame, (target, p_zero, speed, throttle, brake) in enumerate(decisions, 102):
            self.prediction.pred_target_speed_scalar = self.np.array([[target]])
            self.prediction.pred_target_speed_distribution = self.np.array([[p_zero, 1. - p_zero, 0.]])
            self.assertEqual(self.step(frame, speed=speed, throttle=throttle, brake=brake), (throttle, brake))
            self.assertTrue(self.audit["owned_recovery"])
        evidence = self.audit["last_handoff_qualification"]
        self.assertFalse(evidence["qualified"])
        self.assertEqual(evidence["native_brake"], 1.)
        self.assertEqual(evidence["consecutive_frames"], 0)
        before = self.audit["motion"]["cumulative_forward_m"]
        self.prediction.pred_target_speed_scalar = self.np.array([[0.]])
        self.prediction.pred_target_speed_distribution = self.np.array([[.9375, .0625, 0.]])
        self.assertEqual(self.step(105, speed=.008251486951205764), (.4, 0.))
        self.assertGreater(self.audit["motion"]["cumulative_forward_m"], before)
        self.assertEqual(self.audit["last_attempt"]["start_frame"], 101)
        self.assertEqual(self.audit["last_attempt"]["deadline_frame"], 141)
        self.assertEqual(self.audit["started_recoveries"], 1)
        self.assertEqual(self.audit["model_handoff_max_native_brake"], .1)

    def test_handoff_requires_native_probability_gate_and_three_released_brakes(self):
        self.install()
        self.assertEqual(self.step(101), (.4, 0.))
        self.prediction.pred_target_speed_scalar = self.np.array([[.8]])
        # Use the actual current native threshold rather than hardcoding .9.
        self.settings.brake_threshold = .8
        self.prediction.pred_target_speed_distribution = self.np.array([[.85, .15, 0.]])
        for frame in (102, 103, 104):
            self.assertEqual(self.step(frame, throttle=.7, brake=0.), (.7, 0.))
            self.assertTrue(self.audit["owned_recovery"])
        self.assertFalse(self.audit["last_handoff_qualification"]["qualified"])
        self.prediction.pred_target_speed_distribution = self.np.array([[.8, .2, 0.]])
        for frame in (105, 106, 107):
            self.assertEqual(self.step(frame, throttle=.7, brake=.100001), (.7, .100001))
            self.assertTrue(self.audit["owned_recovery"])
        for frame in (108, 109, 110):
            self.assertEqual(self.step(frame, throttle=.7, brake=.1), (.7, .1))
            self.assertEqual(self.audit["owned_recovery"], frame < 110)
        self.assertEqual(self.audit["last_reason"], "sustained_model_recovery")
        evidence = self.audit["last_attempt"]["handoff_qualification"]
        self.assertTrue(evidence["qualified"])
        self.assertEqual(evidence["consecutive_frames"], 3)
        self.assertEqual(evidence["brake_threshold"], .8)
        self.assertEqual(self.audit["last_attempt"]["deadline_frame"], 141)
        self.assertEqual(self.audit["started_recoveries"], 1)

    def test_actual_third_qualified_native_frame_at_exact_deadline_hands_off_without_extra_creep(self):
        self.install()
        for frame in range(101, 139):
            self.assertEqual(self.step(frame), (.4, 0.))
        # Actual TF98 departure20s_002 decisions at10.25/.30/.35s. The last
        # frame equals the deadline and previously forced brake over native
        # throttle1/brake0, immediately followed by a new zero-target stall.
        decisions = [(.86181640625, .78466796875, .6040744308209413),
                     (1.41015625, .64794921875, .6211489608552868),
                     (1.6494140625, .587890625, .6964025780421225)]
        for frame, (target, p_zero, speed) in enumerate(decisions, 139):
            self.prediction.pred_target_speed_scalar = self.np.array([[target]])
            self.prediction.pred_target_speed_distribution = self.np.array([[p_zero, 1. - p_zero, 0.]])
            self.assertEqual(self.step(frame, speed=speed, throttle=1., brake=0.), (1., 0.))
            self.assertEqual(self.audit["owned_recovery"], frame < 141)
        self.assertEqual(self.audit["last_reason"], "sustained_model_recovery")
        self.assertEqual(self.audit["last_attempt"]["end_frame"], 141)
        self.assertEqual(self.audit["last_attempt"]["deadline_frame"], 141)
        self.assertEqual(self.audit["last_attempt"]["motion"]["elapsed_s"], 2.)
        self.assertEqual(self.audit["last_attempt"]["handoff_qualification"]["consecutive_frames"], 3)
        self.assertEqual(self.processor.force_move, 0)
        self.assertEqual(self.step(142, speed=.8, throttle=.9, brake=0.), (.9, 0.))
        self.assertEqual(self.audit["started_recoveries"], 1)
        self.assertNotIn("last_abort_control", self.audit)

    def test_deadline_handoff_still_requires_fresh_safe_bounded_motion(self):
        cases = (("rear", "rear_lidar_obstacle"), ("stale", "raw_lidar_unavailable"),
                 ("reverse", "reverse_motion"), ("travel", "forward_distance_limit"),
                 ("late", "discontinuous_frame"), ("probability", "deadline"),
                 ("brake", "deadline"))
        for defect, expected in cases:
            with self.subTest(defect=defect):
                self.setUp()
                self.install()
                self.assertEqual(self.step(101), (.4, 0.))
                for frame in range(102, 139):
                    self.assertEqual(self.step(frame, speed=.35 if defect == "travel" else 0.), (.4, 0.))
                self.prediction.pred_target_speed_scalar = self.np.array([[.8]])
                self.prediction.pred_target_speed_distribution = self.np.array([[.7, .3, 0.]])
                for frame in (139, 140):
                    self.assertEqual(self.step(frame, speed=.2, throttle=.7, brake=0.), (.7, 0.))
                frame = 142 if defect == "late" else 141
                speed = -.051 if defect == "reverse" else .9 if defect == "travel" else .2
                batch = self.raw_batch(frame, speed=speed)
                if defect == "rear":
                    batch = self.raw_batch(frame, [[10., 10., 1.], [-10., 10., 1.], [-3., 0., -.75]], speed=speed)
                if defect == "stale":
                    batch["speed"] = (140, {"speed": speed})
                if defect == "probability":
                    self.prediction.pred_target_speed_distribution = self.np.array([[.95, .05, 0.]])
                self.assertEqual(self.step(frame, batch=batch, speed=speed, throttle=.7,
                                           brake=1. if defect == "brake" else 0.), (0., 1.))
                self.assertEqual(self.audit["last_reason"], expected)
                self.assertFalse(self.audit["owned_recovery"])
                self.assertEqual(self.processor.force_move, 0)
                self.assertEqual(self.audit["last_attempt"]["deadline_frame"], 141)
                self.assertEqual(self.audit["started_recoveries"], 1)
                self.prediction.pred_target_speed_scalar = self.np.array([[0.]])
                self.assertEqual(self.step(frame + 1), (0., 1.))  # No retry.

    def test_recorded_low_positive_target_burst_does_not_prematurely_handoff(self):
        # Actual model targets from live_002 at63.25..63.95. Five positive
        # creep targets preceded another zero-target/full-brake interval.
        # The supplied speeds approximate the recorded values; this tests
        # adapter sequencing, not a counterfactual CARLA trajectory.
        targets = [.4296875, .4267578125, .403564453125, .47607421875, .49267578125,
                   0., 0., 0., 0., 0., 0., 0., .93798828125, 1.8447265625, 1.9599609375]
        speeds = [.225, .234, .202, .358, .509, .721, .778, .796, .804, .826,
                  .837, .854, .866, .885, .908]
        self.install()
        for index, speed in enumerate(self.NATIVE_LAUNCH_SPEEDS):
            self.assertEqual(self.step(101 + index, speed=speed), (.4, 0.))
        for index, (target, speed) in enumerate(zip(targets, speeds)):
            frame = 101 + len(self.NATIVE_LAUNCH_SPEEDS) + index
            self.prediction.pred_target_speed_scalar = self.np.array([[target]])
            self.prediction.pred_target_speed_distribution = self.np.array([[.5, .5, 0.]]) if target else self.np.array([[.999, .001, 0.]])
            throttle, brake = (0., 1.) if not target or index == 4 else (.73, 0.)
            result = self.step(frame, speed=speed, throttle=throttle, brake=brake)
            self.assertEqual(result, (throttle, brake) if target else (.4, 0.))
            self.assertEqual(self.audit["owned_recovery"], index < len(targets) - 1)
        self.assertEqual(self.audit["last_reason"], "sustained_model_recovery")
        self.assertEqual(self.audit["last_attempt"]["deadline_frame"], 141)
        self.assertEqual(self.audit["model_handoff_min_target_mps"], .5)

    def test_sensor_payload_identity_and_native_emergency_are_preserved(self):
        restore = self.install()
        batch = self.raw_batch(101)
        snapshot = {name: payload.copy() for name, (_, payload) in batch.items()}
        self.native_lidar.append(self.np.array([[3., 0., 1.]]))
        self.assertEqual(self.step(101, batch=batch), (0., 1.))
        self.assertEqual(self.audit["last_reason"], "native_emergency_brake")
        self.tick_original.assert_called_once_with(batch, None)
        for name, (_, payload) in batch.items():
            if name == "speed":
                self.assertEqual(payload, snapshot[name])
            else:
                self.np.testing.assert_array_equal(payload, snapshot[name])
        self.host.cleanup(destroy_vehicle=False)
        self.assertIs(self.agent.tick, self.tick_original)
        self.assertEqual(self.processor.force_move, 0)
        restore()


if __name__ == "__main__":
    unittest.main()
