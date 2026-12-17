"""CPU geometry checks using the installed MindDrive agent/dataset/PID source."""
import ast
import copy
from collections import deque
import gc
import inspect
import os
from pathlib import Path
from types import SimpleNamespace as NS
import unittest
from unittest.mock import patch
import weakref

import numpy as np

from scenic_integration.minddrive_pose import (
    MODE_ENV, correct_lidar_pose, install_minddrive_pose,
)


_ROOT = next((Path(p) / "pcla_agents/minddrive" for p in
              (os.environ.get("PCLA_HOME"), "D:/git/PCLA", "/mnt/d/git/PCLA")
              if p and (Path(p) / "pcla_agents/minddrive/minddrive_agent.py").is_file()), None)
_MOUNT = np.array([[0., 1., 0., -.39], [-1., 0., 0., 0.],
                   [0., 0., 1., 1.84], [0., 0., 0., 1.]])
_CAMERAS = ("CAM_FRONT", "CAM_FRONT_LEFT", "CAM_FRONT_RIGHT", "CAM_BACK", "CAM_BACK_LEFT", "CAM_BACK_RIGHT")


class YawQuaternion:
    """Only replace the unavailable quaternion dependency, not native methods."""
    def __init__(self, axis, radians):
        assert axis == [0, 0, 1]
        self.yaw = radians

    def __iter__(self):
        return iter((np.cos(self.yaw / 2), 0., 0., np.sin(self.yaw / 2)))

    @property
    def rotation_matrix(self):
        c, s = np.cos(self.yaw), np.sin(self.yaw)
        return np.array([[c, -s, 0.], [s, c, 0.], [0., 0., 1.]])


class Host:
    def __init__(self, agent):
        self.agent_instance = agent
        self.cleanup_calls = []

    def cleanup(self, **kwargs):
        self.cleanup_calls.append(kwargs)


def compile_class(path, class_name, names, namespace):
    tree = ast.parse(path.read_text(encoding="utf-8"))
    source_class = next(n for n in tree.body if isinstance(n, ast.ClassDef) and n.name == class_name)
    node = ast.parse(f"class {class_name}:\n    pass\n").body[0]
    node.body = [copy.deepcopy(n) for n in source_class.body
                 if isinstance(n, ast.FunctionDef) and n.name in names]
    for method in node.body:
        method.decorator_list = []
    functions = [n for n in tree.body if isinstance(n, ast.FunctionDef)
                 and n.name in {"command2hot", "command2nohot", "invert_matrix_egopose_numpy"}]
    module = ast.fix_missing_locations(ast.Module(body=functions + [node], type_ignores=[]))
    exec(compile(module, str(path), "exec", dont_inherit=True), namespace)
    return namespace[class_name]


class NativeModeTests(unittest.TestCase):
    def test_native_is_default_and_other_agents_ignore_mode(self):
        contract = dict(selector="minddrive_3b")
        with patch.dict(os.environ, {}, clear=True):
            install_minddrive_pose(NS(), contract)()
            self.assertNotIn(MODE_ENV, os.environ)
        self.assertEqual(contract["minddrive_pose"]["mode"], "native")
        other = dict(selector="tfv6_visiononly")
        install_minddrive_pose(NS(), other, mode="unsupported")
        self.assertNotIn("minddrive_pose", other)
        with self.assertRaisesRegex(ValueError, MODE_ENV):
            install_minddrive_pose(NS(), contract, mode="unsupported")


@unittest.skipUnless(_ROOT is not None, "Installed MindDrive source required")
class InstalledPoseTests(unittest.TestCase):
    def setUp(self):
        self.namespace = dict(np=np, Quaternion=YawQuaternion, IS_BENCH2DRIVE=False,
                              get_box_type=lambda _: (object(), None), SAVE_PATH=None,
                              os=NS(environ={}),  # Keep native diagnostics disabled in the CPU fixture.
                              torch=NS(is_tensor=lambda _: False),
                              mm_collate_to_batch_form=lambda *args, **kwargs: {},
                              custom_wrap_fp16_model=lambda _: None,
                              carla=NS(VehicleControl=NS))
        self.Agent = compile_class(_ROOT / "minddrive_agent.py", "MinddriveAgent",
                                   {"run_step", "sensors", "_record_diagnostics"}, self.namespace)
        pid_namespace = dict(np=np, deque=deque)
        tree = ast.parse((_ROOT / "team_code/pid_controller_de.py").read_text())
        module = ast.Module(body=[n for n in tree.body if isinstance(n, ast.ClassDef)], type_ignores=[])
        exec(compile(module, str(_ROOT / "team_code/pid_controller_de.py"), "exec"), pid_namespace)
        self.PID = pid_namespace["PIDController"]

    def fixture(self, *, yaw=.37, position=(-1139.916015625, 3676.40673828125),
                mode="native", path=None):
        agent = self.Agent()
        agent.initialized, agent.step = False, -1
        agent.lidar2ego = _MOUNT.copy()
        agent.lidar2img = {cam: np.eye(4) for cam in _CAMERAS}
        agent.lidar2cam = {cam: np.eye(4) for cam in _CAMERAS}
        agent.metric_info = {}
        agent.get_metric_info = lambda: {}
        captured = []
        agent.inference_only_pipeline = lambda results: captured.append(results) or results
        agent._init = lambda: setattr(agent, "initialized", True)
        ego = np.eye(4)
        ego[:3, :3] = YawQuaternion([0, 0, 1], yaw).rotation_matrix
        ego[:2, 3] = position
        gps = ego @ np.array([-1.4, 0., 0., 1.])
        tick_data = dict(imgs={cam: np.zeros((2, 3, 3)) for cam in _CAMERAS},
                         pos=np.array([gps[0], -gps[1]]), compass=np.pi / 2 - yaw,
                         speed=.2, acceleration=np.array([0., 0., 9.81]),
                         angular_velocity=np.array([0., 0., .1]), command_curr=2,
                         command_near_xy=np.array([position[0] + 10, -position[1] + 4]))

        def tick(_):
            agent.step += 1
            return tick_data

        agent.tick = tick
        path = np.array(path if path is not None else [[.1, 1.], [.2, 2.], [.3, 3.], [.4, 4.]])
        speed_path = np.array([[0., .5], [0., 1.], [0., 1.5], [0., 2.]])
        tensor = lambda value: NS(cpu=lambda: NS(numpy=lambda: value))
        agent.model = lambda *args, **kwargs: [{"pts_bbox": dict(
            ego_fut_preds=tensor(speed_path), pw_ego_fut_pred=tensor(path))}]
        agent.pidcontroller = self.PID()
        host = Host(agent)
        contract = dict(selector="minddrive_3b", sensor_alignment=dict(
            mode="frame_aligned", status="installed", sensor_modes={
                tag: {"mode": "exact_frame"} for tag in ("GPS", "IMU")}))
        restore = install_minddrive_pose(host, contract, mode=mode)
        return host, agent, contract, captured, ego, tick_data, restore

    def test_actual_native_run_step_corrects_physical_lidar_without_other_input_or_control_changes(self):
        for yaw in (0., np.pi / 2, np.pi, -.7):
            with self.subTest(yaw=yaw):
                native = self.fixture(yaw=yaw)
                adapted = self.fixture(yaw=yaw, mode="gnss_lidar_origin")
                original_control = native[1].run_step({}, 0.)
                corrected_control = adapted[1].run_step({}, 0.)
                before, after = native[3][0], adapted[3][0]
                np.testing.assert_allclose(after["ego_pose"], adapted[4] @ _MOUNT, atol=1e-10)
                self.assertAlmostEqual(np.linalg.norm(before["ego_pose"][:3, 3] - after["ego_pose"][:3, 3]), 1.4)
                self.assertEqual(vars(original_control), vars(corrected_control))
                self.assertEqual(native[1].pid_metadata, adapted[1].pid_metadata)
                for key in ("can_bus", "ego_fut_cmd", "lidar2img", "lidar2cam", "lidar2ego", "l2g_r_mat"):
                    np.testing.assert_array_equal(before[key], after[key])
                self.assertEqual(before["command"], after["command"])
                self.assertEqual(after["ego_pose_inv"].dtype, before["ego_pose_inv"].dtype)
                np.testing.assert_allclose(after["ego_pose_inv"] @ after["ego_pose"], np.eye(4), atol=3e-4)
                self.assertEqual(adapted[2]["minddrive_pose"]["corrected_calls"], 1)

    def test_actual_training_path_uses_physical_lidar_and_turning_exposes_native_lever_arm_error(self):
        data_namespace = dict(np=np)
        Dataset = compile_class(_ROOT / "mmcv/datasets/B2D_minddrive_Dataset.py",
                                "B2D_minddrive_Dataset", {"get_ego_path_traj"}, data_namespace)
        dataset = Dataset()
        dataset.data_infos = []
        native_poses, corrected_poses = [], []
        # Constant-height, zero-pitch/roll arc. This checks only the claimed
        # yaw/lever-arm correction, not full CARLA attitude parity.
        for angle in np.linspace(0., np.pi / 2, 41):
            fixture = self.fixture(yaw=angle, position=(10 * np.sin(angle), 10 * (1 - np.cos(angle))))
            fixture[1].run_step({}, 0.)
            results = fixture[3][0]
            true_lidar = fixture[4] @ _MOUNT
            corrected, _ = correct_lidar_pose(results, _MOUNT)
            native_poses.append(results["ego_pose"])
            corrected_poses.append(corrected["ego_pose"])
            dataset.data_infos.append(dict(folder="arc", sensors={"LIDAR_TOP": {
                "world2lidar": np.linalg.inv(true_lidar)}}))
        offsets, _ = dataset.get_ego_path_traj(0, space_num=10)
        expected = offsets.cumsum(axis=0)
        corrected_dataset = Dataset()
        corrected_dataset.data_infos = [dict(folder="arc", sensors={"LIDAR_TOP": {
            "world2lidar": np.linalg.inv(pose)}}) for pose in corrected_poses]
        corrected_offsets, _ = corrected_dataset.get_ego_path_traj(0, space_num=10)
        np.testing.assert_allclose(corrected_offsets.cumsum(axis=0), expected, atol=1e-12)
        wrong_dataset = Dataset()
        wrong_dataset.data_infos = [dict(folder="arc", sensors={"LIDAR_TOP": {
            "world2lidar": np.linalg.inv(pose)}}) for pose in native_poses]
        wrong_offsets, _ = wrong_dataset.get_ego_path_traj(0, space_num=10)
        self.assertGreater(np.linalg.norm(wrong_offsets.cumsum(axis=0)[-1] - expected[-1]), .4)

    def test_rejects_double_shift_inconsistent_fields_and_nonfinite_inputs_without_mutating(self):
        fixture = self.fixture()
        fixture[1].run_step({}, 0.)
        before = fixture[3][0]
        saved = copy.deepcopy(before)
        corrected, _ = correct_lidar_pose(before, _MOUNT)
        with self.assertRaisesRegex(RuntimeError, "GPS-origin"):
            correct_lidar_pose(corrected, _MOUNT)
        for field, index in (("can_bus", 16), ("ego_pose", (0, 3)), ("ego_pose_inv", (0, 3)), ("l2g_t", 0)):
            broken = copy.deepcopy(before)
            broken[field][index] = np.nan
            with self.subTest(field=field), self.assertRaises(RuntimeError):
                correct_lidar_pose(broken, _MOUNT)
        for key in ("ego_pose", "ego_pose_inv", "l2g_t", "can_bus"):
            np.testing.assert_array_equal(before[key], saved[key])

    def test_changed_pose_source_and_mismatched_live_method_are_both_rejected(self):
        host, agent, contract, *_ = self.fixture()
        pipeline = agent.inference_only_pipeline
        source = inspect.getsource(self.Agent.run_step)
        altered = source.replace("ego_theta = -raw_theta", "ego_theta = raw_theta")
        self.assertNotEqual(altered, source)
        with patch("scenic_integration.minddrive_pose.inspect.getsource", return_value=altered):
            with self.assertRaisesRegex(RuntimeError, "run_step AST"):
                install_minddrive_pose(host, contract, mode="gnss_lidar_origin")

        # A known source digest must not admit a different live implementation.
        def run_step(self, input_data, timestamp, sensors=None, vehicle=None):
            return None

        run_step.__qualname__ = self.Agent.run_step.__qualname__
        agent.run_step = run_step.__get__(agent)
        with patch("scenic_integration.minddrive_pose.inspect.getsource", return_value=source):
            with self.assertRaisesRegex(RuntimeError, "live run_step differs"):
                install_minddrive_pose(host, contract, mode="gnss_lidar_origin")
        self.assertIs(agent.inference_only_pipeline, pipeline)

    def test_source_mount_alignment_and_double_install_guards(self):
        host, agent, contract, *_ = self.fixture()
        agent.run_step = lambda *args, **kwargs: None
        with self.assertRaisesRegex(RuntimeError, "run_step"):
            install_minddrive_pose(host, contract, mode="gnss_lidar_origin")
        host, agent, contract, *_ = self.fixture()
        agent.sensors = lambda: [dict(id="GPS", type="sensor.other.gnss", x=0)]
        with self.assertRaisesRegex(RuntimeError, "GPS mount"):
            install_minddrive_pose(host, contract, mode="gnss_lidar_origin")
        host, agent, contract, *_ = self.fixture()
        contract["sensor_alignment"]["sensor_modes"]["GPS"]["mode"] = "latest"
        with self.assertRaisesRegex(RuntimeError, "exact-frame"):
            install_minddrive_pose(host, contract, mode="gnss_lidar_origin")
        host, agent, contract, *_ = self.fixture(mode="gnss_lidar_origin")
        with self.assertRaisesRegex(RuntimeError, "already installed"):
            install_minddrive_pose(host, contract, mode="gnss_lidar_origin")

    def test_cleanup_restore_and_pipeline_failure(self):
        host, agent, contract, captured, _, _, restore = self.fixture(mode="gnss_lidar_origin")
        wrapper = agent.inference_only_pipeline
        host.cleanup(destroy_vehicle=False)
        self.assertEqual(host.cleanup_calls, [dict(destroy_vehicle=False)])
        restore()
        self.assertIsNot(agent.inference_only_pipeline, wrapper)
        self.assertFalse(contract["minddrive_pose"]["active"])
        agent.run_step({}, 0.)
        self.assertEqual(contract["minddrive_pose"]["corrected_calls"], 0)
        ref = weakref.ref(agent)
        host.agent_instance = None
        del agent
        gc.collect()
        self.assertIsNone(ref())

        host, agent, contract, *_ = self.fixture(mode="gnss_lidar_origin")
        agent.lidar2ego[0, 3] = 9.
        with self.assertRaisesRegex(RuntimeError, "LiDAR mount"):
            agent.run_step({}, 0.)
        self.assertEqual(contract["minddrive_pose"]["failed_calls"], 1)
        self.assertEqual(contract["minddrive_pose"]["corrected_calls"], 0)

    def test_retained_outer_pipeline_delegates_without_recursion_after_restore(self):
        host, agent, contract, *_ = self.fixture()
        native_pipeline = agent.inference_only_pipeline
        restore = install_minddrive_pose(host, contract, mode="gnss_lidar_origin")
        adapter = agent.inference_only_pipeline
        agent.inference_only_pipeline = lambda results: adapter(results)
        restore()
        value = object()
        self.assertIs(agent.inference_only_pipeline(value), value)
        self.assertEqual(contract["minddrive_pose"]["corrected_calls"], 0)
        del native_pipeline
        gc.collect()
        with self.assertRaisesRegex(RuntimeError, "pipeline has already been released"):
            agent.inference_only_pipeline(value)
        host_ref, agent_ref = weakref.ref(host), weakref.ref(agent)
        del host, agent
        gc.collect()
        self.assertIsNone(host_ref())
        self.assertIsNone(agent_ref())

    def test_retained_cleanup_pipeline_and_restore_do_not_retain_host_or_agent(self):
        host, agent, contract, *_ = self.fixture(mode="gnss_lidar_origin")
        cleanup, pipeline = host.cleanup, agent.inference_only_pipeline
        restore = getattr(pipeline, "_metsr_minddrive_pose_restore")
        cleanup(destroy_vehicle=False)
        cleanup(destroy_vehicle=True)
        self.assertEqual(host.cleanup_calls, [dict(destroy_vehicle=False), dict(destroy_vehicle=True)])
        host_ref, agent_ref = weakref.ref(host), weakref.ref(agent)
        del host, agent
        gc.collect()
        self.assertIsNone(host_ref())
        self.assertIsNone(agent_ref())
        restore()
        with self.assertRaisesRegex(RuntimeError, "host has already been released"):
            cleanup()


if __name__ == "__main__":
    unittest.main()
