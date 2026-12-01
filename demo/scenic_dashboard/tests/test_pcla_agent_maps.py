"""Generated CARL maps reach the native policy before its delayed first action."""
from contextlib import contextmanager
import importlib.util
import json
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock


ROOT = Path(__file__).resolve().parents[3]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from demo.scenic_dashboard.support import experiment_runner as scenic_runner


class NativeAgentMapTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.directory = Path(temporary.name)

        class Simulation:
            def step(self):
                return "original step"

        self.simulation_class = Simulation
        self.original_step = Simulation.step
        self.simulation, self.ego = object(), object()
        self.args = SimpleNamespace(route_output_dir=self.directory / "routes", agent_map_dir=None)
        self.runtime = SimpleNamespace(
            spec=SimpleNamespace(run_number=1, seed=33, candidate=None, safety_scenario="none"),
            cancel_path=self.directory / "cancel.requested",
        )

    @contextmanager
    def hooks(self, factory):
        controllers = SimpleNamespace(create_scenic_pcla=factory)
        restore = scenic_runner._install_native_hooks(
            self.simulation_class, controllers, SimpleNamespace(current=self.runtime),
            self.args, SimpleNamespace(),
        )
        try:
            yield controllers.create_scenic_pcla
        finally:
            restore()
            self.assertIs(controllers.create_scenic_pcla, factory)
            self.assertIs(self.simulation_class.step, self.original_step)

    def test_missing_generated_directory_leaves_carl_and_unrelated_configs_unchanged(self):
        carl = SimpleNamespace(agent_instance=SimpleNamespace(config=SimpleNamespace(map_folder="bundled_maps")),
                               get_action=Mock())
        unrelated = SimpleNamespace(agent_instance=object(), get_action=Mock())
        for selector, policy in (("carl_carl_0", carl), ("lbc_lbc", unrelated)):
            with self.subTest(agent=selector), self.hooks(Mock(return_value=policy)) as create:
                self.assertIs(create(self.simulation, self.ego, selector, "given.xml", "unused.xml"), policy)
                policy.get_action.assert_not_called()
        self.assertEqual(carl.agent_instance.config.map_folder, "bundled_maps")

    def test_directory_is_set_before_first_action_without_extra_inference(self):
        self.args.agent_map_dir = self.directory / "cache"
        config = SimpleNamespace(map_folder="missing_maps", pixels_per_meter=2.0)
        policy = SimpleNamespace(agent_instance=SimpleNamespace(config=config))
        policy.get_action = Mock(side_effect=lambda: config.map_folder)
        factory = Mock(return_value=policy)
        with self.hooks(factory) as create:
            self.assertIs(create(self.simulation, self.ego, "carl_carl_0", "given.xml", "unused.xml"), policy)
            factory.assert_called_once_with(
                self.simulation, self.ego, "carl_carl_0", "given.xml",
                str(self.directory / "routes" / "run_0001.xml"),
            )
            policy.get_action.assert_not_called()
            self.assertEqual(policy.get_action(), str(self.args.agent_map_dir))
            self.assertEqual(config.pixels_per_meter, 2.0)
        policy.get_action.assert_called_once_with()

    def test_stale_generated_directory_does_not_affect_unrelated_agent(self):
        self.args.agent_map_dir = self.directory / "cache"
        policy = SimpleNamespace(agent_instance=object(), get_action=Mock())
        with self.hooks(Mock(return_value=policy)) as create:
            self.assertIs(create(self.simulation, self.ego, "lbc_lbc", "given.xml", "unused.xml"), policy)
        policy.get_action.assert_not_called()

    def test_constructor_failure_is_preserved_and_restores_native_hooks(self):
        self.args.agent_map_dir = self.directory / "cache"
        failure = RuntimeError("CARL model setup failed")
        factory = Mock(side_effect=failure)
        with self.assertRaises(RuntimeError) as raised:
            with self.hooks(factory) as create:
                create(self.simulation, self.ego, "carl_carl_0", None, "unused.xml")
        self.assertIs(raised.exception, failure)
        factory.assert_called_once()

    @unittest.skipUnless(importlib.util.find_spec("h5py") is not None, "Requires h5py")
    def test_first_action_opens_generated_town12_map_for_repeated_policy_instances(self):
        import h5py
        from scenic_integration.agent_maps import prepare_agent_map

        root = self.directory / "pcla"
        bird = root / "pcla_agents" / "carl" / "birds_eye_view"
        bird.mkdir(parents=True)
        checkpoint = root / "weights0"
        checkpoint.mkdir()
        (root / "agents.json").write_text(json.dumps({"carl": {"carl": {
            "agent": "pcla_agents/carl/eval_agent.py", "config": "weights",
        }}}), encoding="utf-8")
        (checkpoint / "config.json").write_text(json.dumps(
            {"map_folder": "missing_maps", "pixels_per_meter": 2}), encoding="utf-8")
        masks = ("road", "shoulder", "parking", "sidewalk", "lane_marking_yellow_broken",
                 "lane_marking_yellow_solid", "lane_marking_white_broken",
                 "lane_marking_white_solid", "lane_marking_all", "stopline")
        (bird / "birdview_map_opencv.py").write_text(
            "import numpy as np\n"
            "class MapImage:\n"
            "    @staticmethod\n"
            "    def draw_map_image(world, ppm):\n"
            "        world.calls.append(ppm)\n"
            f"        masks = {{name: np.full((4, 4), 7, dtype=np.uint8) for name in {masks!r}}}\n"
            "        masks.update(world_offset=[12, -8], pixels_per_meter=ppm, "
            "width_in_meters=4/ppm, width_in_pixels=4)\n"
            "        return masks\n",
            encoding="utf-8",
        )
        world_map = SimpleNamespace(name="/Game/Carla/Maps/Town12/Town12",
                                    to_opendrive=lambda: "offline Town12 geometry", calls=[])
        policies = []

        class Policy:
            def __init__(self):
                self.agent_instance = SimpleNamespace(config=SimpleNamespace(
                    map_folder="missing_maps", pixels_per_meter=2.0))
                self.action_calls = 0

            def get_action(self):
                self.action_calls += 1
                config = self.agent_instance.config
                # Match CARL's lazy observation-manager path resolution.
                directory = bird / config.map_folder
                with h5py.File(directory / "Town12.h5", "r", libver="latest", swmr=True) as data:
                    return (float(data.attrs["pixels_per_meter"]),
                            tuple(data.attrs["world_offset_in_meters"]),
                            tuple(int(data[name][0, 0]) for name in
                                  ("road", "lane_marking_all", "lane_marking_white_broken")))

        def construct(*args):
            policy = Policy()
            policies.append(policy)
            return policy

        factory = Mock(side_effect=construct)
        with self.hooks(factory) as create:
            for run_number in (1, 2):
                self.runtime.spec.run_number = run_number
                self.args.agent_map_dir = prepare_agent_map(
                    root, "carl_carl_0", world_map, self.directory / "generated_maps")
                self.assertTrue(self.args.agent_map_dir.is_absolute())
                policy = create(self.simulation, self.ego, "carl_carl_0", None, "unused.xml")
                self.assertEqual(policy.action_calls, 0)
                self.assertEqual(policy.get_action(), (2.0, (12, -8), (7, 7, 7)))
                self.assertEqual(policy.action_calls, 1)
                self.assertEqual(policy.agent_instance.config.map_folder, str(self.args.agent_map_dir))
        self.assertIsNot(policies[0], policies[1])
        self.assertEqual(world_map.calls, [2.0])  # Both same-seed trials use the same prepared geometry.
        self.assertFalse((bird / "missing_maps").exists())
        self.assertEqual(factory.call_count, 2)


if __name__ == "__main__":
    unittest.main()
