"""Offline checks for AlpaSim-style candidate selection in a CARLA frame."""
import math
import unittest

import numpy as np

from scenic_integration.alpamayo_selection import select_trajectory


def rotation(yaw, pitch=0., roll=0.):
    cy, sy = math.cos(yaw), math.sin(yaw)
    cp, sp = math.cos(pitch), math.sin(pitch)
    cr, sr = math.cos(roll), math.sin(roll)
    return (np.array([[cy, -sy, 0], [sy, cy, 0], [0, 0, 1]])
            @ np.array([[cp, 0, sp], [0, 1, 0], [-sp, 0, cp]])
            @ np.array([[1, 0, 0], [0, cr, -sr], [0, sr, cr]]))


def candidate(xyz, i=0):
    return dict(trajectory=xyz.tolist(), reasoning=f"plan {i}",
                rotations=[rotation(i / 10.).tolist()] * 64)


def batch(plans):
    return dict(candidates=[candidate(xyz, i) for i, xyz in enumerate(plans)], sample_seed=19)


class SelectionTests(unittest.TestCase):
    def setUp(self):
        steps = np.arange(1, 65)
        self.path = np.column_stack([.35 * steps, .003 * steps**2, .03 * steps])
        self.pose = np.eye(4)
        self.pose[:3, :3] = rotation(1.1, .17, -.12)
        self.pose[:3, 3] = (-724., 4920., 374.)

    def test_one_accepts_legacy_and_preserves_new_rotations(self):
        plan = candidate(self.path)
        selected, _ = select_trajectory(plan, self.pose, 0.)
        self.assertEqual(selected["rotations"], plan.pop("rotations"))
        legacy, _ = select_trajectory(plan, self.pose, 0.)
        self.assertIsNone(legacy["rotations"])
        self.assertIsNone(legacy["lateral_scores_m"])
        self.assertEqual(legacy["trajectory"], self.path.tolist())
        with self.assertRaisesRegex(RuntimeError, "6 trajectory candidates"):
            select_trajectory(plan, self.pose, 0., num_trajectory_samples=6)

    def test_world_alignment_full_3d_overlap_and_selected_metadata(self):
        payload = batch([self.path] * 6)
        first, previous = select_trajectory(payload, self.pose, 230001.2, num_trajectory_samples=6)
        self.assertEqual(first["selected_index"], 0)
        self.assertIsNone(first["lateral_scores_m"])
        # Compute the independently expected old plan in a new CARLA rig.
        # The rig moves by 5 waypoints and changes yaw, pitch and roll.
        reflect = np.diag([1., -1., 1., 1.])
        old = np.column_stack([self.path, np.ones(64)]).T
        world = self.pose @ reflect @ old
        current = np.eye(4)
        current[:3, :3] = rotation(.95, .05, .08)
        current[:3, 3] = world[:3, 4]
        match = (reflect @ np.linalg.inv(current) @ world[:, 5:])[:3].T
        match = np.vstack([match, np.repeat(match[-1:], 5, axis=0)])
        plans = [match + [0., y, 0.] for y in (1., -.4, .2, -.01, 0., .5)]
        # Only Y should matter within the overlap. Nothing past it should matter.
        plans[4][:, 0] += 2.
        plans[4][:, 2] -= 1.
        plans[4][59:, 1] += 5.
        response = batch(plans)
        selected, successor = select_trajectory(response, current, 230001.7, previous,
                                               num_trajectory_samples=6)
        self.assertEqual(selected["selected_index"], 4)
        self.assertEqual(selected["sample_seed"], 19)
        for k in ("trajectory", "rotations", "reasoning"):
            self.assertEqual(selected[k], response["candidates"][4][k])
        np.testing.assert_allclose(selected["lateral_scores_m"], [1, .4, .2, .01, 0, .5], atol=1e-10)
        # The next cycle must compare against plan 4, not the first forecast.
        expected = (current @ reflect @ np.column_stack([plans[4], np.ones(64)]).T)[:3].T
        np.testing.assert_allclose(successor.world_xyz, expected, atol=1e-10)

    def test_fractional_tick_interpolation_ties_and_minimum_overlap(self):
        payload = batch([self.path] * 6)
        _, previous = select_trajectory(payload, self.pose, 1., num_trajectory_samples=6)
        shifted = self.path.copy()
        shifted[:-1] = (self.path[1:] + self.path[:-1]) / 2.
        selected, _ = select_trajectory(batch([shifted] * 6), self.pose, 1.05, previous,
                                        num_trajectory_samples=6)
        self.assertEqual(selected["selected_index"], 0)
        np.testing.assert_allclose(selected["lateral_scores_m"], 0., atol=1e-10)
        select_trajectory(payload, self.pose, 7., previous, num_trajectory_samples=6)
        for invalid in (0., 1., 7.05):
            with self.subTest(t=invalid), self.assertRaises(RuntimeError):
                select_trajectory(payload, self.pose, invalid, previous, num_trajectory_samples=6)

    def test_invalid_candidates_rejected_even_if_unselected(self):
        for key, bad in (("trajectory", [[True, 0., 0.]] * 64),
                         ("trajectory", [[0., 0., 0.]] * 63),
                         ("trajectory", [[0., float("nan"), 0.]] * 64),
                         ("trajectory", [[9., 0., 0.]] * 64),
                         ("rotations", None), ("rotations", [np.eye(3).tolist()] * 63),
                         ("rotations", [np.diag([1., -1., 1.]).tolist()] * 64)):
            payload = batch([self.path] * 6)
            payload["candidates"][5][key] = bad
            with self.subTest(key=key), self.assertRaises(RuntimeError):
                select_trajectory(payload, self.pose, 0., num_trajectory_samples=6)
        for count in (True, 2, 6., 0, "6"):
            with self.subTest(count=count), self.assertRaises(ValueError):
                select_trajectory(payload, self.pose, 0., num_trajectory_samples=count)


if __name__ == "__main__":
    unittest.main()
