"""Arrival counts and origin restrictions for dashboard mobility demand."""
import sys
from types import ModuleType, SimpleNamespace
import unittest
from unittest.mock import patch

from scenic_integration.demand import arrivals_through_tick, demand_budget, origin_region


class MobilityDemandTests(unittest.TestCase):
    def schedule(self, rate, timestep, duration):
        previous = 0
        counts = []
        tick = 0
        while tick * timestep < duration:
            current = arrivals_through_tick(rate, timestep, duration, tick)
            counts.append(current - previous)
            previous = current
            tick += 1
        return counts

    def test_zero_demand_and_first_arrival(self):
        self.assertEqual(self.schedule(0, .05, 1), [0] * 20)
        self.assertEqual(self.schedule(.25, 1, 8), [1, 0, 0, 0, 1, 0, 0, 0])

    def test_high_demand_is_not_limited_to_one_per_tick(self):
        self.assertEqual(self.schedule(25, .1, 1), [3, 2] * 5)
        self.assertEqual(sum(self.schedule(50, .05, 60)), 3000)

    def test_fractional_rate_and_final_partial_tick(self):
        self.assertEqual(sum(self.schedule(2.7, .05, 17.03)), 46)
        self.assertEqual(demand_budget(10, .1 + .2), 3)
        self.assertEqual(self.schedule(10, .1, .25), [1, 1, 1])

    def test_invalid_rates_fail_without_scheduling(self):
        for rate in (-1, float("nan"), float("inf"), True, "2"):
            with self.subTest(rate=rate), self.assertRaises(ValueError):
                demand_budget(rate, 60)
        with self.assertRaises(ValueError):
            arrivals_through_tick(2, 0, 60, 0)

    def test_unrestricted_origins_reuse_existing_region(self):
        region = object()
        self.assertIs(origin_region(None, region, ()), region)

    def test_origin_roads_are_intersected_with_mapped_driving_area(self):
        selected = SimpleNamespace(id=1)
        network = SimpleNamespace(roads=[selected, SimpleNamespace(id=2)])
        mapped = object()
        intersection = SimpleNamespace(size=5)
        unions = []

        class Region:
            @staticmethod
            def unionAll(roads):
                unions.append(tuple(roads))
                return SimpleNamespace(intersect=lambda region: intersection if region is mapped else None)

        module = ModuleType("scenic.core.regions")
        module.PolygonalRegion = Region
        with patch.dict(sys.modules, {"scenic.core.regions": module}):
            self.assertIs(origin_region(network, mapped, ["1"]), intersection)
            self.assertEqual(unions, [(selected,)])
            with self.assertRaisesRegex(ValueError, "no roads"):
                origin_region(network, mapped, ["missing"])
            intersection.size = 0
            with self.assertRaisesRegex(ValueError, "no mapped driving area"):
                origin_region(network, mapped, ["1"])


if __name__ == "__main__":
    unittest.main()
