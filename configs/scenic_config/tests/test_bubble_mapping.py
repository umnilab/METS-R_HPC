"""Bubble ownership regressions without CARLA, Scenic, or simulator servers."""

from dataclasses import dataclass
import gc
from types import MappingProxyType, SimpleNamespace
import unittest
from unittest.mock import Mock
import weakref

from scenic_integration.bubble_mapping import install_bubble_mapping


@dataclass(frozen=True)
class Selection:
    roads: tuple
    native_road_ids: frozenset
    entering: tuple
    leaving: tuple
    extra_native_field: object


class Road:
    def __init__(self, road_id):
        self.id = road_id
        self.network = None


class Network:
    def __init__(self, roads, connectors):
        self.connectingRoads = tuple(connectors)
        for road in roads:
            road.network = self


class BubbleMappingTests(unittest.TestCase):
    def setUp(self):
        self.approach = Road(587)
        self.unmapped_connector = Road(6265)
        self.exit = Road(809)
        self.mapped_connector = Road(6266)
        self.repaired_fragment = Road("587-part")
        self.bubble = (self.approach, self.unmapped_connector,
                       self.exit, self.mapped_connector)
        all_roads = (*self.bubble, self.repaired_fragment)
        self.network = Network(all_roads, (self.unmapped_connector, self.mapped_connector))
        self.roads_by_id = {str(road.id): road for road in all_roads}
        self.state = self.make_state()
        self.native_extra = object()
        self.mapper = Mock(side_effect=self.map_road)
        self.repair = Mock(side_effect=self.repair_mapping)
        self.original = Mock(side_effect=self.classify)
        self.module = SimpleNamespace(
            classify_bubble_roads=self.original,
            BubbleRoadSelection=Selection,
            network_utils=SimpleNamespace(
                map_scenic_to_metsr_road=self.mapper,
                repair_mapping=self.repair,
            ),
        )
        self.restore = install_bubble_mapping(self.module)
        self.addCleanup(self.restore)

    def make_state(self, **extra_mappings):
        mappings = {
            "587": frozenset(("587", "-587")),
            "809": frozenset(("809",)),
            "6266": frozenset((":6244_8",)),
            "587-part": frozenset(("587",)),
            **extra_mappings,
        }
        reverse = {}
        for scenic_id, native_ids in mappings.items():
            if native_ids is not None:
                for native_id in native_ids:
                    reverse.setdefault(native_id, []).append(scenic_id)
        return SimpleNamespace(
            metadata=SimpleNamespace(
                roads_by_scenic=MappingProxyType(mappings),
                scenic_roads_by_native=MappingProxyType(
                    {key: tuple(values) for key, values in reverse.items()}),
            ),
            controlled_roads={"587", "old-road"},
        )

    @staticmethod
    def map_road(state, road):
        mapped = state.metadata.roads_by_scenic.get(str(road.id))
        assert mapped is not None, f"Error identifying associated ID for {road.id}"
        return mapped

    @staticmethod
    def repair_mapping(state, selected_ids, native_ids, roads_by_id):
        return [
            roads_by_id[scenic_id]
            for native_id in native_ids
            for scenic_id in state.metadata.scenic_roads_by_native.get(native_id, ())
            if scenic_id not in selected_ids and scenic_id in roads_by_id
        ]

    def classify(self, state, bubble_roads, roads_by_id):
        # Stand-in for Scenic's strict native classifier. The adapter must use
        # it for ownership changes and mapping repairs, not derive those anew.
        native_ids = tuple(dict.fromkeys(
            native_id for road in bubble_roads
            for native_id in self.module.network_utils.map_scenic_to_metsr_road(state, road)
        ))
        repaired = self.module.network_utils.repair_mapping(
            state, [str(road.id) for road in bubble_roads], native_ids, roads_by_id)
        roads = {str(road.id): road for road in (*bubble_roads, *repaired)}
        active = frozenset(native_ids)
        return Selection(
            tuple(roads.values()), active,
            tuple(road for road in native_ids if road not in state.controlled_roads),
            tuple(road for road in state.controlled_roads if road not in active),
            self.native_extra,
        )

    def select(self, roads=None, state=None):
        return self.module.classify_bubble_roads(
            self.state if state is None else state,
            self.bubble if roads is None else roads,
            self.roads_by_id,
        )

    def test_unmapped_junction_retains_geometry_and_native_ownership_changes(self):
        metadata, controlled = self.state.metadata, set(self.state.controlled_roads)
        result = self.select(iter(self.bubble))
        self.assertEqual(result.roads, (*self.bubble, self.repaired_fragment))
        self.assertEqual(result.native_road_ids, {"587", "-587", "809", ":6244_8"})
        self.assertEqual(set(result.entering), {"-587", "809", ":6244_8"})
        self.assertEqual(result.leaving, ("old-road",))
        self.assertIs(result.extra_native_field, self.native_extra)
        self.assertIs(self.state.metadata, metadata)
        self.assertEqual(self.state.controlled_roads, controlled)
        self.assertNotIn("6265", metadata.roads_by_scenic)
        self.original.assert_called_once_with(
            self.state, (self.approach, self.exit, self.mapped_connector), self.roads_by_id)
        self.assertEqual([call.args[1] for call in self.mapper.call_args_list],
                         [self.approach, self.exit, self.mapped_connector])
        self.repair.assert_called_once()
        self.assertIs(self.module.network_utils.map_scenic_to_metsr_road, self.mapper)
        # Strict mapping outside the bubble classifier remains strict.
        with self.assertRaisesRegex(AssertionError, "6265"):
            self.module.network_utils.map_scenic_to_metsr_road(self.state, self.unmapped_connector)

    def test_mapping_present_for_connector_is_never_discarded(self):
        state = self.make_state(**{"6265": frozenset((":6244_9",))})
        result = self.select(state=state)
        self.assertIn(":6244_9", result.native_road_ids)
        self.assertIn(":6244_9", result.entering)
        self.original.assert_called_once_with(state, self.bubble, self.roads_by_id)
        self.assertIn(self.unmapped_connector,
                      [call.args[1] for call in self.mapper.call_args_list])

    def test_empty_known_mapping_is_delegated_instead_of_treated_as_absent(self):
        state = self.make_state(**{"6265": frozenset()})
        result = self.select(state=state)
        self.original.assert_called_once_with(state, self.bubble, self.roads_by_id)
        self.assertEqual(result.roads, (*self.bubble, self.repaired_fragment))

    def test_missing_ordinary_road_still_fails(self):
        ordinary = Road("missing-ordinary")
        ordinary.network = self.network
        with self.assertRaisesRegex(AssertionError, "missing-ordinary"):
            self.select((*self.bubble, ordinary))
        self.assertIs(self.mapper.call_args.args[1], ordinary)

    def test_same_connector_id_without_network_membership_is_not_exempt(self):
        impostor = Road(6265)
        impostor.network = self.network
        with self.assertRaisesRegex(AssertionError, "6265"):
            self.select((self.approach, impostor))
        self.original.assert_called_once_with(
            self.state, (self.approach, impostor), self.roads_by_id)

    def test_missing_network_evidence_does_not_suppress_mapping_error(self):
        self.unmapped_connector.network = None
        with self.assertRaisesRegex(AssertionError, "6265"):
            self.select()

    def test_network_and_mapping_changes_between_trials_are_not_cached_as_exemptions(self):
        self.select()
        # Same road IDs can have different structural roles in another network.
        another_road = Road(6265)
        Network((another_road,), ())
        with self.assertRaisesRegex(AssertionError, "6265"):
            self.select((another_road,))
        # A later map with the movement represented must acquire its native ID.
        result = self.select(state=self.make_state(**{"6265": frozenset((":new",))}))
        self.assertIn(":new", result.native_road_ids)

    def test_existing_geometry_and_repaired_fragments_appear_once_in_source_order(self):
        roads = (self.repaired_fragment, self.unmapped_connector, self.approach,
                 self.exit, self.approach)
        result = self.select(roads)
        self.assertEqual(result.roads, (self.repaired_fragment, self.unmapped_connector,
                                        self.approach, self.exit))
        self.assertEqual(result.native_road_ids, {"587", "-587", "809"})

    def test_empty_bubble_preserves_native_release_decision(self):
        result = self.select(())
        self.assertEqual(result.roads, ())
        self.assertEqual(result.native_road_ids, frozenset())
        self.assertEqual(result.entering, ())
        self.assertEqual(set(result.leaving), self.state.controlled_roads)

    def test_native_error_propagates_and_finally_restores_hook(self):
        failure = RuntimeError("native ownership failure")
        self.original.side_effect = failure
        try:
            with self.assertRaises(RuntimeError) as caught:
                self.select()
            self.assertIs(caught.exception, failure)
        finally:
            self.restore()
        self.assertIs(self.module.classify_bubble_roads, self.original)
        self.restore()
        self.assertIs(self.module.classify_bubble_roads, self.original)

    def test_restore_does_not_overwrite_later_hook_owner(self):
        later = Mock()
        self.module.classify_bubble_roads = later
        self.restore()
        self.assertIs(self.module.classify_bubble_roads, later)

    def test_restore_releases_network_retained_for_connector_classification(self):
        connector = Road("temporary")
        network = Network((connector,), (connector,))
        reference = weakref.ref(network)
        self.select((connector,))
        # The native classifier only received an empty tuple, so its call
        # history cannot keep this temporary network alive.
        connector = network = None
        self.restore()
        gc.collect()
        self.assertIsNone(reference())


if __name__ == "__main__":
    unittest.main()
