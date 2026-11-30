"""Keep CARLA-only junction geometry out of METS-R road ownership requests."""
from __future__ import annotations

from dataclasses import replace
from functools import wraps
from typing import Any, Callable


def install_bubble_mapping(routing_module: Any = None) -> Callable[[], None]:
    """Adapt bubble classification for junction movements omitted by SUMO.

    A physical OpenDRIVE junction connector may have no SUMO counterpart. It
    still belongs to the connected CARLA bubble, but has no METS-R road to
    acquire. Only explicitly identified Scenic connecting roads qualify.
    Missing ordinary-road mappings retain the native classifier's error.

    The adjustment is confined to classification; topology, spawn/vehicle
    mappings, and immutable network metadata are not changed. Restore the hook
    when the worker batch ends.
    """
    if routing_module is None:
        from scenic.simulators.metsr import routing_utils as routing_module

    original = routing_module.classify_bubble_roads
    cached_network = None
    connector_identities: frozenset[int] = frozenset()

    def is_connector(road):
        nonlocal cached_network, connector_identities
        network = getattr(road, "network", None)
        if network is None:
            return False
        if network is not cached_network:
            # Keep only one network's static identity index for this batch.
            cached_network = network
            connector_identities = frozenset(
                id(connector) for connector in getattr(network, "connectingRoads", ())
            )
        return id(road) in connector_identities

    @wraps(original)
    def classify_bubble_roads(state, bubble_roads, scenic_roads_by_id):
        roads = tuple(bubble_roads)
        mapping = state.metadata.roads_by_scenic
        represented = tuple(
            road for road in roads
            if mapping.get(str(road.id)) is not None or not is_connector(road)
        )
        selection = original(state, represented, scenic_roads_by_id)
        if len(represented) == len(roads):
            return selection
        # Keep omitted connectors in their original order, together with any
        # extra Scenic fragments found by the native shared-road repair.
        physical_roads = {
            str(road.id): road for road in (*roads, *selection.roads)
        }
        return replace(selection, roads=tuple(physical_roads.values()))

    routing_module.classify_bubble_roads = classify_bubble_roads

    def restore():
        nonlocal cached_network, connector_identities
        if routing_module.classify_bubble_roads is classify_bubble_roads:
            routing_module.classify_bubble_roads = original
        cached_network = None
        connector_identities = frozenset()

    return restore
