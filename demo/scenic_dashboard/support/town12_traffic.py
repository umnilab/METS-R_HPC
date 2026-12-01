"""Scenic dashboard's Town12 region selection, in OpenDRIVE/Scenic meters."""

from utils.dashboard.traffic import (
    TRAFFIC_PATTERNS,
    install_destination_routing,
    traffic_parameters as region_traffic_parameters,
)

# A 1 km square in Town12's dense southern urban district. CARLA reverses Y;
# the generic selector accounts for SUMO's netOffset before testing these bounds.
CITY_CENTER_BOUNDS = (500.0, -5300.0, 1500.0, -4300.0)


def traffic_parameters(sumo_map, pattern):
    return region_traffic_parameters(sumo_map, pattern, bounds=CITY_CENTER_BOUNDS)
