"""Query APIs for vehicles."""

from metsr.models._api_utils import _batch_field_values, _set_vehicle_pos_refs
from metsr.utils.primitives import _as_list


class QueryVehiclesMixin:
    """Query APIs for vehicles."""

    # By default query public vehicles
    def query_vehicle(self, id = None, private_veh = False, transform_coords = False, *,
                      pos_ref=None):
        """Query the full kinematic state of one or more vehicles.

        Without ``id`` the server returns two lists::

            {
              'publicVehicleIds':  [...],   # IDs of public vehicles (taxis + buses)
              'privateVehicleIds': [...],   # IDs of private vehicles (EV / GV)
              'messageType': 'vehicle'
            }

        With ``id`` each matched vehicle produces::

            {
              'vehicleId': <int> bridge-visible private ID for EV/GV;
                                  internal vehicle ID for taxi/bus,
              'vehicleClass': <int> vehicle class:
                                   0 = GV  (private gasoline vehicle)
                                   1 = ETAXI
                                   2 = EBUS
                                   3 = EV  (private electric vehicle),
              'state':   <int>   trip state (see Vehicle.java):
                                  -1 = NONE_OF_THE_ABOVE (not on network / idle)
                                   0 = PARKING
                                   1 = OCCUPIED_TRIP
                                   2 = INACCESSIBLE_RELOCATION_TRIP
                                   3 = BUS_TRIP
                                   4 = CHARGING_TRIP
                                   5 = CRUISING_TRIP
                                   6 = PICKUP_TRIP
                                   8 = PRIVATE_TRIP,
              'x':       <float> SIM/internal x coordinate; projected/local
                                  SUMO x if transform_coords=True,
              'y':       <float> SIM/internal y coordinate; projected/local
                                  SUMO y if transform_coords=True,
              'z':       <float> elevation,
              'pos_ref': <str> reference point for the vehicle pose,
              'vehicleLength': <float> actual vehicle length in meters,
              'bearing': <float> heading in degrees (0 = north, clockwise),
              'acceleration':     <float> current longitudinal acceleration (m/s²),
              'speed':   <float> current speed (m/s),
              'originZoneId': <int> current trip origin zone ID,
              'destinationZoneId': <int> current trip destination zone ID,
              'originRoadId': <str> original road ID for the trip origin road,
              'destinationRoadId': <str> original road ID for the trip destination road,
              'battery': <float> EV battery energy (kWh, EV classes only),
              'totalEnergyConsumed': <float> EV cumulative energy use (kWh),
              'onRoad':      <bool> whether the vehicle occupies a road-like facility,
              'onConnector': <bool> whether that facility is an intersection connector,
              'segmentId': <str> physical road or connector ID,
               'laneIndex': <int | None> compact 0-based physical-road lane
                                  index; None on a connector,
              'distanceToSegmentEnd': <float> distance to the next junction on a physical
                                 lane, or remaining connector distance (m),
              'sourceRoadId': <str> connector source road when on a connector,
              'targetRoadId': <str> connector target road when on a connector,
              'intersectionId': <int> connector intersection ID,
              'intersectionCollision': <bool> current conflict state,
              'currentParkingRoadId': <str | None> original road ID where the
                                      vehicle is parked or has reserved parking
            }

        Parameters
        ----------
        id : int | list[int] | None
            Vehicle ID(s) to query. Pass ``None`` to get all fleet IDs.
        private_veh : bool | list[bool]
            ``True`` for private vehicles (EV/GV), ``False`` for public
            (taxi/bus). Must match the length of ``id`` if both are lists.
        transform_coords : bool | list[bool]
            ``False`` returns SIM/internal coordinates (WGS-84 lon/lat for
            georeferenced networks). ``True`` returns projected/local SUMO
            coordinates, which can be passed to the CARLA coordinate helpers.
        pos_ref : str | list[str]
            "frontBumper" (default), "center" or "rearBumper" for the pose
            and distance to the segment end. Trip endpoints are unchanged.
        """
        msg = {"messageType": "vehicle"}
        if id is not None:
            ids = _as_list(id)
            flags = _batch_field_values(private_veh, len(ids), "private_veh", "id")
            transforms = _batch_field_values(transform_coords, len(ids), "transform_coords", "id")
            msg["data"] = [
                {"vehicleId": vid, "isPrivate": private, "transformCoordinates": local}
                for vid, private, local in zip(ids, flags, transforms)
            ]

        _set_vehicle_pos_refs(msg.get("data", []), pos_ref)
        res = self.send_receive_msg(msg, ignore_heartbeats=True)
        assert res["messageType"] == "vehicle", res["messageType"]
        return res

    def query_vehicle_route(self, id = None, private_veh = False, *, pos_ref=None):
        """Query the currently assigned remaining route of one or more vehicles.

        This reads the route already assigned by METS-R; it does not calculate
        or change a route. Without ``id`` the server returns the public and
        private vehicle ID indexes. With IDs, each record contains an interleaved
        ``segmentIds`` path (physical roads and connectors),
        connector-aware remaining distance, and mean/P90 travel-time metrics.
        For a queued vehicle with ``ROUTE_NOT_AVAILABLE``, call
        :meth:`query_route_between_roads` with ``vehicle_id`` for a forecast.

        Parameters
        ----------
        id : int | list[int] | None
            Vehicle ID(s) to query, or ``None`` for the fleet ID indexes.
        private_veh : bool | list[bool]
            ``True`` for private vehicles (EV/GV), ``False`` for public
            vehicles (taxi/bus). A scalar is broadcast across a batch.
        pos_ref : str | list[str]
            "frontBumper" (default), "center" or "rearBumper" for
            ``distanceToSegmentEnd``. Route metrics retain their native values.
        """
        msg = {"messageType": "vehicleRoute"}
        if id is not None:
            vehicle_ids = _as_list(id)
            private_flags = _batch_field_values(
                private_veh, len(vehicle_ids), "private_veh", batch_name="id"
            )
            msg["data"] = [
                {"vehicleId": vehicle_id, "isPrivate": private_flag}
                for vehicle_id, private_flag in zip(vehicle_ids, private_flags)
            ]

        _set_vehicle_pos_refs(msg.get("data", []), pos_ref)
        res = self.send_receive_msg(msg, ignore_heartbeats=True)
        assert res["messageType"] == "vehicleRoute", res["messageType"]
        return res

    def query_on_road_vehicles(self, roadID=None):
        """Query IDs for vehicles on active physical or connector roads.

        Connector IDs use ``<sourceRoadID>_<targetRoadID>``. Per-road records
        identify them with ``isConnector=True`` and ``laneIndex=None``.
        """
        msg = {"messageType": "onRoadVehicles"}
        if roadID is not None:
            msg["data"] = roadID
        res = self.send_receive_msg(msg, ignore_heartbeats=True)
        assert res["messageType"] == "onRoadVehicles", res["messageType"]
        return res
