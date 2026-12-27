"""Control APIs for bus."""

from models._api_utils import (
    _batch_field_values, _optional_vehicle_lengths, _optional_vehicle_parameters,
)
from utils.primitives import _as_list, _is_sequence


class ControlBusMixin:
    """Control APIs for bus."""

    # assign bus
    def add_bus_route(self, routeName, zone, road, paths = None):
        """Create named bus routes with stop zones, stop roads, and optional paths.

        For N stops, ``paths`` contains N-1 lists of directed road IDs. Each
        segment includes both its origin and destination stop roads. Supplying
        paths selects the native ``addBusRouteWithPath`` endpoint.
        """
        has_paths = paths is not None
        if not has_paths:
            msg = {
                    "messageType": "addBusRoute",
                    "data": []
                    }
        else:
            msg = {
                    "messageType": "addBusRouteWithPath",
                    "data": []
                    }
        if not _is_sequence(routeName):
            routeName = [routeName]
            zone = [zone]
            road = [road]
            paths = [paths]
        count = len(routeName)
        zones = _batch_field_values(zone, count, "zone", "routeName")
        roads = _batch_field_values(road, count, "road", "routeName")
        route_paths = _batch_field_values(paths, count, "paths", "routeName")

        for name, stop_zones, stop_roads, path in zip(routeName, zones, roads, route_paths):
            record = {"routeName": name, "stopZoneIds": stop_zones, "stopRoadIds": stop_roads}
            if has_paths:
                record["pathRoadIds"] = path
            msg["data"].append(record)
        res = self.send_receive_msg(msg, ignore_heartbeats=True)

        if not has_paths:
            assert res["messageType"] == "addBusRoute", res["messageType"]
        else:
            assert res["messageType"] == "addBusRouteWithPath", res["messageType"]
        assert res["status"] in {"ok", "partial"}, res["status"]
        return res

    def add_bus_run(self, routeName, departTime):
        """Schedule bus runs with per-stop departure ticks.

        A scalar ``routeName`` and a tick list create ONE run: the list gives
        that run's earliest departure at each stop, not successive runs.
        For several runs, pass repeated route names and a nested tick list,
        e.g. ``add_bus_run(["A", "A"], [[100, 100, 100], [400, 400, 400]])``.
        Repeating a run's starting tick at every stop lets actual travel time
        determine intermediate departures without adding timetable holds.
        """
        msg = {
                "messageType": "addBusRun",
                "data": []
                }
        if not _is_sequence(routeName):
            routeName = [routeName]
            departTime = [departTime]
        departures = _batch_field_values(departTime, len(routeName), "departTime", "routeName")

        for name, ticks in zip(routeName, departures):
            msg["data"].append({"routeName": name, "departureTicks": ticks})
        res = self.send_receive_msg(msg, ignore_heartbeats=True)
        assert res["messageType"] == "addBusRun", res["messageType"]
        assert res["status"] in {"ok", "partial"}, res["status"]
        return res

    def insert_bus_stop(self, busID, routeName, zoneID, roadName, stopIndex):
        """Insert a zone and road stop at a specified index on a bus route.

        Scalar arguments are broadcast across a batch of ``busID`` values;
        lists must match its length.
        """
        msg = {
                "messageType": "insertStopToRoute",
                "data": []
                }
        bus_ids = _as_list(busID)
        count = len(bus_ids)
        for bus_id, route_name, zone_id, road_id, index in zip(
                bus_ids,
                _batch_field_values(routeName, count, "routeName", "busID"),
                _batch_field_values(zoneID, count, "zoneID", "busID"),
                _batch_field_values(roadName, count, "roadName", "busID"),
                _batch_field_values(stopIndex, count, "stopIndex", "busID")):
            msg["data"].append({"busId": bus_id, "routeName": route_name, "stopZoneId": zone_id, "stopRoadId": road_id, "stopIndex": index})

        res = self.send_receive_msg(msg, ignore_heartbeats=True)
        assert res["messageType"] == "insertStopToRoute", res["messageType"]
        assert res["status"] in {"ok", "partial"}, res["status"]
        return res

    def remove_bus_stop(self, busID, routeName, stopIndex):
        """Remove the stop at a specified index from a bus route.

        Scalar arguments are broadcast across a batch of ``busID`` values;
        lists must match its length.
        """
        msg = {
                "messageType": "removeStopFromRoute",
                "data": []
                }
        bus_ids = _as_list(busID)
        count = len(bus_ids)
        for bus_id, route_name, index in zip(
                bus_ids,
                _batch_field_values(routeName, count, "routeName", "busID"),
                _batch_field_values(stopIndex, count, "stopIndex", "busID")):
            msg["data"].append({"busId": bus_id, "routeName": route_name, "stopIndex": index})

        res = self.send_receive_msg(msg, ignore_heartbeats=True)
        assert res["messageType"] == "removeStopFromRoute", res["messageType"]
        assert res["status"] in {"ok", "partial"}, res["status"]
        return res

    def assign_request_to_bus(self, busID, reqID):
        """Match existing pending bus request(s) to bus(es).

        The latest METS-R SIM Control API separates bus-request creation from
        assignment. Use ``add_bus_requests`` first, read the returned
        ``reqID``, then pass ``busID`` and ``reqID`` here.
        """
        msg = {
                "messageType": "assignRequestToBus",
                "data": []
                }
        if not isinstance(busID, list):
            busID = [busID]
        if not isinstance(reqID, list):
            reqID = [reqID] * len(busID)
        assert len(busID) == len(reqID), "busID and reqID must have the same length"

        for bus_id, req_id in zip(busID, reqID):
            msg["data"].append({"busId": bus_id, "requestId": req_id})
        res = self.send_receive_msg(msg, ignore_heartbeats=True)
        assert res["messageType"] == "assignRequestToBus", res["messageType"]
        assert res["status"] in {"ok", "partial"}, res["status"]
        return res

    def add_bus_requests(self, zoneID, dest, num, max_waiting_time = None):
        """Add one or more pending bus requests.

        ``max_waiting_time`` is optional and uses simulation ticks. It maps to
        the API field ``maxWaitTicks``. When it is positive, the simulator
        overrides the request's default waiting tolerance.
        """
        msg = {
                "messageType": "addBusRequests",
                "data": []
                }
        if not isinstance(zoneID, list):
            zoneID = [zoneID]
        if not isinstance(dest, list):
            dest = [dest] * len(zoneID)
        if not isinstance(num, list):
            num = [num] * len(zoneID)
        if max_waiting_time is None:
            max_waiting_time = [None] * len(zoneID)
        elif not isinstance(max_waiting_time, list):
            max_waiting_time = [max_waiting_time] * len(zoneID)
        assert len(zoneID) == len(dest) == len(num) == len(max_waiting_time), \
            "zoneID, dest, num, and max_waiting_time must have the same length"

        for zoneID, dest, num, max_wait in zip(zoneID, dest, num, max_waiting_time):
            record = {"originZoneId": zoneID, "destinationZoneId": dest, "passengerCount": num}
            if max_wait is not None:
                record["maxWaitTicks"] = max_wait
            msg["data"].append(record)
        res = self.send_receive_msg(msg, ignore_heartbeats=True)
        assert res["messageType"] == "addBusRequests", res["messageType"]
        assert res["status"] in {"ok", "partial"}, res["status"]
        return res

    # Spawn e-buses on existing named route(s).
    # routeName: route name or list of route names; num: buses to spawn per route.
    # Returns spawned vehicle IDs grouped by route.
    def add_bus(self, routeName, num, length = None, *,
            vehicle_mass=None, battery_capacity=None, initial_soc=None,
            meters_per_kwh=None, energy_parameters=None, service_type=None):
        """Spawn e-buses, optionally with a custom length in meters.

        ``length`` may be a scalar or one value per route. When omitted, the
        simulator uses ``DEFAULT_VEHICLE_LENGTH``. Each successful record
        returns the applied ``vehicleLength`` together with the spawned ``vehicleIds``.
        Optional creation-only parameters accept scalars or per-record lists:
        ``vehicle_mass`` (kg), ``battery_capacity`` (kWh), ``initial_soc`` (0..1),
        ``meters_per_kwh``, and ``energy_parameters`` (native coefficient names).
        ``service_type`` selects FIXED_ROUTE (default) or MICROTRANSIT.
        """
        msg = {"messageType": "addBus", "data": []}
        route_names = _as_list(routeName)
        counts = _batch_field_values(
            num, len(route_names), "num", batch_name="routeName"
        )
        lengths = _optional_vehicle_lengths(length, len(route_names), "routeName")
        for route_name, count, vehicle_length in zip(
                route_names, counts, lengths):
            record = {"routeName": route_name, "vehicleCount": count}
            if vehicle_length is not None:
                record["vehicleLength"] = vehicle_length
            msg["data"].append(record)
        parameters = _optional_vehicle_parameters(len(route_names), "route_names",
            vehicle_mass=vehicle_mass, battery_capacity=battery_capacity,
            initial_soc=initial_soc, meters_per_kwh=meters_per_kwh,
            energy_parameters=energy_parameters)
        for record, values in zip(msg["data"], parameters):
            record.update(values)
        for record, service in zip(msg["data"], _batch_field_values(
                service_type, len(route_names), "service_type", "routeName")):
            if service is not None:
                if service not in {"FIXED_ROUTE", "MICROTRANSIT"}:
                    raise ValueError("service_type must be FIXED_ROUTE or MICROTRANSIT")
                record["serviceType"] = service

        res = self.send_receive_msg(msg, ignore_heartbeats=True)
        assert res["messageType"] == "addBus", res["messageType"]
        assert res["status"] in {"ok", "partial"}, res["status"]
        return res
