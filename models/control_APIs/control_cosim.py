"""Control APIs for cosim."""

import math

from models._api_utils import (
    _batch_field_values, _optional_vehicle_lengths, _optional_vehicle_parameters,
    _set_pos_ref, _set_vehicle_pos_refs,
)
from utils.primitives import _as_list, _broadcast, _is_sequence


class ControlCosimMixin:
    """Control APIs for cosim."""

    # set the road for co-simulation
    def set_cosim_road(self, roadID, *, pos_ref="frontBumper"):
        """Hand one or more roads from native simulation to co-simulation.

        The latest simulator validates every vehicle on a road before freezing
        native control. Per-road failures use ``status='error'``,
        ``errorCode='FREEZE_BLOCKED'``, and ``retryable``; the top-level status
        becomes ``partial``. Successful records include ``connectorIds``.
        ``pos_ref`` selects the reference for a blocking vehicle's distance.
        Callers should inspect every returned ``data`` record before treating a
        road as externally controlled.
        """
        msg = {
                "messageType": "setCoSimRoad",
                "data": []
              }
        for i in _as_list(roadID):
            msg['data'].append(i)
        _set_pos_ref(msg, pos_ref)
        res = self.send_receive_msg(msg, ignore_heartbeats=True)
        assert res["messageType"] == "setCoSimRoad", res["messageType"]
        assert res["status"] in {"ok", "partial"}, res["status"]
        return res

    # release the road for co-simulation
    def release_cosim_road(self, roadID):
        """Return one or more roads to native METS-R SIM control.

        A release that cannot yet place its vehicles safely returns a per-road
        ``status='error'`` record with ``errorCode`` and ``retryable``; the
        top-level status becomes ``partial``. Successful records include
        ``releasedConnectorIds`` and ``connectorIds``. Retry transient records
        after advancing the simulation.
        """
        msg = {
                "messageType": "releaseCoSimRoad",
                "data": []
              }
        if not isinstance(roadID, list):
            roadID = [roadID]
        for i in roadID:
            msg['data'].append(i)
        res = self.send_receive_msg(msg, ignore_heartbeats=True)
        assert res["messageType"] == "releaseCoSimRoad", res["messageType"]
        assert res["status"] in {"ok", "partial"}, res["status"]
        return res

    def enter_road_from_queue(self, vehID = None, roadID = None, private_veh = None,
                              internal_vehicle_id = None, requests = None):
        """Release queued vehicle(s) onto co-simulation road(s).

        The latest METS-R SIM keeps vehicles from automatically spawning onto
        roads marked ``Road.COSIM``. Query the queue with
        :meth:`query_entering_vehicle_queue` or
        :meth:`query_cosim_entering_vehicle_queue`, then call this method when
        the external simulator is ready to spawn a queued vehicle.

        Parameters
        ----------
        vehID : int | list[int] | None
            Visible vehicle ID. For private EV/GV this is the private/external
            ID returned by the co-sim bridge; for taxis/buses it is the internal
            vehicle ID. If omitted with ``roadID``, the road queue head is
            released.
        roadID : str | list[str] | None
            Optional SUMO/original road ID. If omitted, all co-sim entering
            queues are searched for ``vehID``.
        private_veh : bool | list[bool] | None
            Optional vehicle-type filter. ``True`` means private EV/GV,
            ``False`` means public taxi/bus.
        internal_vehicle_id : int | list[int] | None
            Optional internal METS-R vehicle ID, useful when visible private IDs
            are not available.
        requests : dict | list[dict] | None
            Fully formed simulator request record(s). When provided, other
            parameters are ignored.

        Notes
        -----
        A temporarily blocked or occupied entry lane is reported per record
        as ``status='error'`` with ``retryable=True`` and an ``errorCode``.
        """
        msg = {"messageType": "enterRoadFromQueue", "data": []}
        if requests is not None:
            msg["data"] = _as_list(requests)
        else:
            if vehID is None and roadID is None and internal_vehicle_id is None:
                raise ValueError("vehID, roadID, internal_vehicle_id, or requests is required")

            lengths = [
                len(value) for value in (vehID, roadID, private_veh, internal_vehicle_id)
                if _is_sequence(value) and not isinstance(value, str)
            ]
            count = max(lengths) if lengths else 1
            veh_ids = _broadcast(vehID, count)
            road_ids = _broadcast(roadID, count)
            private_flags = _broadcast(private_veh, count)
            internal_ids = _broadcast(internal_vehicle_id, count)

            for vid, rid, prv, internal_id in zip(veh_ids, road_ids, private_flags, internal_ids):
                record = {}
                if vid is not None:
                    record["vehicleId"] = vid
                if internal_id is not None:
                    record["internalVehicleId"] = internal_id
                if prv is not None:
                    record["isPrivate"] = prv
                if rid is not None:
                    record["roadId"] = rid
                msg["data"].append(record)

        res = self.send_receive_msg(msg, ignore_heartbeats=True)
        assert res["messageType"] == "enterRoadFromQueue", res["messageType"]
        assert res["status"] in {"ok", "partial"}, res["status"]
        return res

    def initialize_cosim_vehicle(
            self,
            vehID,
            x,
            y,
            bearing,
            destination_road_id = None,
            speed = 0,
            z = 0.0,
            private_veh = True,
            transform_coords = False,
            length = None,
            segment_id = None, *, connector_path_id=None, pos_ref=None,
            vehicle_mass=None, battery_capacity=None, initial_soc=None,
            meters_per_kwh=None, energy_parameters=None):
        """Create private EVs directly at authoritative co-simulation poses.

        ``pos_ref`` selects "frontBumper" (default), "center" or "rearBumper".
        METS-R SIM resolves the vehicle length and map-matches the front bumper against the
        controlled physical roads and intersection connectors. ``segment_id``
        is an optional physical-road or connector hint. ``destination_road_id``
        must be a physical METS-R road with a destination zone. The server rejects
        overlaps instead of shifting the requested pose.

        All arguments accept scalars or batches matching ``vehID``. Public fleet
        vehicles are not supported by this command and produce a per-record
        ``UNSUPPORTED_VEHICLE_TYPE`` response.
        Optional creation-only parameters accept scalars or per-record lists:
        ``vehicle_mass`` (kg), ``battery_capacity`` (kWh), ``initial_soc`` (0..1),
        ``meters_per_kwh``, and ``energy_parameters`` (native coefficient names).
        """
        if destination_road_id is None:
            raise ValueError("destination_road_id is required")

        msg = {"messageType": "initializeCoSimVeh", "data": []}
        veh_ids = _as_list(vehID)
        count = len(veh_ids)
        xs = _batch_field_values(x, count, "x")
        ys = _batch_field_values(y, count, "y")
        zs = _batch_field_values(z, count, "z")
        bearings = _batch_field_values(bearing, count, "bearing")
        speeds = _batch_field_values(speed, count, "speed")
        private_flags = _batch_field_values(private_veh, count, "private_veh")
        transform_flags = _batch_field_values(
            transform_coords, count, "transform_coords"
        )
        vehicle_lengths = _optional_vehicle_lengths(
            length, count, batch_name="vehicleId"
        )
        segment_ids = _batch_field_values(segment_id, count, "segment_id")
        path_ids = _batch_field_values(connector_path_id, count, "connector_path_id")
        destination_ids = _batch_field_values(
            destination_road_id, count, "destination_road_id"
        )

        for (veh_id, x_value, y_value, z_value, bearing_value, speed_value,
             private_flag, transform_flag, vehicle_length, segment_hint,
             destination_id, path_id) in zip(
                veh_ids, xs, ys, zs, bearings, speeds, private_flags,
                transform_flags, vehicle_lengths, segment_ids,
                destination_ids, path_ids):
            record = {
                "vehicleId": veh_id,
                "isPrivate": private_flag,
                "x": x_value,
                "y": y_value,
                "z": z_value,
                "bearing": bearing_value,
                "speed": speed_value,
                "transformCoordinates": transform_flag,
                "destinationRoadId": destination_id,
            }
            if path_id is not None:
                if segment_hint is None:
                    raise ValueError("connector_path_id requires segment_id")
                record["connectorPathId"] = path_id
            if vehicle_length is not None:
                record["vehicleLength"] = vehicle_length
            if segment_hint is not None:
                record["segmentId"] = segment_hint
            msg["data"].append(record)

        parameters = _optional_vehicle_parameters(len(veh_ids), "veh_ids",
            vehicle_mass=vehicle_mass, battery_capacity=battery_capacity,
            initial_soc=initial_soc, meters_per_kwh=meters_per_kwh,
            energy_parameters=energy_parameters)
        for record, values in zip(msg["data"], parameters):
            record.update(values)

        _set_vehicle_pos_refs(msg["data"], pos_ref)
        res = self.send_receive_msg(msg, ignore_heartbeats=True)
        assert res["messageType"] == "initializeCoSimVeh", res["messageType"]
        assert res["status"] in {"ok", "partial"}, res["status"]
        return res

    # Teleport a vehicle to an authoritative pose on a controlled segment.
    def teleport_cosim_vehicle(
            self,
            vehID,
            x,
            y,
            bearing,
            speed = 0,
            z = 0.0,
            private_veh = False,
            transform_coords = False,
            segment_id = None,
            lane_index = None,
            connector_path_id = None,
            pose_only = False, *, pos_ref=None, segment_resolution=None):
        """Apply an authoritative external pose to a co-simulation vehicle.

        ``pos_ref`` selects "frontBumper" (default), "center" or "rearBumper"
        per vehicle. METS-R SIM uses each vehicle's own length. With segment_resolution set
        to "routeProjection", METS-R projects the pose on its assigned route.
        A miss retains membership. Stop writing poses after releasedFromCoSim.

        By default a segment_id is authoritative ("explicit"). Omitting
        it retains membership ("retain"). Only explicit updates can select
        a lane_index or connector_path_id. Legacy pose_only remains supported.
        """
        msg = {
                "messageType": "teleportCoSimVeh",
                "data": []
                }
        veh_ids = _as_list(vehID)
        count = len(veh_ids)
        xs = _batch_field_values(x, count, "x")
        ys = _batch_field_values(y, count, "y")
        zs = _batch_field_values(z, count, "z")
        bearings = _batch_field_values(bearing, count, "bearing")
        speeds = _batch_field_values(speed, count, "speed")
        private_flags = _batch_field_values(private_veh, count, "private_veh")
        transform_flags = _batch_field_values(
            transform_coords, count, "transform_coords"
        )
        segment_ids = _batch_field_values(segment_id, count, "segment_id")
        lane_indices = _batch_field_values(lane_index, count, "lane_index")
        connector_path_ids = _batch_field_values(
            connector_path_id, count, "connector_path_id"
        )
        resolutions = _batch_field_values(segment_resolution, count, "segment_resolution")
        pose_only_flags = _batch_field_values(pose_only, count, "pose_only")

        for (veh_id, x_value, y_value, z_value, bearing_value, speed_value,
             private_flag, transform_flag, selected_segment,
             selected_lane, selected_connector_path, pose_only_flag, resolution) in zip(
                veh_ids,
                xs,
                ys,
                zs,
                bearings,
                speeds,
                private_flags,
                transform_flags,
                segment_ids,
                lane_indices,
                connector_path_ids,
                pose_only_flags, resolutions):
            record = {
                "vehicleId": veh_id,
                "x": x_value,
                "y": y_value,
                "z": z_value,
                "bearing": bearing_value,
                "speed": speed_value,
                "isPrivate": private_flag,
                "transformCoordinates": transform_flag,
            }
            if resolution is not None:
                allowed = ("explicit",) if selected_segment is not None else ("retain", "routeProjection")
                if resolution not in allowed or (pose_only_flag and resolution != "retain"):
                    raise ValueError("segment_resolution conflicts with segment_id or pose_only")
                record["segmentResolution"] = resolution
            if not isinstance(pose_only_flag, bool):
                raise ValueError("pose_only must be a boolean for each vehicle")
            if pose_only_flag:
                if any(value is not None for value in (
                        selected_segment, selected_lane, selected_connector_path)):
                    raise ValueError(
                        "pose_only cannot be combined with segment, lane, "
                        "or connector-path selectors"
                    )
                for field in ("x", "y", "z", "bearing", "speed"):
                    value = record[field]
                    try:
                        number = float(value)
                    except (TypeError, ValueError, OverflowError):
                        number = math.nan
                    if isinstance(value, bool) or not math.isfinite(number):
                        raise ValueError(f"pose_only {field} must be finite")
                    record[field] = number
                record["poseOnly"] = True
            if selected_lane is not None and selected_connector_path is not None:
                raise ValueError(
                    "lane_index and connector_path_id are mutually exclusive"
                )
            if (selected_lane is not None or selected_connector_path is not None) \
                    and selected_segment is None:
                raise ValueError(
                    "lane_index and connector_path_id require segment_id"
                )
            if selected_segment is not None:
                record["segmentId"] = selected_segment
            if selected_lane is not None:
                record["laneIndex"] = selected_lane
            if selected_connector_path is not None:
                record["connectorPathId"] = selected_connector_path
            msg["data"].append(record)
        _set_vehicle_pos_refs(msg["data"], pos_ref)
        res = self.send_receive_msg(msg, ignore_heartbeats=True)
        assert res["messageType"] == "teleportCoSimVeh", res["messageType"]
        assert res["status"] in {"ok", "partial"}, res["status"]
        return res

    def teleport_digital_twin_vehicle(
            self,
            vehID,
            segment_id = None,
            lane_index = None,
            distance_to_segment_end = None,
            private_veh = False,
            x = None,
            y = None,
            transform_coords = False,
            z = None,
            connector_path_id = None,
            position_type = None, *, pos_ref=None, bearing=None):
        """Teleport digital-twin vehicles by segment distance or coordinates.

        Each record uses exactly one position mode. Coordinate mode takes
        ``x``/``y`` and optional ``z`` and lets METS-R match a native road or
        connector. Segment mode takes ``segment_id`` plus
        ``distance_to_segment_end`` and optionally ``lane_index`` for a road or
        ``connector_path_id`` for a connector. Set ``position_type`` explicitly
        or let this client infer it from the supplied fields.

        ``pos_ref`` selects "frontBumper" (default), "center" or "rearBumper"
        for both modes. For coordinate conversion, supply the target ``bearing``
        clockwise from north or let METS-R SIM use the vehicle's current bearing.

        The server rejects co-simulation targets, co-simulation-owned
        vehicles, invalid geometry, and overlapping placements. Record errors
        make the top-level response ``partial``.
        """
        msg = {
                "messageType": "teleportDigitalTwinVeh",
                "data": []
                }
        veh_ids = _as_list(vehID)
        count = len(veh_ids)

        segment_ids = _batch_field_values(segment_id, count, "segment_id")
        lane_indices = _batch_field_values(lane_index, count, "lane_index")
        distances = _batch_field_values(
            distance_to_segment_end, count, "distance_to_segment_end"
        )
        private_flags = _batch_field_values(private_veh, count, "private_veh")
        xs = _batch_field_values(x, count, "x")
        ys = _batch_field_values(y, count, "y")
        zs = _batch_field_values(z, count, "z")
        transform_flags = _batch_field_values(
            transform_coords, count, "transform_coords"
        )
        connector_path_ids = _batch_field_values(
            connector_path_id, count, "connector_path_id"
        )
        position_types = _batch_field_values(
            position_type, count, "position_type"
        )
        bearings = _batch_field_values(bearing, count, "bearing")

        for (veh_id, segment, lane, distance, private_flag, x_value, y_value,
             z_value, transform_flag, connector_path, requested_mode, heading) in zip(
                veh_ids, segment_ids, lane_indices, distances, private_flags,
                xs, ys, zs, transform_flags, connector_path_ids,
                position_types, bearings):
            if lane == -1:
                lane = None

            has_coordinates = any(
                value is not None for value in (x_value, y_value, z_value)
            )
            has_segment_position = any(
                value is not None
                for value in (segment, lane, connector_path, distance)
            )
            if requested_mode is None:
                if has_coordinates and has_segment_position:
                    raise ValueError(
                        "digital-twin teleport cannot mix coordinate and segment fields"
                    )
                if has_coordinates:
                    mode = "coordinate"
                elif has_segment_position:
                    mode = "segment"
                else:
                    raise ValueError(
                        "digital-twin teleport requires coordinates or a segment position"
                    )
            elif isinstance(requested_mode, str):
                mode = requested_mode.lower()
            else:
                raise ValueError("position_type must be 'coordinate' or 'segment'")

            if mode not in {"coordinate", "segment"}:
                raise ValueError("position_type must be 'coordinate' or 'segment'")

            record = {
                "vehicleId": veh_id,
                "isPrivate": private_flag,
                "positionType": mode,
            }

            if mode == "coordinate":
                if has_segment_position:
                    raise ValueError(
                        "coordinate digital-twin teleport cannot include segment, "
                        "distance, lane, or connector-path fields"
                    )
                if x_value is None or y_value is None:
                    raise ValueError(
                        "coordinate digital-twin teleport requires both x and y"
                    )
                record["x"] = x_value
                record["y"] = y_value
                if z_value is not None:
                    record["z"] = z_value
                record["transformCoordinates"] = transform_flag
                if heading is not None:
                    record["bearing"] = heading
            else:
                if heading is not None:
                    raise ValueError("bearing applies only to coordinate teleport")
                if has_coordinates:
                    raise ValueError(
                        "segment digital-twin teleport cannot include x, y, or z"
                    )
                if transform_flag:
                    raise ValueError(
                        "transform_coords applies only to coordinate teleport"
                    )
                if segment is None or distance is None:
                    raise ValueError(
                        "segment digital-twin teleport requires segment_id and "
                        "distance_to_segment_end"
                    )
                if lane is not None and connector_path is not None:
                    raise ValueError(
                        "lane_index and connector_path_id are mutually exclusive"
                    )
                record["segmentId"] = segment
                record["distanceToSegmentEnd"] = distance
                if lane is not None:
                    record["laneIndex"] = lane
                if connector_path is not None:
                    record["connectorPathId"] = connector_path

            msg["data"].append(record)
        _set_vehicle_pos_refs(msg["data"], pos_ref)
        res = self.send_receive_msg(msg, ignore_heartbeats=True)
        assert res["messageType"] == "teleportDigitalTwinVeh", res["messageType"]
        assert res["status"] in {"ok", "partial"}, res["status"]
        return res

    def cancel_cosim_vehicle(self, vehID, private_veh=False):
        """Cancel external vehicle ownership and return the server reply unchanged.

        Vehicle IDs and private-vehicle flags accept scalars or equal-length
        batches. Visualization annotations are cleared only when a matching
        reply explicitly confirms successful cancellation.
        """
        vehicle_ids = _as_list(vehID)
        private_flags = _batch_field_values(
            private_veh, len(vehicle_ids), "private_veh"
        )
        if any(not isinstance(flag, bool) for flag in private_flags):
            raise ValueError("private_veh must be a boolean for each vehicle")
        msg = {
            "messageType": "cancelCoSimVeh",
            "data": [{"vehicleId": vehicle_id, "isPrivate": private_flag}
                     for vehicle_id, private_flag in zip(vehicle_ids, private_flags)],
        }
        response = self.send_receive_msg(msg, ignore_heartbeats=True)
        if (not isinstance(response, dict)
                or response.get("messageType") != "cancelCoSimVeh"
                or response.get("status") not in ("ok", "partial")
                or not isinstance(response.get("data"), (list, tuple))):
            return response

        requested_namespaces = {}
        for vehicle_id, private_flag in zip(vehicle_ids, private_flags):
            requested_namespaces.setdefault(str(vehicle_id), set()).add(private_flag)
        cancelled_keys = set()
        for record in response["data"]:
            if (not isinstance(record, dict) or record.get("vehicleId") is None
                    or record.get("status") != "ok"
                    or record.get("cancelled") is not True
                    or record.get("controlMode") != "native"
                    or record.get("externalPoseAuthoritative") is not False):
                continue
            vehicle_id = str(record["vehicleId"])
            namespaces = requested_namespaces.get(vehicle_id, set())
            if "isPrivate" in record:
                private_flag = record["isPrivate"]
                if isinstance(private_flag, bool) and private_flag in namespaces:
                    cancelled_keys.add((private_flag, vehicle_id))
        if cancelled_keys:
            with self.viz_stream_lock:
                self._attack_vehicle_keys.difference_update(cancelled_keys)
        return response
