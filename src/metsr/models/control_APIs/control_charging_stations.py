"""Control APIs for charging stations."""

from metsr.models._api_utils import _batch_field_values
from metsr.utils.primitives import _as_list


class ControlChargingStationsMixin:
    """Control APIs for charging stations."""

    # update charging station prices
    def update_charging_prices(self, stationID, stationType, price):
        """Update charging prices for the selected stations and charger levels.

        Scalar levels and prices apply to every station in the batch.
        """
        msg = {"messageType": "updateChargingPrice", "data": []}
        station_ids = _as_list(stationID)
        charger_levels = _batch_field_values(
            stationType, len(station_ids), "stationType", "stationID"
        )
        prices = _batch_field_values(price, len(station_ids), "price", "stationID")
        for station_id, charger_level, station_price in zip(
                station_ids, charger_levels, prices):
            msg["data"].append({"chargingStationId": station_id, "chargerLevel": charger_level, "price": station_price})
        res = self.send_receive_msg(msg, ignore_heartbeats=True)
        assert res["messageType"] == "updateChargingPrice", res["messageType"]
        assert res["status"] in {"ok", "partial"}, res["status"]
        return res

    # Dynamically add one or more charging stations at given coordinates.
    # num_l2/l3/bus: charger counts; price_l2/l3: per-unit prices;
    # z: elevation (default 0.0);
    # transform_coord: set True for projected/local SUMO coordinates.
    # Returns assigned (negative) station IDs.
    def add_charging_station(self, x, y, num_l2, num_l3, num_bus, price_l2, price_l3, z=0.0, transform_coord=False):
        """Create charging stations with the given locations, chargers, and prices."""
        msg = {"messageType": "addChargingStation", "data": []}
        if not isinstance(x, list):
            x = [x]
            y = [y]
            z = [z]
            num_l2 = [num_l2]
            num_l3 = [num_l3]
            num_bus = [num_bus]
            price_l2 = [price_l2]
            price_l3 = [price_l3]
        if not isinstance(z, list):
            z = [z] * len(x)
        if not isinstance(transform_coord, list):
            transform_coord = [transform_coord] * len(x)
        assert len(x) == len(y) == len(z) == len(num_l2) == len(num_l3) == len(num_bus) == len(price_l2) == len(price_l3) == len(transform_coord), \
            "All arguments must have the same length"
        for xi, yi, zi, nl2, nl3, nbus, pl2, pl3, tc in zip(x, y, z, num_l2, num_l3, num_bus, price_l2, price_l3, transform_coord):
            msg["data"].append({"x": xi, "y": yi, "z": zi, "transformCoordinates": tc,
                                "level2ChargerCount": nl2, "level3ChargerCount": nl3,
                                "busChargerCount": nbus, "level2Price": pl2,
                                "level3Price": pl3})
        res = self.send_receive_msg(msg, ignore_heartbeats=True)
        assert res["messageType"] == "addChargingStation", res["messageType"]
        assert res["status"] in {"ok", "partial"}, res["status"]
        return res

    def remove_charging_station(self, stationID):
        """Dynamically remove one or more charging stations by station ID."""
        msg = {"messageType": "removeChargingStation", "data": _as_list(stationID)}
        res = self.send_receive_msg(msg, ignore_heartbeats=True)
        assert res["messageType"] == "removeChargingStation", res["messageType"]
        assert res["status"] in {"ok", "partial"}, res["status"]
        return res

    # Command vehicle(s) to interrupt current activity and go charge.
    # After charging, the vehicle returns to its pre-charging destination.
    def go_charging(self, vehID, veh_type, charger_type=None, cs_id=0):
        """Send vehicles to charge at a chosen or automatically selected station.

        ``veh_type`` is true for private EVs and false for taxis and buses.
        ``cs_id`` is a (negative) station ID, or zero to let the simulator pick
        the station. Vehicles then resume their trips, with any passengers.

        ``charger_type`` overrides the vehicle's charging behavior: 0 (Level 2)
        or 1 (DC fast) for private EVs and taxis, 2 for buses. The vehicle then
        charges only with that type, at ``cs_id`` or at the nearest station
        that has it. Leave it as ``None`` to let the vehicle, or the given
        station, choose. All arguments accept scalars or lists matching
        ``vehID``.

        A record reports ``status='error'`` if no suitable station exists, the
        given station has no charger for the vehicle, or the vehicle is already
        on its way to charge. Its ``errorCode`` is ``INVALID_CHARGER_TYPE`` if
        the vehicle cannot use ``charger_type``, or ``CHARGER_TYPE_UNAVAILABLE``
        if the given station, or every station, lacks that type. With
        ``charging_controlled_by_control_apis`` enabled, no taxi, bus or
        private EV charges without this command.
        """
        msg = {"messageType": "goCharging", "data": []}
        if not isinstance(vehID, list):
            vehID = [vehID]
        if not isinstance(veh_type, list):
            veh_type = [veh_type] * len(vehID)
        if not isinstance(charger_type, list):
            charger_type = [charger_type] * len(vehID)
        if not isinstance(cs_id, list):
            cs_id = [cs_id] * len(vehID)
        assert len(vehID) == len(veh_type) == len(charger_type) == len(cs_id), \
            "vehID, veh_type, charger_type, and cs_id must have the same length"
        for vid, vtype, ctype, csid in zip(vehID, veh_type, charger_type, cs_id):
            record = {"vehicleId": vid, "isPrivate": vtype, "chargingStationId": csid}
            if ctype is not None:
                record["chargerType"] = ctype
            msg["data"].append(record)
        res = self.send_receive_msg(msg, ignore_heartbeats=True)
        assert res["messageType"] == "goCharging", res["messageType"]
        assert res["status"] in {"ok", "partial"}, res["status"]
        return res
