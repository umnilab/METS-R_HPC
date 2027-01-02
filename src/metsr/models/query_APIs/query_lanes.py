"""Queries for physical-lane access permissions."""
from collections.abc import Mapping

from metsr.utils.primitives import _as_list


class QueryLanesMixin:
    def query_lane_access(self, lanes=None):
        """Inspect lane permissions, or all controlled lanes when omitted.

        Each selector is a SUMO lane ID string, an internal integer lane ID,
        or a mapping containing exactly one of ``laneOrigId`` and ``laneId``.
        Results include current/default categories and timed rules. A record
        may report ``INVALID_LANE_ACCESS`` even when the envelope is successful.
        """
        message = {"messageType": "getLaneAccess"}
        if lanes is not None:
            selectors = []
            for lane in _as_list(lanes):
                if isinstance(lane, str):
                    lane = {"laneOrigId": lane}
                elif isinstance(lane, int) and not isinstance(lane, bool):
                    lane = {"laneId": lane}
                if not isinstance(lane, Mapping) or set(lane) not in ({"laneId"}, {"laneOrigId"}):
                    raise ValueError("Each lane selector must specify laneId or laneOrigId")
                selectors.append(dict(lane))
            message["data"] = selectors
        response = self.send_receive_msg(message, ignore_heartbeats=True, return_errors=True)
        if (not isinstance(response, dict) or response.get("messageType") != "getLaneAccess"
                or response.get("status") not in {"ok", "partial"}):
            raise RuntimeError(f"METS-R SIM rejected getLaneAccess: {response}")
        return response
