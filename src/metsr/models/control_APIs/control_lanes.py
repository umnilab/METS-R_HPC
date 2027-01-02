"""Controls for physical-lane access permissions."""
from copy import deepcopy
from collections.abc import Mapping

from metsr.utils.primitives import _as_list


class ControlLanesMixin:
    def set_access_controlled_lane(self, policies):
        """Replace complete access policies for existing physical lanes.

        Pass a policy mapping or a list. Each identifies ``laneOrigId`` or
        ``laneId`` and supplies ``defaultAllowedVehicles`` and optional ``rules``.
        Rules use ``beginTick``, exclusive ``endTick``, and ``allowedVehicles``.
        Categories are private_gv, private_ev, taxi, bus, microtransit, or all.
        An empty category list closes access; use ["all"] for unrestricted access.
        Changes take effect at a step boundary and preserve existing occupants.
        Inspect each returned record's status for rejected policies.
        """
        records = _as_list(policies)
        if not all(isinstance(policy, Mapping) for policy in records):
            raise ValueError("policies must be a lane policy mapping or a list of mappings")
        response = self.send_receive_msg({
            "messageType": "setAccessControlledLane", "data": deepcopy(records),
        }, ignore_heartbeats=True, return_errors=True)
        if (not isinstance(response, dict) or response.get("messageType") != "setAccessControlledLane"
                or response.get("status") not in {"ok", "partial"}):
            raise RuntimeError(f"METS-R SIM rejected setAccessControlledLane: {response}")
        return response
