"""Query APIs for simulation."""


class QuerySimulationMixin:
    """Query APIs for simulation."""

    def query_tick(self):
        """Return the current simulation tick reported by METS-R SIM."""
        res = self.send_receive_msg({"messageType": "tick"}, ignore_heartbeats=True)
        return self._apply_tick_response(res)

    def query_tick_status(self):
        """Return server-side stepping status.

        Recent METS-R SIM versions include active-road stepping fields such as
        ``activeRoadStepping`` and ``activeRoadCount`` when that scheduler mode
        is enabled.
        """
        return self.send_receive_msg({"messageType": "stepStatus"}, ignore_heartbeats=True)

    def query_capabilities(self, refresh=False):
        """Return run-wide simulator settings without advancing the clock.

        The result includes synchronization, recording and V2X flags.
        The value ``taxiPickupLocation="roadEntry"`` means riders board at
        the start of the designated road.
        With ``smoothCoSimHandoff=True``, released vehicles keep their last
        observed pose and merge onto the native path as they move.
        The client caches this response until reconnect, reset or load.
        Set ``refresh=True`` to query the simulator again immediately.
        """
        if self._capabilities_cache is not None and not refresh:
            return dict(self._capabilities_cache)
        response = self.send_receive_msg(
            {"messageType": "capabilities"},
            ignore_heartbeats=True,
            max_attempts=1,
            timeout=min(2.0, max(0.1, float(self.timeout))),
            return_errors=True,
        )
        if not isinstance(response, dict):
            raise RuntimeError("METS-R SIM returned no capabilities response")
        if response.get("errorCode") == "UNKNOWN_MESSAGE_TYPE":
            raise NotImplementedError("This METS-R SIM does not support the capabilities query")
        if response.get("messageType") != "capabilities":
            raise RuntimeError(
                "Expected capabilities, received "
                + str(response.get("messageType"))
            )
        if response.get("status") != "ok":
            raise RuntimeError(f"METS-R SIM rejected capabilities query: {response}")
        self._capabilities_cache = dict(response)
        return dict(response)

    def _query_tick_locked(self, timeout = None):
        """Query server tick while self.lock is already held."""
        # tick() already owns the socket lock. Calling query_tick() here would
        # try to acquire the same lock again.
        before_tick = self.current_tick
        self.send_msg({"messageType": "tick"})
        res = self.receive_msg(
            ignore_heartbeats=True,
            waiting_forever=False,
            print_timeout=False,
            timeout=min(5, max(0.1, self.timeout if timeout is None else timeout)),
        )
        if res is None:
            # A step heartbeat may have advanced the clock while we waited.
            if before_tick != self.current_tick:
                return int(self.current_tick)
            return None
        return self._apply_tick_response(res)

    def _apply_tick_response(self, res):
        if res.get("messageType") != "tick":
            raise RuntimeError(f"Expected tick, received {res.get('messageType')}")
        if res.get("status", "ok") != "ok":
            raise RuntimeError(f"METS-R SIM rejected tick query: {res}")
        if "tick" not in res:
            raise RuntimeError(f"METS-R SIM query tick response is missing tick: {res}")
        self._update_current_tick_from_message(res)
        return int(res["tick"])
