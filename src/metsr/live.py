"""Show a running session in METS-R Vis."""

import time

from .ports import free_ports
from .scheduler import DISPLAY
from .utils.dashboard.render import render_with_records

_GAP_S, _SHARE = 0.2, 0.1  # follow() draws at most this often, and for at most this share of the time.


def map_reference(session):
    """Name the registered map that a session drives on, or return None."""
    reference = session.record.manifest.get("map") if session.record else None
    if not reference or "fingerprint" not in reference:
        return None
    config = session.config
    return {"name": reference["name"], "version": reference["version"],
            "origin": [config.get("initial_x", 0), config.get("initial_y", 0)]}


class LiveMap:
    """A stream of vehicles, roads, zones and chargers for viewers of one session.

    ``open`` and ``frame`` query the simulator, so call them on the thread that
    owns the clock, or inside ``simulation.idle()``. ``frame`` costs nothing
    while no viewer can take one, and a viewer that connects later starts with
    the last frame. A slow browser gets fewer frames and never holds up the
    simulation.
    """

    def __init__(self, simulation, ticks=1, host="127.0.0.1"):
        self._simulation, self._ticks, self._host = simulation, ticks, host
        self._client = self.port = self.shown = None
        self.cost_s, self.drawn_at = 0.0, 0.0  # How long the last frame took and when it was done, in wall-clock time.

    @property
    def url(self):
        return None if self.port is None else f"ws://{self._host}:{self.port}"

    def open(self):
        """Start the stream and return its address."""
        self.close()
        simulation, client = self._simulation, self._simulation.client
        port = free_ports(1)[0]
        client.start_viz(server_port=port, host=self._host, tick_interval=self._ticks, transform_coords=False,
                         include_zones=bool(client.query_zone()["zoneIds"]),
                         include_charging_stations=bool(client.query_chargingStation()["chargingStationIds"]),
                         step_size=simulation.step_size, queued=True, announce=False)
        self._client, self.port = client, port
        self.frame(force=True)
        return self.url

    def frame(self, force=False):
        """Send the current tick. Returns False when no viewer had room for it.

        ``force`` also draws while nobody is connected, for viewers that come later.
        """
        simulation = self._simulation
        if self._client is not simulation.client:
            self.open()  # A relaunch replaced the simulator.
            return True
        if not self._client.viewers_ready(nobody=force):
            return False
        started = time.monotonic()
        render_with_records(self._client, network_records=simulation.snapshot().records, transform_coords=False)
        self.drawn_at = time.monotonic()
        self.cost_s = self.drawn_at - started
        self.shown = simulation.epoch, simulation.current_tick
        return True

    def follow(self, most_ticks, on_failure):
        """Draw a few times per wall-clock second while the simulation runs at full speed. Returns the schedule entry.

        A small network runs thousands of times faster than real time, so a
        picture of every simulated second would slow it down many times. The
        clock stops at least every ``most_ticks`` from now on, where it should
        stop anyway, and between them only for a slow simulator.
        """
        schedule, second = self._simulation.schedule, max(1, round(1 / self._simulation.step_size))
        last = [time.monotonic(), self._simulation.current_tick]

        def interval(ticks):
            return next(count for count in range(min(most_ticks, max(second, ticks)), most_ticks + 1) if most_ticks % count == 0)

        def draw(tick):
            now = time.monotonic()
            gap = max(_GAP_S, self.cost_s / _SHARE)
            if now - self.drawn_at < 0.9 * gap:
                return
            pace = (tick - last[1]) / max(1e-6, now - last[0])
            last[:] = now, tick
            event.interval = interval(round(pace * gap))
            try:
                self.frame()
            except Exception as exc:
                on_failure(exc)
        event = schedule.every(draw, ticks=interval(second), name="map", priority=DISPLAY)
        event.anchor = self._simulation.current_tick
        return event

    def close(self):
        """Stop the stream."""
        if self._client is not None:
            self._client.stop_viz_stream()
        self._client = self.port = self.shown = None
