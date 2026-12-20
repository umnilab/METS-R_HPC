"""Route geometry, progress and text prompts for Alpamayo."""
from bisect import bisect_left, bisect_right
from itertools import groupby
import math


_COMMANDS = {"LEFT": "Turn left", "RIGHT": "Turn right", "STRAIGHT": "Go straight",
             "CHANGELANELEFT": "Change lanes to the left", "CHANGELANERIGHT": "Change lanes to the right"}
_FOLLOW = "Follow the current lane"
# Edge requires nonempty navigation text. A failed match cannot establish
# that there is a current lane (or that the car faces traffic on it).
_NO_GUIDANCE = "Route guidance unavailable"
# Route matching tolerance, not a test of whether the car is inside a lane.
_MAX_ERROR_M = 3.5
# PCLA repeats the junction boundary under two RoadOptions. CARLA's float
# coordinates can put the second copy a fraction of a millimeter behind the
# first. Preserve both command indices but give the seam no direction or length.
_DUPLICATE_M = .01


class RouteNavigation:
    """Project onto the local polyline and count down to each maneuver once."""

    def __init__(self, route):
        self._points = []
        self._s = []
        distance = 0.
        for transform, _ in route:
            point = transform.location.x, transform.location.y
            if not all(math.isfinite(v) for v in point):
                raise ValueError("Alpamayo navigation requires finite CARLA route coordinates")
            if self._points:
                step = math.dist(self._points[-1], point)
                if step < _DUPLICATE_M:
                    point = self._points[-1]
                else:
                    distance += step
            self._points.append(point)
            self._s.append(distance)
        # PCLA repeats commands across junctions, often with duplicate points
        # at the LANEFOLLOW/turn boundary. Keep their original route indices.
        self._maneuvers = []
        names = [str(getattr(c, "name", c)).upper() for _, c in route]
        for name, indices in groupby(range(len(route)), key=names.__getitem__):
            if name in _COMMANDS:
                group = list(indices)
                start, end = self._s[group[0]], self._s[group[-1]]
                self._maneuvers.append((start, end, name))
        self._progress = 0.
        self._anchor = self._points[0]
        self.cursor = 0
        self.diagnostics = {"status": "pending"}

    def _project(self, point, forward):
        # Limit the search by observed motion, not the number of waypoints.
        # A later branch at a crossing must not steal the route cursor.
        reach = self._progress + 3. + 1.5 * math.dist(point, self._anchor)
        first = max(0, bisect_left(self._s, self._progress - 2.) - 1)
        stop = min(len(self._points) - 1, bisect_right(self._s, reach))
        best = None
        for i in range(first, stop):
            length = self._s[i + 1] - self._s[i]
            if length < 1e-6:
                continue
            x, y = self._points[i]
            dx, dy = self._points[i + 1][0] - x, self._points[i + 1][1] - y
            fraction = ((point[0] - x) * dx + (point[1] - y) * dy) / length**2
            fraction = max(0., min(1., fraction))
            error = math.hypot(point[0] - x - fraction * dx, point[1] - y - fraction * dy)
            heading = None
            if forward is not None:
                heading = math.degrees(math.atan2(dx * forward.y - dy * forward.x,
                                                  dx * forward.x + dy * forward.y))
            candidate = (error, abs(heading or 0.), self._s[i] + fraction * length, heading)
            if best is None or candidate < best:
                best = candidate
        if best is None:  # Coincident route endpoints.
            return math.dist(point, self._points[-1]), self._progress, None
        return best[0], best[2], best[3]

    def _passed_entry(self, point, start):
        i = bisect_left(self._s, start)
        if not i:
            return False
        x, y = self._points[i]
        dx, dy = x - self._points[i - 1][0], y - self._points[i - 1][1]
        return (point[0] - x) * dx + (point[1] - y) * dy > _MAX_ERROR_M * math.hypot(dx, dy)

    def _point_at(self, distance):
        if distance <= 0.:
            return self._points[0]
        if distance >= self._s[-1]:
            return self._points[-1]
        i = bisect_right(self._s, distance)
        fraction = (distance - self._s[i - 1]) / (self._s[i] - self._s[i - 1])
        return tuple(a + fraction * (b - a) for a, b in zip(self._points[i - 1], self._points[i]))

    def warmup_reference(self, x, y, fx, fy, lookahead):
        """Rear-axle target and alignment without moving the navigation cursor."""
        error, station, _ = self._project((x, y), None)
        # Estimate the tangent across segment boundaries, including repeated
        # PCLA waypoints. A degenerate route cannot confirm alignment.
        ax, ay = self._point_at(station - .75)
        bx, by = self._point_at(station + .75)
        dx, dy = bx - ax, by - ay
        heading = (math.degrees(math.atan2(dx * fy - dy * fx, dx * fx + dy * fy))
                   if math.hypot(dx, dy) > .01 else None)
        tx, ty = self._point_at(station + lookahead)
        return ((tx - x) * fx + (ty - y) * fy, (ty - y) * fx - (tx - x) * fy,
                error, heading, self._s[-1] - station)

    def update(self, location, forward=None):
        point = (location.x, location.y)
        error, progress, heading = self._project(point, forward)
        # Allow a perpendicular heading at a sharp corner or lane change.
        # Once turning, allow half a PCLA sample of extra clearance while
        # aligned with the bend. This avoids dropping the command at its apex.
        turning = (self.diagnostics["status"] == "maneuver" and heading is not None
                   and abs(heading) <= 30.)
        tolerance = _MAX_ERROR_M + (.5 if turning else 0.)
        matched = (error <= tolerance and progress >= self._progress - _MAX_ERROR_M
                   and (heading is None or abs(heading) <= 105.))
        if matched:
            self._progress = max(self._progress, progress)
            self._anchor = point
            self.cursor = bisect_left(self._s, self._progress)

        instruction, status = (_FOLLOW, "following") if matched else (_NO_GUIDANCE, "off_route")
        distance = maneuver = None
        if self._s[-1] - self._progress <= 2. and math.dist(point, self._points[-1]) <= 2.:
            instruction, status = None, "finished"
        else:
            for start, end, name in self._maneuvers:
                if end < self._progress:
                    continue
                if start - self._progress > 50.:
                    break
                maneuver = name
                if not matched:
                    if name in ("LEFT", "RIGHT") and self._passed_entry(point, start):
                        status = "missed_turn"
                elif start - self._progress < 3.:
                    instruction, status = _COMMANDS[name], "maneuver"
                else:
                    distance = start - self._progress
                    instruction, status = f"{_COMMANDS[name]} in {round(distance)}m", "approaching"
                break
        self.diagnostics = {"status": status, "progress_m": self._progress, "route_error_m": error,
                            "heading_error_deg": heading, "maneuver": maneuver,
                            "distance_to_maneuver_m": distance}
        return instruction
