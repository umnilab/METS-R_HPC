"""Build the exact directed road paths drawn and driven by the Town12 demo."""
import heapq
import math


def _shortest_path(source, target, roads):
    """Choose a deterministic distance-based path when an edited line has no trace."""
    pending, distances, previous = [(0, source)], {source: 0}, {}
    while pending:
        distance, current = heapq.heappop(pending)
        if distance != distances[current]:
            continue
        if current == target:
            result = [target]
            while result[-1] != source:
                result.append(previous[result[-1]])
            return result[::-1]
        for following in roads[current]["next"]:
            shape = roads[following]["shape"]
            length = sum(math.dist(a, b) for a, b in zip(shape, shape[1:]))
            candidate = distance + max(length, 0.001)
            if candidate < distances.get(following, math.inf):
                distances[following], previous[following] = candidate, current
                heapq.heappush(pending, (candidate, following))
    raise ValueError(f"No directed bus path from road {source} to {target}, including the return leg")


def fixed_route_paths(line, stops, roads):
    """Return one inclusive road path per leg, including last stop to first.

    A supplied route_links trace is authoritative and must form a directed loop
    visiting the stop roads in order. Missing traces (e.g. after moving a stop)
    are computed once and stored for both display and native deployment.
    """
    by_id = {stop["id"]: stop for stop in stops}
    stop_roads = [by_id[identifier]["road_id"] for identifier in line["stops"]]
    links = line.get("route_links")
    if links is None:
        paths = [_shortest_path(source, target, roads)
                 for source, target in zip(stop_roads, stop_roads[1:] + stop_roads[:1])]
        links = paths[0] + [road for path in paths[1:] for road in path[1:]]
    else:
        if not isinstance(links, list) or not links or any(not isinstance(r, str) or r not in roads for r in links):
            raise ValueError(f"Line {line['id']}: route_links must contain existing road IDs")
        links = list(links)
        if links[0] != stop_roads[0]:
            raise ValueError(f"Line {line['id']}: route_links must start on the first stop road {stop_roads[0]}")
        if links[-1] != links[0]:
            links.append(links[0])
        for source, target in zip(links, links[1:]):
            if target not in roads[source]["next"]:
                raise ValueError(f"Line {line['id']}: displayed route has no directed connection "
                                 f"from {source} to {target}; correct route_links or remove it to rebuild the route")
        indices = [0]
        for road in stop_roads[1:]:
            try:
                indices.append(links.index(road, indices[-1]))
            except ValueError:
                raise ValueError(f"Line {line['id']}: displayed route does not visit stop road {road} in stop order") from None
        indices.append(len(links) - 1)
        paths = [links[start:end + 1] for start, end in zip(indices, indices[1:])]
    # The map draws edge geometry, so it does not need the first edge twice.
    line["route_links"] = links[:-1] if len(links) > 1 else links
    return paths
