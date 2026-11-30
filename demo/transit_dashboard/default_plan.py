"""Load the first coE3T Birmingham route as the dashboard's editable plan."""
import json
import xml.etree.ElementTree as ET
from pathlib import Path

MAPPING_FILE = Path(__file__).with_name("stop_to_link_mapping.json")


def load_first_route(network_file, road_index, mapping_file=MAPPING_FILE):
    """Return a plan, or None for schematic previews / incompatible custom maps.

    JSON insertion order defines the first route. Source stop coordinates are
    longitude/latitude; the editor and METS-R's transformed-coordinate APIs use
    the network's projection *without* SUMO's normalization offset.
    """
    if not Path(network_file).is_file():
        return None
    mapping = json.loads(Path(mapping_file).read_text(encoding="utf-8"))
    route_id, route = next(iter(mapping.items()))
    coordinates, links = route["stops"], route["assigned_links"]
    if len(coordinates) != len(links) or len(links) < 2:
        raise ValueError(f"Route {route_id} needs one assigned link per stop")
    # Preserve generic planning for other maps, including the Town12 demo.
    if any(link not in road_index for link in links + route["route_links"]):
        return None
    for link in links:
        if not road_index[link]["stop_eligible"]:
            raise ValueError(f"Default route {route_id}: stop road {link} must have "
                             "both incoming and outgoing connections")

    projection = None
    with Path(network_file).open("rb") as source:
        for _, element in ET.iterparse(source, events=("start",)):
            if element.tag == "location":
                projection = element.get("projParameter")
                break
    if not projection or projection in {"!", "-", "."}:
        raise ValueError("The Birmingham default stops require a projected SUMO network")
    # pyproj is already a repository dependency. Import lazily so schematic
    # preview and unrelated networks can still run with the standard library.
    from pyproj import Transformer
    transform = Transformer.from_crs("EPSG:4326", projection, always_xy=True)
    stops = []
    for i, (coordinate, link) in enumerate(zip(coordinates, links), 1):
        x, y = transform.transform(*coordinate, errcheck=True)
        stops.append({"id": f"stop-{i}", "name": f"Stop {i}",
                      "road_id": link, "x": x, "y": y})
    return {"stops": stops, "lines": [{
        "id": route_id, "name": f"Route {route_id}",
        "stops": [stop["id"] for stop in stops],
        "buses": 2, "headway_seconds": 600, "runs": 12,
        # These are source map-matched reference links, not a connected,
        # directed path. Draw their geometry; let METS-R route between stops.
        "route_links": route["route_links"],
    }]}
