"""Prepare controller BEV map assets without importing a simulator at module load.

Only PCLA's MapImage library is called. Its server-managing CLI is never run;
generated maps stay in the caller's cache and temporary rasters are disposable.
"""
from __future__ import annotations

from contextlib import contextmanager
import hashlib
import importlib
import importlib.abc
import importlib.machinery
import importlib.util
import json
import math
import os
from pathlib import Path
import sys
import tempfile
import time
import types
from typing import Any


# The map writer and cache validator must agree on the required raster layers.
MASK_NAMES = (
    "road", "shoulder", "parking", "sidewalk", "lane_marking_yellow_broken",
    "lane_marking_yellow_solid", "lane_marking_white_broken",
    "lane_marking_white_solid", "lane_marking_all", "stopline",
)
_FORMAT_VERSION = 1


def selector_entry(root: Path, selector: str) -> dict[str, Any]:
    """Resolve the registry's default variant and optional model seed."""
    registry = json.loads((root / "agents.json").read_text(encoding="utf-8"))
    parts = selector.split("_")
    variants = registry[parts[0]]
    variant = parts[1] if len(parts) > 1 else next(iter(variants))
    entry = dict(variants[variant])
    if len(parts) > 2:
        base, extension = os.path.splitext(entry["config"])
        entry["config"] = f"{base}{parts[2]}{extension}"
    return entry


class _AgentImportFinder(importlib.abc.MetaPathFinder):
    """Prefer an agent's namespace packages over unrelated top-level modules.

    sys.path ordering alone does not do this: Python prefers a later util.py
    over an earlier util/ directory without __init__.py (as shipped by PlanT).
    """
    def __init__(self, directories):
        self.directories = [str(directory) for directory in directories]

    def find_spec(self, fullname, path=None, target=None):
        if path is not None:
            return None
        for directory in self.directories:
            spec = importlib.machinery.PathFinder.find_spec(fullname, [directory])
            if spec is not None:
                return spec
        return None


@contextmanager
def agent_imports(*directories):
    finder = _AgentImportFinder(directories)
    previous_path = sys.path[:]
    sys.path[:0] = finder.directories
    sys.meta_path.insert(0, finder)
    try:
        yield
    finally:
        sys.path[:] = previous_path
        sys.meta_path.remove(finder)


@contextmanager
def map_helper_imports(bird_dir: Path):
    """Isolate CARL/PlanT 2's standalone and package-relative BEV imports."""
    if not (bird_dir / "traffic_light.py").is_file():
        yield
        return
    package_name = "_demo2_bev_helpers" if bird_dir.parent.name == "carla_garage" else "birds_eye_view"
    def selected(name):
        return name == "traffic_light" or name == package_name or name.startswith(package_name + ".")
    previous = {name: module for name, module in sys.modules.copy().items() if selected(name)}
    for name in previous:
        sys.modules.pop(name, None)
    package = types.ModuleType(package_name)
    package.__path__ = [str(bird_dir)]
    sys.modules[package_name] = package
    try:
        sys.modules["traffic_light"] = importlib.import_module(package_name + ".traffic_light")
        yield
    finally:
        for name in list(sys.modules):
            if selected(name):
                del sys.modules[name]
        sys.modules.update(previous)


def _valid_map(path: Path, ppm: float, source_hash: str | None = None) -> bool:
    """Validate metadata/layout and sampled chunks without reading a giant map."""
    if not path.is_file():
        return False
    import h5py

    try:
        with h5py.File(path, "r") as stored:
            actual_ppm = float(stored.attrs["pixels_per_meter"])
            width_m = float(stored.attrs["width_in_meters"])
            width = int(stored.attrs["width_in_pixels"])
            offset = stored.attrs["world_offset_in_meters"]
            if (not math.isclose(actual_ppm, ppm, rel_tol=1e-5, abs_tol=1e-8)
                    or not math.isfinite(width_m) or width_m <= 0 or width <= 0
                    or width != stored.attrs["width_in_pixels"]
                    or width != round(width_m * actual_ppm)
                    or len(offset) != 2 or not all(math.isfinite(float(value)) for value in offset)):
                return False
            if source_hash is not None and (
                stored.attrs.get("tracr_map_source_sha256") != source_hash
                or stored.attrs.get("tracr_map_format_version") != _FORMAT_VERSION
            ):
                return False
            for name in MASK_NAMES:
                layer = stored[name]
                if (layer.shape != (width, width) or layer.dtype.kind != "u"
                        or layer.dtype.itemsize != 1):
                    return False
                # Detect unreadable/truncated data chunks as well as metadata.
                layer[0, 0]
                layer[width // 2, width // 2]
                layer[-1, -1]
        return True
    except (OSError, ValueError, KeyError, TypeError, AttributeError, OverflowError):
        return False


@contextmanager
def _raster_arrays(numpy, report):
    """Keep the current generator's binary masks on disk, including final views."""
    mappings = []

    class RasterMask(numpy.memmap):
        def astype(self, dtype, order="K", casting="unsafe", subok=True, copy=True):
            # MapImage performs this conversion only after drawing is complete.
            # Its masks already contain uint8 0/255, so the final transpose can
            # view the mapping rather than copy ten full Town12 rasters to RAM.
            if numpy.dtype(dtype) == self.dtype and order in ("K", "A") and subok:
                return self.view(numpy.ndarray)
            return super().astype(dtype, order=order, casting=casting, subok=subok, copy=copy)

    with tempfile.TemporaryDirectory(prefix="tracr-bev-rasters-") as temporary:
        def zeros(shape, *args, **kwargs):
            if (not args and "dtype" not in kwargs and isinstance(shape, (tuple, list))
                    and len(shape) == 2 and all(int(size) == size and size > 0 for size in shape)):
                if not mappings:
                    report(f"Rasterizing {shape[0]} x {shape[1]} BEV pixels using temporary disk-backed uint8 masks")
                path = Path(temporary) / f"mask-{len(mappings)}.bin"
                # Newly extended files are zero-filled by the filesystem. Avoid
                # touching the map's large empty areas just to initialize them.
                mask = RasterMask(path, dtype=numpy.uint8, mode="w+", shape=shape,
                                  order=kwargs.get("order", "C"))
                mappings.append(mask)
                return mask
            return numpy.zeros(shape, *args, **kwargs)

        proxy = types.ModuleType(numpy.__name__)
        proxy.__dict__.update(vars(numpy))
        proxy.zeros = zeros
        try:
            yield proxy, mappings
        finally:
            for mask in mappings:
                mask._mmap.close()


def prepare_agent_map(
    root: Path, selector: str, world_map: Any, cache_root: Path, *, progress=None,
) -> Path | None:
    """Prepare missing/invalid CARL or PlanT 2 BEV assets for the loaded map.

    Return an absolute cache directory, or None when no override is needed.
    ``progress(message)`` may raise to cancel between roads or output tiles.
    The callback and generator execute synchronously; no simulation is stepped.
    """
    root = Path(root).expanduser().resolve()
    cache_root = Path(cache_root).expanduser().resolve()
    entry = selector_entry(root, selector)
    agent_file = root / entry["agent"]
    bird_dir = agent_file.parent / "birds_eye_view"
    if agent_file.parent.name == "plant2":
        bird_dir = agent_file.parent / "carla_garage" / "birds_eye_view"
        config_file = bird_dir.parent / "config.py"
        spec = importlib.util.spec_from_file_location("_demo2_plant2_map_config", config_file)
        config_module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(config_module)
        config = dict(map_folder="maps_2ppm_cv",
                      pixels_per_meter=config_module.GlobalConfig().pixels_per_meter_collection)
    else:
        config_file = root / entry["config"] / "config.json"
        if agent_file.parent.name != "carl" or not config_file.is_file():
            return None
        config = json.loads(config_file.read_text(encoding="utf-8"))
    if "map_folder" not in config or "pixels_per_meter" not in config:
        return None
    ppm = float(config["pixels_per_meter"])
    if not math.isfinite(ppm) or ppm <= 0:
        raise ValueError("PCLA map pixels_per_meter must be finite and positive")
    town = world_map.name.rsplit("/", 1)[-1]
    last_report = 0.0

    def report(message, *, throttle=False):
        nonlocal last_report
        now = time.monotonic()
        if throttle and now - last_report < 1.0:
            return
        last_report = now
        if progress is not None:
            progress(message)
        else:
            print(message, flush=True)

    supplied_map = bird_dir / config["map_folder"] / f"{town}.h5"
    if _valid_map(supplied_map, ppm):
        report(f"Using supplied {town} BEV map at {ppm:g} pixels/m")
        return None
    generator_file = bird_dir / "birdview_map_opencv.py"
    digest = hashlib.sha256(world_map.to_opendrive().encode("utf-8"))
    digest.update(generator_file.read_bytes())
    digest.update(str(ppm).encode("ascii"))
    source_hash = digest.hexdigest()
    cache_dir = cache_root / f"{source_hash[:20]}_{ppm:g}ppm"
    cache_file = cache_dir / f"{town}.h5"
    if _valid_map(cache_file, ppm, source_hash):
        report(f"Using cached {town} BEV map at {ppm:g} pixels/m: {cache_file}")
        return cache_dir

    report(f"Preparing {town} BEV map at {ppm:g} pixels/m: {cache_file}")
    import h5py
    import numpy as np

    cache_dir.mkdir(parents=True, exist_ok=True)
    temporary = cache_file.with_suffix(f".{os.getpid()}.tmp")
    try:
        with agent_imports(bird_dir, agent_file.parent), map_helper_imports(bird_dir):
            spec = importlib.util.spec_from_file_location("_demo2_bev_map_builder", generator_file)
            generator = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(generator)
            if hasattr(generator, "tqdm"):
                def road_progress(roads, *args, **kwargs):
                    for index, road in enumerate(roads):
                        report(f"Rasterizing {town} BEV roads: {index + 1}/{len(roads)}", throttle=True)
                        yield road
                generator.tqdm = road_progress
            with _raster_arrays(np, report) as (proxy, mappings):
                generator.np = proxy
                masks = generator.MapImage.draw_map_image(world_map, ppm)
                try:
                    width = int(masks["width_in_pixels"])
                    if width <= 0:
                        raise ValueError("PCLA map generator returned an invalid raster width")
                    for mapping in mappings:
                        mapping.flush()
                    with h5py.File(temporary, "w") as output:
                        output.attrs["pixels_per_meter"] = ppm
                        output.attrs["world_offset_in_meters"] = masks["world_offset"]
                        output.attrs["width_in_meters"] = masks["width_in_meters"]
                        output.attrs["width_in_pixels"] = width
                        output.attrs["tracr_map_source_sha256"] = source_hash
                        output.attrs["tracr_map_format_version"] = _FORMAT_VERSION
                        tile_size = min(width, 1024)
                        for name in MASK_NAMES:
                            mask = masks[name]
                            if mask.shape != (width, width) or mask.dtype != np.uint8:
                                raise ValueError(f"PCLA map generator returned an invalid {name} mask")
                            report(f"Writing {town} BEV map layer: {name}")
                            layer = output.create_dataset(
                                name, shape=mask.shape, dtype=np.uint8, fillvalue=0,
                                chunks=(tile_size, tile_size), compression="gzip", compression_opts=9,
                            )
                            for row in range(0, width, tile_size):
                                for column in range(0, width, tile_size):
                                    report(f"Writing {town} BEV layer {name}: row {row}/{width}", throttle=True)
                                    tile = mask[row:row + tile_size, column:column + tile_size]
                                    if np.any(tile):
                                        layer[row:row + tile_size, column:column + tile_size] = np.ascontiguousarray(tile)
                    report(f"Validating {town} BEV map cache")
                    if not _valid_map(temporary, ppm, source_hash):
                        raise ValueError("Generated PCLA BEV map failed cache validation")
                    temporary.replace(cache_file)
                finally:
                    masks.clear()
    finally:
        temporary.unlink(missing_ok=True)
    report(f"Ready: {town} BEV map at {ppm:g} pixels/m")
    return cache_dir
