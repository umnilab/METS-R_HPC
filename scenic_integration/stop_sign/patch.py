"""Compose a separate roadside attack board before a policy receives images.

The tap wraps sensor ingress without consuming queues or advancing simulation.
Projection uses the ego transform at callback time, as in the original demo;
exact camera-frame/pose alignment requires synchronized callbacks upstream.
Pillow is imported lazily for custom text or PNG snapshots.
"""

from __future__ import annotations

import io
import threading
from typing import Any, Callable, Dict, Optional, Tuple

import numpy as np

from .geometry import _distance
from .targets import StopSignCandidate, StopSignPatchSettings
from .stand_rendering import apply_board_bgra, board_geometry, project_board


def _encode_png(rgb: np.ndarray) -> bytes:
    # Rendering is optional: no imaging or simulator dependencies are loaded
    # until a caller actually requests dashboard snapshots.
    from PIL import Image

    buffer = io.BytesIO()
    Image.fromarray(np.asarray(rgb, dtype=np.uint8)).save(
        buffer, format="PNG", compress_level=1
    )
    return buffer.getvalue()


class StopSignColorPatchTap:
    """Add an adjacent board/stand while preserving the real stop-sign pixels."""

    def __init__(
        self,
        pcla: Any,
        ego_actor: Any,
        candidate: StopSignCandidate,
        enabled: bool,
        args: Any = StopSignPatchSettings(),
        *,
        image_encoder: Optional[Callable[[np.ndarray], bytes]] = None,
        active: Optional[Callable[[], bool]] = None,
    ) -> None:
        agent = getattr(pcla, "agent_instance", None)
        interface = getattr(agent, "sensor_interface", None)
        if interface is None or not callable(getattr(interface, "update_sensor", None)):
            raise RuntimeError("AV agent did not expose sensor_interface.update_sensor")
        specs = [
            dict(spec) for spec in agent.sensors()
            if str(spec.get("type", "")).startswith("sensor.camera.rgb")
        ]
        if enabled and not specs:
            raise RuntimeError("Stop-sign patch requires at least one RGB camera sensor")
        specs.sort(key=lambda spec: str(spec.get("id", "")))
        self.camera_specs = specs
        self._specs = {str(spec.get("id")): spec for spec in specs}
        mode = getattr(args, "attack_patch_mode", "blue_stop")
        if mode not in ("blue_stop", "custom_text"):
            raise ValueError(f"Unknown stop-sign patch mode: {mode}")
        if enabled:
            phase = ("ATTACKED custom text board" if mode == "custom_text"
                     else "ATTACKED blue STOP board")
        else:
            phase = "BASELINE unmodified"
        self._labels = {}
        reference_labels = {}
        for index, (sensor_id, spec) in enumerate(self._specs.items()):
            yaw = float(spec.get("yaw", 0.0) or 0.0)
            if abs(abs(yaw) - 180.0) <= 30.0:
                direction = "Rear"
            elif abs(yaw) > 90.0:
                direction = "Rear left" if yaw < 0 else "Rear right"
            elif yaw < -8.0:
                direction = "Front left"
            elif yaw > 8.0:
                direction = "Front right"
            else:
                direction = "Front center"
            label = f"AV agent {direction} | {spec.get('id', f'camera_{index + 1}')} | yaw {yaw:g} deg"
            self._labels[sensor_id] = f"{phase} | {label}"
            if enabled:
                reference_labels[f"{sensor_id}__reference"] = f"REFERENCE original | {label}"
        self._labels.update(reference_labels)
        self._interface = interface
        self._original_update = interface.update_sensor
        self._ego_actor = ego_actor
        self._candidate = candidate
        self._enabled = enabled
        self._args = args
        self._board_geometry = (
            board_geometry(candidate, ego_actor, args.attack_roi_scale) if enabled else None
        )
        self._image_encoder = image_encoder or _encode_png
        self._lock = threading.Lock()
        self._latest: Dict[str, Tuple[Any, np.ndarray]] = {}
        self._png_cache: Dict[str, Tuple[Any, bytes]] = {}
        self._preview_encoder = None
        self._preview_cache: Dict[str, Tuple[Any, np.ndarray, bytes]] = {}
        self.frames_patched = 0
        self.pixels_patched = 0
        self.projected_frames = 0
        self.meaningful_patched_frames = 0
        self.max_pixels_patched_per_frame = 0
        self.closest_patched_distance_m: Optional[float] = None
        self.last_target_distance_m: Optional[float] = None
        self.minimum_target_distance_m: Optional[float] = None
        original_update = self._original_update

        # Preserve the callback contract: prepare a copied image, snapshot the
        # actual delivered pixels, then forward the original tag and timestamp.
        def update_sensor(tag: Any, data: Any, timestamp: Any) -> Any:
            sensor_id = str(tag)
            delivered = data
            if sensor_id in self._specs:
                array = np.asarray(data)
                if array.ndim == 3 and array.shape[2] >= 3:
                    original_rgb = array[:, :, :3][:, :, ::-1].copy()
                    distance = _distance(ego_actor.get_location(), candidate.route_location)
                    self.last_target_distance_m = distance
                    self.minimum_target_distance_m = min(
                        distance,
                        self.minimum_target_distance_m
                        if self.minimum_target_distance_m is not None else distance,
                    )
                    if (
                        enabled
                        and (active is None or active())
                        and distance <= args.attack_max_distance_m
                    ):
                        projection = project_board(
                            ego_actor, self._specs[sensor_id], candidate,
                            array.shape, args.attack_roi_scale, self._board_geometry,
                        )
                        if projection is not None:
                            self.projected_frames += 1
                            working = np.array(array, copy=True)
                            if mode == "custom_text":
                                count = apply_board_bgra(
                                    working, projection, text=getattr(args, "attack_text", "STOP"),
                                    background_rgb=getattr(args, "attack_background_rgb", (180, 0, 0)),
                                    text_rgb=getattr(args, "attack_text_rgb", (255, 255, 255)),
                                    font_scale=getattr(args, "attack_font_scale", 0.22),
                                )
                            else:
                                # Render a blue STOP board beside the original red sign.
                                count = apply_board_bgra(working, projection)
                            if count:
                                delivered = working
                                self.frames_patched += 1
                                self.pixels_patched += count
                                self.max_pixels_patched_per_frame = max(
                                    self.max_pixels_patched_per_frame, count
                                )
                                self.closest_patched_distance_m = min(
                                    distance,
                                    self.closest_patched_distance_m
                                    if self.closest_patched_distance_m is not None
                                    else distance,
                                )
                                if count >= args.attack_min_patch_pixels:
                                    self.meaningful_patched_frames += 1
                    shown = np.asarray(delivered)
                    rgb = shown[:, :, :3][:, :, ::-1].copy()
                    with self._lock:
                        if enabled:
                            self._latest[f"{sensor_id}__reference"] = (timestamp, original_rgb)
                        self._latest[sensor_id] = (timestamp, rgb)
            return original_update(tag, delivered, timestamp)

        self._wrapped_update = update_sensor
        interface.update_sensor = update_sensor

    @property
    def pixels_per_patched_frame(self) -> float:
        return (
            0.0
            if self.frames_patched <= 0
            else self.pixels_patched / self.frames_patched
        )

    def snapshots(self) -> Dict[str, Tuple[str, bytes, Any]]:
        result: Dict[str, Tuple[str, bytes, Any]] = {}
        with self._lock:
            latest = dict(self._latest)
        for sensor_id, (frame, rgb) in latest.items():
            cached = self._png_cache.get(sensor_id)
            if cached is None or cached[0] != frame:
                cached = (frame, self._image_encoder(rgb))
                self._png_cache[sensor_id] = cached
            result[sensor_id] = (self._labels.get(sensor_id, sensor_id), cached[1], frame)
        return result

    def preview_snapshots(self, encoder: Callable[[np.ndarray], bytes]) -> Dict[str, Tuple[str, bytes, Any]]:
        """Encode the displayed inputs separately from lossless recordings.

        Keep only one encoded frame per current sensor and one encoder. Pixel
        identity matters as well as frame ID: attacks or reconnects can supply
        different pixels with the same timestamp. Local references preserve
        the pixels/frame pair if another callback arrives during encoding.
        """
        with self._lock:
            latest = dict(self._latest)
        if self._preview_encoder is not encoder:
            self._preview_encoder = encoder
            self._preview_cache.clear()
        result = {}
        cache = {}
        for sensor_id, (frame, rgb) in latest.items():
            cached = self._preview_cache.get(sensor_id)
            if cached is None or cached[0] != frame or cached[1] is not rgb:
                cached = (frame, rgb, encoder(rgb))
            cache[sensor_id] = cached
            result[sensor_id] = (self._labels.get(sensor_id, sensor_id), cached[2], frame)
        self._preview_cache = cache
        return result

    def close(self) -> None:
        if getattr(self._interface, "update_sensor", None) is self._wrapped_update:
            self._interface.update_sensor = self._original_update
