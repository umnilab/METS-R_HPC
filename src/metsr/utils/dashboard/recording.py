"""Local, simulation-clock video recording (no optional imports until enabled)."""
from __future__ import annotations

import json
import math
from pathlib import Path
import re


class RunVideoRecorder:
    """Write each view as MJPEG AVI, with a frame-level JSONL timing sidecar.

    Frames are resampled on the simulation clock, never wall time. Missing
    samples hold the last image; source frame IDs and repeats remain auditable.
    PCLA views supplied by the caller are the inputs after sensor attacks.
    Genuine resolution changes start native-size segments without rescaling.
    """

    def __init__(self, directory, fps, *, cv2_module=None, numpy_module=None):
        if cv2_module is None:
            try:
                import cv2 as cv2_module
            except ImportError as exc:
                raise RuntimeError("Video recording needs OpenCV in the worker environment "
                                   "(install opencv-python-headless).") from exc
        if numpy_module is None:
            import numpy as numpy_module
        self.cv2, self.np = cv2_module, numpy_module
        self.directory = Path(directory).resolve()
        self.directory.mkdir(parents=True, exist_ok=False)
        self.fps = float(fps)
        self._views = {}
        self._closed = False
        self._last_slot = -1
        self._timing_path = self.directory / "frames.jsonl"
        self._timing = self._timing_path.open("w", encoding="utf-8")
        self._write_manifest()

    def due(self, simulation_time_s):
        return math.floor(float(simulation_time_s) * self.fps + 1e-7) > self._last_slot

    def capture(self, simulation_time_s, views):
        """Accept {view_id: (label, PNG bytes, CARLA source frame)} snapshots."""
        if self._closed:
            return
        slot = math.floor(float(simulation_time_s) * self.fps + 1e-7)
        if slot <= self._last_slot:
            return
        self._last_slot = slot
        for view_id, (label, png, source_frame) in views.items():
            if not png:
                continue
            view_id = str(view_id)
            view = self._views.get(view_id)
            # Attacks can change the payload while retaining a sensor frame ID.
            # Cache only when the encoded bytes themselves are unchanged.
            if view is None or png != view["png"]:
                pixels = self.cv2.imdecode(self.np.frombuffer(png, dtype=self.np.uint8),
                                           self.cv2.IMREAD_COLOR)
                if pixels is None:
                    raise RuntimeError(f"Cannot decode video view {view_id!r}")
            else:
                pixels = view["pixels"]
            height, width = pixels.shape[:2]
            if view is None:
                name = re.sub(r"[^a-zA-Z0-9_-]+", "_", view_id).strip("_") or "camera"
                view = dict(view=view_id, label=str(label), stem=f"{len(self._views):02d}_{name}",
                            segments=[], frames=0,
                            last_slot=slot - 1, pixels=pixels, png=png, source_frame=source_frame,
                            source_time_s=float(simulation_time_s))
                self._start_segment(view, width, height, slot)
                self._views[view_id] = view
            elif (width, height) != (view["segment"]["width"], view["segment"]["height"]):
                # Missing slots before the change still belong to the old
                # image and resolution; the new segment starts at this slot.
                for output_slot in range(view["last_slot"] + 1, slot):
                    self._write_frame(view, output_slot, view["pixels"], view["source_frame"],
                                      view["source_time_s"], repeated=True)
                self._start_segment(view, width, height, slot)
            # Fill skipped output slots with the preceding observed image.
            for output_slot in range(view["last_slot"] + 1, slot + 1):
                current = output_slot == slot
                source = source_frame if current else view["source_frame"]
                repeated = (not current or (view["frames"] > 0 and source == view["source_frame"]
                                            and png == view["png"]))
                self._write_frame(view, output_slot, pixels if current else view["pixels"], source,
                                  float(simulation_time_s) if current else view["source_time_s"],
                                  repeated=repeated)
            view.update(last_slot=slot, pixels=pixels, png=png, source_frame=source_frame,
                        source_time_s=float(simulation_time_s))
        self._timing.flush()

    def _start_segment(self, view, width, height, slot):
        index = len(view["segments"])
        suffix = "" if index == 0 else f"_part{index + 1:03d}"
        path = self.directory / f"{view['stem']}{suffix}.avi"
        writer = self.cv2.VideoWriter(str(path), self.cv2.VideoWriter_fourcc(*"MJPG"),
                                      self.fps, (width, height))
        if not writer.isOpened():
            writer.release()
            raise RuntimeError(f"OpenCV could not open MJPEG video output: {path}")
        previous = view.get("segment")
        if previous is not None:
            previous["writer"].release()
        segment = dict(segment=index, path=str(path), writer=writer, width=width, height=height,
                       frames=0, first_slot=slot, first_view_frame=view["frames"])
        view["segments"].append(segment)
        view["segment"] = segment

    def _write_frame(self, view, output_slot, pixels, source_frame, observed_time, *, repeated):
        segment = view["segment"]
        segment["writer"].write(pixels)
        self._timing.write(json.dumps(dict(
            view=view["view"], segment=segment["segment"],
            video_frame=segment["frames"], view_frame=view["frames"],
            video_time_s=segment["frames"] / self.fps,
            simulation_time_s=output_slot / self.fps,
            observed_simulation_time_s=observed_time,
            source_frame=source_frame, repeated=repeated,
            source_width=int(pixels.shape[1]), source_height=int(pixels.shape[0]),
        ), default=str) + "\n")
        segment["frames"] += 1
        view["frames"] += 1
        view["last_slot"] = output_slot

    def summary(self):
        return dict(directory=str(self.directory), manifest=str(self.directory / "manifest.json"),
                    frame_timestamps=str(self._timing_path), fps=self.fps, codec="MJPG",
                    clock="simulation", closed=self._closed, resolution_policy="native-size segments",
                    videos=[dict(view=view["view"],
                                 label=(view["label"] if len(view["segments"]) == 1 else
                                        f"{view['label']} (part {segment['segment'] + 1})"),
                                 path=segment["path"], segment=segment["segment"],
                                 width=segment["width"], height=segment["height"], frames=segment["frames"],
                                 first_view_frame=segment["first_view_frame"],
                                 start_time_s=segment["first_slot"] / self.fps,
                                 duration_s=segment["frames"] / self.fps)
                            for view in self._views.values() for segment in view["segments"]])

    def _write_manifest(self):
        (self.directory / "manifest.json").write_text(
            json.dumps(self.summary(), indent=2), encoding="utf-8")

    def close(self):
        if self._closed:
            return
        self._closed = True
        try:
            for view in self._views.values():
                view["segment"]["writer"].release()
        finally:
            self._timing.close()
            self._write_manifest()
