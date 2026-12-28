"""Read installed PCLA selectors and a saved, comparable benchmark cohort.

This module uses only the standard library and never imports agent code. The
adjacent JSON preserves aggregate timing data and hashes of the original CSVs;
the large, ignored benchmark output directory is not needed by the dashboard.
"""
from __future__ import annotations

import json
import math
import os
from pathlib import Path
from typing import Any

from scenic_integration.agent_contracts import control_profile as control_profile
from utils.dashboard.registry import agent_catalog, unavailable_assets


_BENCHMARK_PATH = Path(__file__).with_name("agent_benchmarks.json")

# CaRL/Roach declare no cameras. PlanT/PlanT2 have optional visualization
# cameras, but policy inference uses privileged state rather than those pixels.
NON_RGB_PCLA_SELECTORS = frozenset({
    "carl", "carl_carl", "carl_carl_0", "carl_carl_1", "carl_carlv11",
    "carl_roach", *(f"carl_roach_{seed}" for seed in range(5)),
    "carl_plant", *(f"carl_plant_{seed}" for seed in range(5)),
    "plant2", "plant2_plant2", *(f"plant2_plant2_{seed}" for seed in range(3)),
})
_NO_RGB_NOTE = "Uses privileged bird's-eye observations and declares no RGB camera sensors."
_PRIVILEGED_RGB_NOTE = "Policy uses privileged state; optional RGB cameras only produce visualization and are not policy inputs."
UNSUPPORTED_AGENT_FAMILIES = frozenset({"orion"})

# Include the measurement conditions with the saved rankings.
_METHOD = (
    "Fastest to slowest by total completed simulation steps divided by total "
    "simulation-loop wall seconds across three matching runs. This includes "
    "PCLA setup performed inside the loop; compilation and simulator construction "
    "are outside it. Unsuccessful runs are not ranked."
)
_SCOPE = (
    "Saved September 13–14, 2026 Town06 benchmark: five commuters, 10 simulation "
    "seconds per run, 0.1-second timestep, seeds 33/34/35, without the dashboard."
)
_CAVEAT = (
    "These are prior loop-throughput measurements, not inference FPS or promised "
    "Town12 performance. The old 0.1-second world tick does not match the audited "
    "native policies' 20 Hz contract and cannot validate driving performance. "
    "LBC timings are excluded because its trained checkpoint loading was disabled. "
    "Hardware, dependencies, weights and the dashboard can "
    "change performance. Selectors come from the installed PCLA registry or a "
    "built-in Scenic dashboard adapter; "
    "asset checks only establish that its referenced agent/config paths exist, "
    "not that every dependency or weight is ready. Select the Autoware (Town01) "
    "ego controller for the external ROS 2/Docker stack. Orion is unsupported and excluded. "
    "Impromptu VLA and Alpamayo 2 Edge are experimental CARLA adapters. Each "
    "requires a separate model server and checkpoint. "
    "Other custom selectors remain accepted."
)

_BUILTIN_ADAPTERS = {
    "impromptu_vla": (
        "Impromptu VLA 3B",
        "Requires a separately configured model-server endpoint and the 3B_AD_finetune checkpoint. "
        "Upstream closed-loop evaluation uses NeuroNCAP.",
    ),
    "alpamayo2_edge": (
        "NVIDIA Alpamayo 2 Edge",
        "Requires a separate model server running nvidia/Alpamayo2-Edge. "
        "The agent needs two seconds of images from six cameras and CARLA ego poses. "
        "A settled rolling start can take up to five seconds. "
        "Speedometer, GNSS and IMU spoofing have no effect.",
    ),
}

_GPU_NOTES = {
    "alpamayo2": (
        "https://huggingface.co/nvidia/Alpamayo2-Edge",
        "NVIDIA reports 12.06 GiB peak process memory on an H100 with BF16, FlashAttention 2 "
        "and six trajectory candidates. The dashboard adapter's peak is unmeasured. "
        "Allow separate memory for CARLA and the six RGB cameras.",
    ),
    "impromptu": ("https://github.com/ahydchh/Impromptu-VLA", "Requires a separately configured model server and the 3B_AD_finetune checkpoint. Published safetensor weights total about 7.51 GB (6.99 GiB); this is file storage, not peak inference VRAM. Add vision activations, generation cache, server workspaces and CARLA if sharing a GPU. A shared 12 GB fit is unverified."),
    "carl": ("https://github.com/autonomousvision/CaRL", "CaRL/Roach are useful first candidates to profile; privileged BEV inputs do not support camera attacks."),
    "plant2": ("https://github.com/autonomousvision/plant2", "Privileged planner; profile map rasterization and model memory together."),
    "tfv3": ("https://github.com/autonomousvision/transfuser", "All checkpoints in the selected directory can form an ensemble; count every loaded model."),
    "tfv4": ("https://github.com/autonomousvision/carla_garage/tree/leaderboard_1", "One training seed per selector; AIM is a useful small first candidate, but has no dedicated stop-sign detector."),
    "tfv5": ("https://github.com/autonomousvision/carla_garage/tree/leaderboard_2", "Ensembles and multiple sensor buffers add memory beyond individual model weights."),
    "tfv6": ("https://github.com/autonomousvision/lead", "All model*.pth files are loaded as an ensemble. Visiononly uses FP16 autocast in Scenic dashboard; model parameters remain FP32 and its native sensor declaration still includes LiDAR/radar."),
    "lbc": ("https://github.com/dotchen/WorldOnRails", "Requires a trained LBC RGBPointModel checkpoint configured as rgb_model_dir. The audited registry points to WOR configs, which are incompatible; launch now fails until the proper LBC assets are supplied. Historical timings are excluded because trained LBC loading was disabled."),
    "wor": ("https://github.com/dotchen/WorldOnRails", "Profile image inference together with CARLA sensor rendering."),
    "lav": ("https://github.com/dotchen/LAV", "Profile camera/LiDAR inference, including detector and planner components."),
    "neat": ("https://github.com/autonomousvision/neat", "Implicit BEV decoding and the selected AIM variant have different memory footprints."),
    "if": ("https://github.com/opendilab/InterFuser", "Profile multi-camera/LiDAR rendering and inference together."),
    "tt": ("https://github.com/OpenDriveLab/ThinkTwice", "Multi-camera/LiDAR model; timing measurements alone cannot establish a 12 GB memory fit."),
    "minddrive": ("https://github.com/xiaomi-mlab/MindDrive", "0.5B and 3B language backbones have different budgets; add vision backbone, activations and CARLA to weight storage."),
    "simlingo": ("https://github.com/RenzKa/simlingo", "Language-generation activations/cache and vision features add memory; no verified shared-12-GB peak is available."),
    "lmdrive": ("https://github.com/opendilab/LMDrive", "The installed 7B LLaVA/Vicuna/LLaMA backbones load unquantized FP16; approximately 13 GiB for language weights alone, plus vision, activations and CARLA."),
}
GPU_CAVEAT = (
    "No per-agent peak VRAM was recorded by the saved benchmark or upstream PCLA timing report. "
    "Unknown means unmeasured, not compatible. The 12 GB is shared by CARLA rendering, all "
    "camera sensors, the policy, CUDA workspaces and other GPU processes. FP16 autocast does "
    "not halve the stored FP32 TFv6 weights. Profile the exact town, sensor set and recording "
    "options before a live demo; training GPU specifications and checkpoint file sizes are "
    "not inference VRAM requirements."
)


def unsupported_agent_error(selector: str) -> str:
    """Keep unsupported saved/custom selectors from bypassing the catalog."""
    family = selector.strip().lower().split("_", 1)[0]
    if family == "autoware":
        return "Select the Autoware (Town01) ego controller. The Zenoh bridge must own CARLA ticks and controls."
    if family in UNSUPPORTED_AGENT_FAMILIES:
        return ("Orion is not supported in Scenic dashboard. Select another AV agent or "
                "choose CARLA autopilot for an ordinary traffic experiment.")
    return ""


def camera_compatibility_error(selector: str, threat: str, parameters: dict) -> str:
    """Reject only verified camera-incompatible selectors before a batch starts."""
    camera_attack = threat == "adversarial_perception" or (
        threat == "stop_sign_patch" and parameters["stop_sign"]["enabled"])
    if selector in NON_RGB_PCLA_SELECTORS and camera_attack:
        label = "Stop-sign visual patch" if threat == "stop_sign_patch" else "Camera perturbation"
        reason = ("does not use RGB cameras for policy inference" if
                  selector.startswith(("carl_plant", "plant2")) else "declares no RGB camera sensors")
        return (f"{selector} {reason}. {label} requires an RGB-input "
                "AV agent. Choose another agent or a non-camera threat"
                + (", or disable the stop-sign patch." if threat == "stop_sign_patch" else "."))
    return ""


def gpu_profile(selector: str) -> dict[str, Any]:
    """Evidence-limited inference guidance; never turn throughput into VRAM."""
    unsupported = unsupported_agent_error(selector)
    if unsupported:
        return {"requirement": "Unsupported in Scenic dashboard", "status": "unsupported",
                "minimum_vram_gib": None, "shared_12gb": "unsupported",
                "note": unsupported, "source": ""}
    family = selector.split("_", 1)[0]
    source, note = _GPU_NOTES.get(family, ("", "Custom agent: inspect its model and measure peak GPU usage."))
    too_large = family == "lmdrive"
    if selector.startswith("carl_plant"):
        note = "PlanT is a privileged planner; its optional visualization camera is not a policy input and cannot test camera attacks."
    result = {
        "requirement": "Peak VRAM unmeasured; CUDA GPU required" if source else "GPU requirements unknown",
        "status": "unmeasured", "minimum_vram_gib": None,
        "shared_12gb": "not_recommended" if too_large else ("profile_first" if source else "unknown"),
        "note": note, "source": source,
    }
    if family == "lmdrive":
        result.update(requirement="About 13 GiB for 7B FP16 language weights alone; total peak unmeasured",
                      status="weight_floor")
    elif family == "impromptu":
        result.update(requirement="Separate CUDA model server; peak VRAM unmeasured",
                      weights_source="https://huggingface.co/aaaaaap/ImpromptuVLAModel/tree/main/3B_AD_finetune")
    elif family == "alpamayo2":
        result.update(requirement="Separate CUDA model server. NVIDIA recommends at least 16 GB for its test setup.",
                      shared_12gb="not_recommended", weights_source=source)
    return result


def registry_root(pcla_dir: str | Path | None) -> Path | None:
    supplied = str(pcla_dir or "").strip() or os.environ.get("PCLA_HOME", "").strip()
    if supplied:
        return Path(supplied).expanduser()
    for candidate in (Path("/mnt/d/git/PCLA"), Path("D:/git/PCLA")):
        if (candidate / "agents.json").is_file() or (candidate / "PCLA.py").is_file():
            return candidate
    return None


def _builtin_catalog_entry(root: Path | None, selector: str) -> dict[str, Any]:
    """Report adapter/host presence separately from model-server readiness."""
    name, description = _BUILTIN_ADAPTERS[selector]
    host_available = root is not None and (root / "PCLA.py").is_file()
    host_note = ("PCLA sensor host found; model readiness has not been checked. " if host_available else
                 "PCLA.py sensor host is missing; configure the PCLA directory. ")
    return {
        "selector": selector,
        "label": f"{name} — experimental CARLA adapter",
        "group": "unbenchmarked" if host_available else "unavailable",
        "steps_per_wall_second": None, "benchmark_runs": 0,
        "available": host_available, "builtin": True,
        "note": host_note + description + " This adapter has no CARLA performance benchmark.",
        "rgb_camera_inputs": True,
        "camera_note": "Camera attacks modify the RGB images sent to the model server.",
        "gpu": gpu_profile(selector),
    }


def pcla_catalog(pcla_dir: str | Path | None = None, *,
                 benchmark_path: Path = _BENCHMARK_PATH) -> dict[str, Any]:
    """Return ordered selectors and provenance without importing PCLA or Scenic.

    A supplied directory is authoritative. Missing/invalid registries yield a
    warning while retaining built-in adapters and configured custom values.
    """
    root = registry_root(pcla_dir)
    result: dict[str, Any] = {
        "agents": [_builtin_catalog_entry(root, selector) for selector in _BUILTIN_ADAPTERS],
        "method": _METHOD, "scope": _SCOPE, "caveat": _CAVEAT,
        "source": "", "registry_path": None, "warnings": [],
        "non_rgb_selectors": sorted(NON_RGB_PCLA_SELECTORS),
        "unsupported_families": sorted(UNSUPPORTED_AGENT_FAMILIES),
        "gpu_caveat": GPU_CAVEAT,
    }
    try:
        snapshot = json.loads(Path(benchmark_path).read_text(encoding="utf-8"))
        measurements = snapshot["agents"]
        if not isinstance(measurements, dict):
            raise ValueError("benchmark agents must be an object")
        result["source"] = snapshot["source_directory"]
        if not isinstance(result["source"], str):
            raise ValueError("benchmark source_directory must be a string")
    except (OSError, ValueError, KeyError, TypeError) as exc:
        measurements = {}
        result["source"] = ""
        result["warnings"].append(f"Saved benchmark unavailable: {exc}")

    if root is None:
        result["warnings"].append("PCLA registry not found. Set the PCLA directory and refresh the agent list.")
        return result
    result["registry_path"] = str(root / "agents.json")
    try:
        registry = agent_catalog(root, excluded_families=("autoware",))
        if any(not isinstance(entry.get(key), str) for entry in registry.values()
               for key in ("agent", "config")):
            raise ValueError("registry agent and config paths must be strings")
    except (OSError, ValueError, KeyError, TypeError, AttributeError) as exc:
        result["warnings"].append(f"Cannot read PCLA registry at {root / 'agents.json'}: {exc}")
        return result

    for selector, entry in registry.items():
        if selector in _BUILTIN_ADAPTERS or unsupported_agent_error(selector):
            continue
        saved = measurements.get(selector, {})
        rate = None
        runs = 0
        try:
            if not isinstance(saved, dict):
                raise ValueError("measurement must be an object")
            if saved.get("status") == "finished":
                steps, wall, runs = saved["total_steps"], saved["total_loop_s"], saved["n_runs"]
                if any(isinstance(v, bool) or not isinstance(v, (int, float))
                       or not math.isfinite(v) or v <= 0 for v in (steps, wall)):
                    raise ValueError("steps and loop wall time must be finite positive numbers")
                if isinstance(runs, bool) or not isinstance(runs, int) or runs <= 0:
                    raise ValueError("n_runs must be a positive integer")
                rate = steps / wall
                if not math.isfinite(rate):
                    raise ValueError("throughput must be finite")
        except (ValueError, KeyError, TypeError, OverflowError) as exc:
            result["warnings"].append(f"Invalid saved benchmark for {selector}: {exc}")
            saved, rate, runs = {}, None, 0
        missing = unavailable_assets(root, entry)
        lbc = selector.split("_", 1)[0] == "lbc"
        if lbc:
            # Those runs may have timed an uninitialized RGBPointModel. Keep
            # the saved source data, but do not present them as a valid ranking.
            rate, runs = None, 0
        if missing:
            group, suffix, note = "unavailable", "missing agent/config assets", missing
        elif rate is not None:
            group, suffix = "benchmarked", f"{rate:.2f} steps/wall s"
            note = f"{runs} completed runs in the saved Town06 cohort."
        else:
            group = "unbenchmarked"
            suffix = "prior benchmark failed" if saved.get("status") == "failed" else "no comparable benchmark"
            note = str(saved.get("error", "No completed comparable runs in the saved cohort."))
        if lbc:
            suffix = "trained LBC weights required" if not missing else suffix
            note += (" Requires a trained LBC RGBPointModel checkpoint in rgb_model_dir; "
                     "WOR main_model_dir is incompatible. Historical timings are excluded "
                     "because trained LBC weight loading was disabled in the audited host.")
        result["agents"].append({
            "selector": selector, "label": f"{selector} — {suffix}",
            "group": group, "steps_per_wall_second": rate,
            "benchmark_runs": runs, "available": not bool(missing), "note": note,
            "rgb_camera_inputs": False if selector in NON_RGB_PCLA_SELECTORS else None,
            "camera_note": (_PRIVILEGED_RGB_NOTE if selector.startswith(("carl_plant", "plant2"))
                            else _NO_RGB_NOTE) if selector in NON_RGB_PCLA_SELECTORS else "",
            "gpu": gpu_profile(selector),
        })
    order = {"benchmarked": 0, "unbenchmarked": 1, "unavailable": 2}
    result["agents"].sort(key=lambda item: (
        order[item["group"]],
        -(item["steps_per_wall_second"] or 0) if item["group"] == "benchmarked" else 0,
        item["selector"],
    ))
    return result
