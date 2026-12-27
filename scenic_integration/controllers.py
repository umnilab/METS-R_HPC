"""Optional controller adapters shared by Scenic experiments and demo runners.

Importing this module does not import PCLA, CARLA, NumPy, or dashboard code.
The caller owns simulation stepping and vehicle lifetime; ``step(tick=...)``
performs at most one inference and control application for that tick.
"""

from __future__ import annotations

import importlib.metadata
import math
import os
from pathlib import Path
import sys
import tempfile
from typing import Any, Callable, Dict, Mapping, Optional, Sequence, Tuple


def normalize_vehicle_control(control) -> bool:
    """Saturate finite PCLA actuator commands to Scenic/CARLA's valid ranges."""
    values = {}
    changed = False
    for name, low, high in (("throttle", 0.0, 1.0), ("brake", 0.0, 1.0), ("steer", -1.0, 1.0)):
        value = float(getattr(control, name))
        if not math.isfinite(value):
            raise ValueError(f"PCLA returned non-finite {name}: {value}")
        values[name] = max(low, min(high, value))
        changed |= values[name] != value
    for name, value in values.items():
        setattr(control, name, value)
    return changed


def _import_pcla(pcla_dir: Optional[str]) -> Any:
    pcla_dir = pcla_dir or os.environ.get("PCLA_HOME")
    if pcla_dir:
        root = Path(pcla_dir).expanduser().resolve()
        if not (root / "PCLA.py").exists():
            raise RuntimeError(f"--pcla-dir does not contain PCLA.py: {root}")
        if str(root) not in sys.path:
            sys.path.append(str(root))
    # Fail early with a repair command for incompatible PCLA parser installs.
    try:
        runtime_version = importlib.metadata.version("antlr4-python3-runtime")
    except importlib.metadata.PackageNotFoundError:
        runtime_version = "not installed"

    try:
        import omegaconf  # noqa: F401
    except Exception as exc:
        detail = (str(exc) or type(exc).__name__).splitlines()[0]
        if "Could not deserialize ATN" not in detail:
            raise
        repair = (
            f'"{sys.executable}" -m pip install --force-reinstall '
            "antlr4-python3-runtime==4.9.3"
        )
        raise RuntimeError(
            "PCLA cannot load OmegaConf because its generated parser is "
            "incompatible with the installed antlr4-python3-runtime "
            f"({runtime_version}). PCLA pins version 4.9.3. Repair this "
            f"Python environment with: {repair}"
        ) from exc
    try:
        import PCLA as pcla_module
    except ImportError as exc:
        raise RuntimeError(
            "Could not import PCLA. Activate the PCLA Conda environment and pass "
            "--pcla-dir or set PCLA_HOME to the PCLA checkout."
        ) from exc
    return pcla_module


def _install_policy_inputs(pcla, contract, *, timestep_s=None):
    """Install instance adapters after sensor construction, with owned cleanup."""
    from .agent_contracts import install_provider_tick
    from .agent_sensor_sync import install_sensor_alignment
    from .agent_sensor_audit import install_sensor_audit
    from .minddrive_projection import install_minddrive_projection
    from .minddrive_pose import install_minddrive_pose
    from .minddrive_startup import install_minddrive_startup
    from .tfv6_stop_completion import install_tfv6_stop_completion
    from .tfv6_stop_recovery import install_tfv6_stop_recovery

    try:
        # Direct Scenic and standalone PCLA runs must use the same route
        # instructions as dashboard runs. The dashboard may call this again.
        selector = contract.get("selector", "")
        if selector.startswith("lmdrive_") and getattr(pcla, "agent_instance", None) is not None:
            from .agent_compat import configure_agent

            contract["lmdrive"] = configure_agent(pcla.agent_instance, selector)
        # The provider wrapper captures the requested frame before native
        # get_action updates GameTime and asks the interface for observations.
        install_provider_tick(pcla, contract)
        install_sensor_alignment(pcla, contract, timestep_s=timestep_s)
        install_sensor_audit(pcla, contract)
        install_minddrive_projection(pcla, contract)
        install_minddrive_pose(pcla, contract)
        install_minddrive_startup(pcla, contract)
        install_tfv6_stop_completion(pcla, contract)
        install_tfv6_stop_recovery(pcla, contract)
    except BaseException:
        try:
            pcla.cleanup(destroy_vehicle=False)
        except Exception:
            pass  # Preserve the input-contract failure, not a cleanup error.
        raise


def _construct_pcla(pcla_class, agent_type, actor, route, client):
    """Load bundled agent dependencies while preserving the caller's imports."""
    from .agent_contracts import validate_world_contract
    from .agent_camera_profile import minddrive_camera_profile
    from .agent_text import install_generated_text_hook

    contract = validate_world_contract(agent_type, client, actor)
    if agent_type in ("impromptu_vla", "alpamayo2_edge"):
        if agent_type == "alpamayo2_edge":
            from .alpamayo2_edge import create_alpamayo_pcla as create_adapter
        else:
            from .impromptu_vla import create_impromptu_pcla as create_adapter
        pcla = create_adapter(pcla_class, actor, route, client)
        # The remote policies sample the caller's fixed-step camera stream.
        try:
            settings_reader = getattr(getattr(pcla, "world", None), "get_settings", None)
            timestep_s = settings_reader().fixed_delta_seconds if callable(settings_reader) else None
        except BaseException:
            try:
                pcla.cleanup(destroy_vehicle=False)
            except Exception:
                pass
            raise
        _install_policy_inputs(pcla, contract, timestep_s=timestep_s)
        calibration = getattr(getattr(pcla, "agent_instance", None), "input_calibration", None)
        if isinstance(calibration, dict):
            contract["input_calibration"] = calibration
        pcla._pcla_input_contract = contract
        return pcla
    from .agent_setup import native_agent_imports

    lbc_checkpoint = None
    if agent_type.split("_", 1)[0] == "lbc":
        from .agent_maps import selector_entry
        from .lbc_setup import resolve_lbc_checkpoint

        module = sys.modules[pcla_class.__module__]
        root = Path(module.__file__).resolve().parent
        entry = selector_entry(root, agent_type)
        lbc_checkpoint = resolve_lbc_checkpoint(root / entry["config"], root)

    saved_utils = {
        name: module for name, module in sys.modules.copy().items()
        if name == "utils" or name.startswith("utils.")
    }
    try:
        # PCLA evicts the parent "utils", but cached children can still belong
        # to this repository (e.g. utils.visualization, also used by LBC/WOR).
        # Remove the whole tree so the agent's relative imports load together.
        for name in saved_utils:
            sys.modules.pop(name, None)
        with native_agent_imports(pcla_class, agent_type), \
                minddrive_camera_profile(pcla_class, agent_type) as camera_audit:
            pcla = pcla_class(agent_type, actor, str(route), client)
        if agent_type.split("_", 1)[0] == "minddrive":
            contract["camera_profile"] = camera_audit
            model = getattr(getattr(pcla, "agent_instance", None), "model", None)
            checkpoint_guard = getattr(model, "_pcla_minddrive_checkpoint_guard", None)
            if isinstance(checkpoint_guard, dict):
                contract["checkpoint_compatibility"] = checkpoint_guard
        if lbc_checkpoint is not None:
            from .lbc_setup import load_lbc_checkpoint
            try:
                contract.update(load_lbc_checkpoint(pcla.agent_instance, lbc_checkpoint))
            except BaseException:
                try:
                    pcla.cleanup(destroy_vehicle=False)
                except Exception:
                    pass  # Preserve the failed checkpoint validation.
                raise
        _install_policy_inputs(pcla, contract)
        # Some custom hosts return immutable handles. Their contract remains
        # unverified; ordinary PCLA instances always expose an instance dict.
        if hasattr(pcla, "__dict__"):
            pcla._pcla_input_contract = contract
        install_generated_text_hook(pcla, agent_type)
        return pcla
    finally:
        for name in list(sys.modules):
            if name == "utils" or name.startswith("utils."):
                sys.modules.pop(name, None)
        sys.modules.update(saved_utils)


def create_scenic_pcla(simulation, ego, agent_type, route, route_output=None):
    """Construct the native Scenic policy toward its METS-R trip destination.

    The Scenic behavior owns action application; this function neither applies
    initial controls nor advances the simulator. Imports are deferred until the
    behavior starts, so autopilot scenarios do not require PCLA. CARLA chooses
    intermediate roads and lanes while preserving the METS-R trip destination.
    Generated routes default to a unique directory under ``output/scenic/``;
    runners can supply ``route_output`` to keep them with their other artifacts.
    """
    from .agent_contracts import validate_simulation_timestep

    validate_simulation_timestep(agent_type, getattr(simulation, "timestep", None))
    if agent_type == "alpamayo2_edge":
        from .alpamayo2_edge import ticks_per_sample
        ticks_per_sample(simulation.timestep)
    pcla_home = os.environ.get("PCLA_HOME")
    if pcla_home and pcla_home not in sys.path:
        sys.path.append(pcla_home)
    from PCLA import PCLA
    from pcla_functions.route_maker import route_maker

    if not ego.carlaActor:
        raise RuntimeError("PCLA requires the ego's CARLA actor")
    if route is None:
        if not getattr(ego, "route", None):
            raise RuntimeError("Missing authoritative METS-R ego route")
        from scenic.simulators.metsr.routing_utils import (
            generate_carla_destination_trajectory,
        )

        # Use the planner directly: the simulation's install helper also
        # changes Traffic Manager state, which the PCLA behavior owns.
        locations = generate_carla_destination_trajectory(
            simulation, ego.route[-1], ego,
        )
        waypoints = [simulation.map.get_waypoint(location) for location in locations]
        waypoints = [waypoint for waypoint in waypoints if waypoint is not None]
        if len(waypoints) <= 1:
            raise RuntimeError("PCLA route needs at least two road waypoints")
        if route_output is None:
            output_root = Path(__file__).resolve().parents[1] / "output" / "scenic"
            output_root.mkdir(parents=True, exist_ok=True)
            run_dir = Path(tempfile.mkdtemp(prefix="run_", dir=output_root))
            route_output = run_dir / "routes" / "ego_route.xml"
        route = str(route_output)
        Path(route).parent.mkdir(parents=True, exist_ok=True)
        # PCLA replans each XML leg. Keep this single start/destination trace
        # intact so intermediate samples cannot reset junction turn commands.
        route_maker([waypoints[0], waypoints[-1]], savePath=route)
    return _construct_pcla(PCLA, agent_type, ego.carlaActor, route, simulation.carla_client)


def _distance(a: Any, b: Any) -> float:
    return math.sqrt(
        (float(a.x) - float(b.x)) ** 2
        + (float(a.y) - float(b.y)) ** 2
        + (float(a.z) - float(b.z)) ** 2
    )


def _generate_pcla_route(
    pcla_module: Any,
    carla_client: Any,
    ego_actor: Any,
    output_path: Path,
    end_spawn_index: Optional[int],
    min_distance_m: float,
) -> Path:
    world = carla_client.get_world()
    start_location = ego_actor.get_location()
    spawn_points = list(world.get_map().get_spawn_points())
    if len(spawn_points) < 2:
        raise RuntimeError("CARLA map did not expose enough spawn points for a PCLA route")

    if end_spawn_index is not None:
        if not 0 <= int(end_spawn_index) < len(spawn_points):
            raise ValueError(
                f"--route-end-spawn-index must be in [0, {len(spawn_points) - 1}]"
            )
        candidates = [spawn_points[int(end_spawn_index)]]
    else:
        candidates = sorted(
            spawn_points,
            key=lambda transform: _distance(start_location, transform.location),
            reverse=True,
        )
        preferred = [
            transform
            for transform in candidates
            if _distance(start_location, transform.location) >= float(min_distance_m)
        ]
        candidates = (preferred or candidates)[:20]

    last_error: Optional[BaseException] = None
    for destination in candidates:
        try:
            waypoints = pcla_module.location_to_waypoint(
                carla_client, start_location, destination.location
            )
            if len(waypoints) <= 1:
                continue
            output_path.parent.mkdir(parents=True, exist_ok=True)
            # These samples belong to one planned route, not separate via
            # points: PCLA needs the complete leg to classify each turn.
            pcla_module.route_maker([waypoints[0], waypoints[-1]], str(output_path))
            if output_path.exists():
                return output_path
        except Exception as exc:
            last_error = exc
    raise RuntimeError("Could not generate a connected CARLA route for PCLA") from last_error


class PCLAController:
    """Own PCLA sensors and inference while leaving stepping to the simulator.

    ``args`` uses the existing demo arguments (``pcla_dir``, ``pcla_agent``,
    ``pcla_route``, and route generation options). Relative routes resolve against
    the working directory unless a runner supplies ``path_resolver``. A dashboard
    may supply ``tap_factory``; headless experiments need no camera display tap.
    """

    def __init__(
        self,
        args: Any,
        carla_module: Any,
        carla_client: Any,
        ego_actor: Any,
        *,
        tap_factory: Optional[Callable[[Any], Any]] = None,
        path_resolver: Optional[Callable[[str], Path]] = None,
    ) -> None:
        self.ego_actor = ego_actor
        self.last_control: Any = None
        self.tap: Any = None
        self.pcla: Any = None
        self._last_tick: Any = None
        resolve_path = path_resolver or (lambda path: Path(path).expanduser().resolve())

        try:
            ego_actor.set_autopilot(False)
        except Exception:
            pass
        try:
            ego_actor.set_simulate_physics(True)
        except Exception:
            pass
        ego_actor.apply_control(carla_module.VehicleControl(throttle=0.0, brake=1.0))

        pcla_module = _import_pcla(args.pcla_dir)
        if args.pcla_route:
            route_path = resolve_path(args.pcla_route)
            if not route_path.exists():
                raise FileNotFoundError(f"PCLA route does not exist: {route_path}")
        else:
            route_path = _generate_pcla_route(
                pcla_module,
                carla_client,
                ego_actor,
                resolve_path(args.route_output),
                args.route_end_spawn_index,
                args.route_min_distance_m,
            )
        self.route_path = route_path

        self.pcla = _construct_pcla(
            pcla_module.PCLA, args.pcla_agent, ego_actor, route_path, carla_client,
        )
        if tap_factory is not None:
            try:
                self.tap = tap_factory(self.pcla)
            except Exception:
                # Constructor failure must not leak PCLA sensors into the next run.
                self.close(destroy_vehicle=False)
                raise

    @property
    def camera_specs(self) -> Sequence[Mapping[str, Any]]:
        if self.tap is not None:
            return self.tap.camera_specs
        agent = getattr(self.pcla, "agent_instance", None)
        return [
            dict(spec)
            for spec in agent.sensors()
            if str(spec.get("type", "")).startswith("sensor.camera.rgb")
        ] if agent is not None else []

    def get_action(self) -> Any:
        """Infer a control for a Scenic behavior which owns control application."""
        if self.pcla is None:
            raise RuntimeError("PCLA controller is closed")
        return self.pcla.get_action()

    def step(self, tick: Any = None) -> Any:
        """Infer and apply one control; repeated calls for a tick are idempotent."""
        if self.pcla is None:
            raise RuntimeError("PCLA controller is closed")
        if tick is not None and tick == self._last_tick:
            return self.last_control
        control = self.get_action()
        self.ego_actor.apply_control(control)
        self.last_control = control
        self._last_tick = tick
        return control

    def camera_snapshots(self) -> Dict[str, Tuple[str, bytes, Any]]:
        return {} if self.tap is None else self.tap.snapshots()

    def close(self, *, destroy_vehicle: bool = False) -> None:
        """Close sensors once, preserving the simulator-owned vehicle by default."""
        if self.tap is not None:
            tap, self.tap = self.tap, None
            try:
                tap.close()
            except Exception as exc:
                print(f"PCLA camera tap cleanup warning: {(str(exc) or type(exc).__name__).splitlines()[0]}")
        if self.pcla is not None:
            pcla, self.pcla = self.pcla, None
            try:
                if destroy_vehicle:
                    pcla.cleanup()
                else:
                    pcla.cleanup(destroy_vehicle=False)
            except Exception as exc:
                print(f"PCLA cleanup warning: {(str(exc) or type(exc).__name__).splitlines()[0]}")
