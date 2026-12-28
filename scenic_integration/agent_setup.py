"""Scoped import and asset-path setup for installed PCLA agents.

The adapters are shared by the benchmark and native Scenic controller. Optional
agent dependencies are imported only while constructing the selected policy.
"""
from __future__ import annotations

import ast
from contextlib import contextmanager
import functools
import importlib.abc
import importlib.machinery
import importlib.util
import os
from pathlib import Path
import sys
import types

from scenic_integration.agent_maps import agent_imports, selector_entry


def module_override(module, **overrides):
    """Override dependencies for one adapter without changing shared modules."""
    proxy = types.ModuleType(module.__name__)
    proxy.__dict__.update(vars(module))
    proxy.__dict__.update(overrides)
    return proxy


def agent_import_directories(agent_dir: Path) -> tuple[Path, ...]:
    directories = [agent_dir]
    if agent_dir.name == "lmdrive":
        # PCLA vendors its own LAVIS/timm forks; do not install a different lavis.
        directories.extend(path for path in (agent_dir / "LAVIS", agent_dir / "vision_encoder")
                           if path.is_dir())
    return tuple(directories)


class _LavisInferenceLoader(importlib.machinery.SourceFileLoader):
    """Exclude optional diffusion registrations from LMDrive's LAVIS imports."""
    def get_code(self, fullname):
        tree = ast.parse(self.get_data(self.path), filename=self.path)
        optional_modules = {"lavis.models.blip_diffusion_models.blip_diffusion",
                            "lavis.processors.blip_diffusion_processors"}
        omitted = {alias.asname or alias.name for node in tree.body
                   if isinstance(node, ast.ImportFrom) and node.module in optional_modules
                   for alias in node.names}
        tree.body = [node for node in tree.body if not (
            isinstance(node, ast.ImportFrom) and node.module in optional_modules)]
        for node in tree.body:
            if isinstance(node, ast.Assign) and any(
                    isinstance(target, ast.Name) and target.id == "__all__" for target in node.targets):
                if not isinstance(node.value, (ast.List, ast.Tuple)):
                    raise ImportError(f"Unsupported LAVIS exports in {self.path}")
                node.value.elts = [item for item in node.value.elts
                                   if not (isinstance(item, ast.Constant) and item.value in omitted)]
        return compile(tree, self.path, "exec")


class _LavisInferenceFinder(importlib.abc.MetaPathFinder):
    def __init__(self, root: Path):
        self.root = root

    def find_spec(self, fullname, path=None, target=None):
        if fullname not in {"lavis.models", "lavis.processors"}:
            return None
        file = self.root.joinpath(*fullname.split("."), "__init__.py")
        if not file.is_file():
            return None
        return importlib.util.spec_from_file_location(
            fullname, file, loader=_LavisInferenceLoader(fullname, str(file)),
            submodule_search_locations=[str(file.parent)])


@contextmanager
def lmdrive_inference_imports(agent_dir: Path):
    # The driving model does not use BLIP-Diffusion. Its old Diffusers import
    # expects removed Hugging Face APIs; omit only that optional registration.
    # Source files and installed package versions are left untouched.
    if agent_dir.name != "lmdrive" or not (agent_dir / "LAVIS").is_dir():
        yield
        return
    finder = _LavisInferenceFinder(agent_dir / "LAVIS")
    sys.meta_path.insert(0, finder)
    try:
        yield
    finally:
        sys.meta_path.remove(finder)


class _LMDriveAgentLoader(importlib.machinery.SourceFileLoader):
    """Fix LMDrive's bounded LiDAR copy without changing its preprocessing."""
    def get_code(self, fullname):
        tree = ast.parse(self.get_data(self.path), filename=self.path)
        broken_copy = ast.dump(ast.parse("lidar[:num_points, :4] = lidar_xyzr").body[0])
        for function in tree.body:
            if isinstance(function, ast.FunctionDef) and function.name == "lidar_to_raw_features":
                for statement in function.body:
                    if ast.dump(statement) == broken_copy:
                        # Keep ego filtering, the seeded shuffle, sanitization,
                        # padding and rotation. Cap only the shuffled source copy.
                        statement.value = ast.copy_location(
                            ast.parse("lidar_xyzr[:num_points, :4]", mode="eval").body,
                            statement.value)
        return compile(ast.fix_missing_locations(tree), self.path, "exec")


def resolve_agent_asset_paths(value, root: Path):
    """Resolve PCLA-local config paths, preserving Hub IDs and absolute paths."""
    if isinstance(value, str) and value.startswith(("pcla_agents/", "./pcla_agents/")):
        return str(root / value)
    if isinstance(value, dict):
        for key, item in value.items():
            value[key] = resolve_agent_asset_paths(item, root)
    elif isinstance(value, list):
        value[:] = [resolve_agent_asset_paths(item, root) for item in value]
    elif isinstance(value, tuple):
        value = tuple(resolve_agent_asset_paths(item, root) for item in value)
    return value


def configure_agent_asset_paths(module, family: str, root: Path):
    """Adapt the controller's config reader before its model is constructed."""
    if family == "lmdrive":
        original_load = module.imp.load_source

        def load_config(*args, **kwargs):
            config_module = original_load(*args, **kwargs)
            config_class = config_module.GlobalConfig
            original_init = config_class.__init__

            @functools.wraps(original_init)
            def initialize(config, *args, **kwargs):
                original_init(config, *args, **kwargs)
                for name in ("preception_model_ckpt", "lmdrive_ckpt"):
                    value = getattr(config, name)
                    setattr(config, name, resolve_agent_asset_paths(value, root))

            config_class.__init__ = initialize
            return config_module

        module.imp = module_override(module.imp, load_source=load_config)
    elif family in {"minddrive", "orion"}:
        original_config = module.Config

        class AssetConfig(original_config):
            @staticmethod
            def fromfile(*args, **kwargs):
                config = original_config.fromfile(*args, **kwargs)
                resolve_agent_asset_paths(config._cfg_dict, root)
                return config

        module.Config = AssetConfig


def configure_tfv6_precision(module):
    """Use FP16 autocast for this loaded agent without changing shared Torch.

    LEAD's TrainingConfig.torch_float_type is a read-only BF16 property. A
    module-local subclass preserves isinstance checks and all checkpoint fields,
    and takes effect before ClosedLoopInference creates its models.
    """
    config_class = getattr(module, "TrainingConfig", None)
    torch_module = getattr(module, "torch", None)
    if not isinstance(config_class, type) or not hasattr(config_class, "torch_float_type") \
            or not hasattr(torch_module, "float16"):
        raise RuntimeError("Unsupported tfv6 TrainingConfig precision contract")

    class Float16TrainingConfig(config_class):
        @property
        def torch_float_type(self):
            return torch_module.float16

    module.TrainingConfig = Float16TrainingConfig


# Apply each adapter after the native module has defined its configuration classes.
class _AgentConfigLoader(importlib.abc.Loader):
    def __init__(self, loader, family: str, root: Path, selector=None):
        self.loader, self.family, self.root, self.selector = loader, family, root, selector

    def create_module(self, spec):
        return self.loader.create_module(spec)

    def exec_module(self, module):
        self.loader.exec_module(module)
        configure_agent_asset_paths(module, self.family, self.root)
        if self.family == "minddrive":
            from .minddrive_checkpoint import install_minddrive_checkpoint_guard

            install_minddrive_checkpoint_guard(module)
        if self.selector == "tfv6_visiononly":
            configure_tfv6_precision(module)


@contextmanager
def agent_config_paths(pcla_cls, root: Path, agent_file: Path, *, selector=None):
    # PCLA uses spec_from_file_location rather than normal imports. Override its
    # module-local importlib reference only; never change the process cwd or the
    # shared importlib/imp modules while Scenic and sensor threads are running.
    family = agent_file.parent.name
    if family not in {"lmdrive", "minddrive", "orion"} and selector != "tfv6_visiononly":
        yield
        return
    module = sys.modules[pcla_cls.__module__]
    original = module.importlib

    def spec_from_file_location(name, location, *args, **kwargs):
        spec = original.util.spec_from_file_location(name, location, *args, **kwargs)
        if spec is not None and Path(location).resolve() == agent_file.resolve():
            if family == "lmdrive" and isinstance(spec.loader, importlib.machinery.SourceFileLoader):
                spec.loader = _LMDriveAgentLoader(name, str(location))
            spec.loader = _AgentConfigLoader(spec.loader, family, root.resolve(), selector)
        return spec

    module.importlib = module_override(original, util=module_override(
        original.util, spec_from_file_location=spec_from_file_location))
    try:
        yield
    finally:
        module.importlib = original


@contextmanager
def lmdrive_sensor_attributes(pcla_cls, selector: str):
    """Use LMDrive's reference GNSS noise only while PCLA creates its sensors."""
    if selector.split("_", 1)[0] != "lmdrive":
        yield
        return
    module = sys.modules.get(pcla_cls.__module__)
    original = getattr(module, "setup_sensor_attributes", None)
    if not callable(original):
        raise RuntimeError(
            f"Cannot configure LMDrive sensors for {selector}: expected callable "
            f"{pcla_cls.__module__}.setup_sensor_attributes"
        )

    @functools.wraps(original)
    def setup_sensor_attributes(bp, sensor_spec, *args, **kwargs):
        configured = original(bp, sensor_spec, *args, **kwargs)
        if sensor_spec["type"].startswith("sensor.other.gnss"):
            if not callable(getattr(configured, "set_attribute", None)):
                raise RuntimeError(
                    f"Cannot configure LMDrive sensors for {selector}: "
                    "setup_sensor_attributes did not return a sensor blueprint"
                )
            # LMDrive's official wrapper leaves these at CARLA's zero defaults:
            # https://github.com/opendilab/LMDrive/blob/main/leaderboard/leaderboard/autoagents/agent_wrapper.py
            # https://carla.readthedocs.io/en/0.9.15/ref_sensors/#gnss-sensor
            # PCLA adds noise here; preserve its other attributes and all other
            # sensor types, then restore the expected LMDrive GNSS profile.
            for axis in ("alt", "lat", "lon"):
                configured.set_attribute(f"noise_{axis}_stddev", "0.0")
        return configured

    # PCLA imports the function into its own module. Replace only that binding;
    # leave the shared pcla_functions module and installed source untouched.
    module.setup_sensor_attributes = setup_sensor_attributes
    try:
        yield
    finally:
        module.setup_sensor_attributes = original


@contextmanager
def native_agent_imports(pcla_cls, selector: str):
    """Resolve model assets and sensor profiles during controller construction."""
    family = selector.split("_", 1)[0]
    if family not in {"lmdrive", "minddrive", "orion"} and selector != "tfv6_visiononly":
        yield
        return

    module = sys.modules.get(pcla_cls.__module__)
    module_file = getattr(module, "__file__", None)
    if not module_file:
        raise RuntimeError(
            f"Cannot locate installed PCLA assets for {selector}: "
            f"{pcla_cls.__module__} has no module file"
        )
    root = Path(module_file).resolve().parent
    try:
        entry = selector_entry(root, selector)
        agent_file = root / entry["agent"]
        config_file = root / entry["config"]
    except (OSError, ValueError, KeyError, TypeError, StopIteration) as exc:
        raise RuntimeError(
            f"Cannot resolve {family} selector {selector} in {root / 'agents.json'}: {exc}"
        ) from exc
    agent_dir = agent_file.parent
    required = [agent_file, config_file / "config.json" if family == "tfv6" else config_file]
    if family == "lmdrive":
        required.extend((
            agent_dir / "LAVIS" / "lavis" / "__init__.py",
            agent_dir / "vision_encoder" / "timm" / "__init__.py",
        ))
    missing = [str(path) for path in required if not path.is_file()]
    if missing:
        raise RuntimeError(
            f"Missing installed {family} assets for {selector}: {', '.join(missing)}"
        )

    defaults = {"PCLA_WATCHDOG_SEC": "900"}
    if family == "lmdrive":
        # LMDrive's original PID uses the first 0.5 s waypoint interval.
        # PCLA's optional recovery mode can replace it with a faster later
        # interval, even at a predicted stop. Select the upstream PID at setup.
        defaults["PCLA_LMDRIVE_CONTROLLER"] = "upstream"
    scoped = {key: value for key, value in defaults.items() if key not in os.environ}
    try:
        os.environ.update(scoped)
        with agent_imports(*agent_import_directories(agent_dir)), \
                lmdrive_inference_imports(agent_dir), \
                agent_config_paths(pcla_cls, root, agent_file, selector=selector), \
                lmdrive_sensor_attributes(pcla_cls, selector):
            yield
    finally:
        for key, value in scoped.items():
            if os.environ.get(key) == value:
                os.environ.pop(key, None)
