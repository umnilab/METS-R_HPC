"""Bridge JSON-based demos to the same input staging used by metsr.launch."""

from pathlib import Path

from metsr.config import resolve_config
from metsr.errors import ConfigurationError
from metsr.simulation import _new_run_dir
from metsr.utils.configuration import read_run_config


def demo_options(path, *, seed=None, name=None):
    """Prepare one isolated Docker run, keeping the demo's telemetry settings."""
    path = Path(path).expanduser().resolve()
    original = read_run_config(path)
    if original.num_simulations != 1:
        raise ConfigurationError(f"{path}: the demo requires one simulation")
    # Unlike metsr.launch, these examples manage their own Kafka connection.
    config = resolve_config(path, overrides={
        "v2x": getattr(original, "v2x", False), "seed": seed, "name": name,
    })
    network = config.resolve_path(config["network_file"], "network_file")
    options = config.launch_options(_new_run_dir(None, config))
    options.run_config = str(path)
    options.host_network_file = network
    return options
