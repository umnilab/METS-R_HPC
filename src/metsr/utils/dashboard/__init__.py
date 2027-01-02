"""Reusable dashboard components; simulator integrations load only when used.

Applications own their scenario configuration, output directories, and lifecycle.
These utilities never import demo entry points or start services at import time.
"""

from importlib import import_module

_EXPORTS = {
    "NetworkMetricsSampler": ("metrics", "NetworkMetricsSampler"),
    "PanelVisibility": ("panels", "PanelVisibility"),
    "RunPerformance": ("performance", "RunPerformance"),
    "RunVideoRecorder": ("recording", "RunVideoRecorder"),
    "StartupTimings": ("startup", "StartupTimings"),
    "V2XCollector": ("v2x", "V2XCollector"),
    "sample_resources": ("resources", "sample_resources"),
    "render_with_records": ("render", "render_with_records"),
    "query_network_records": ("fleet", "query_network_records"),
    "ego_telemetry": ("telemetry", "ego_telemetry"),
    "write_dashboard": ("security", "write_dashboard"),
    "serve_dashboard": ("security", "serve_dashboard"),
}

__all__ = list(_EXPORTS)


def __getattr__(name):
    if name not in _EXPORTS:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    module, attribute = _EXPORTS[name]
    value = getattr(import_module(f"{__name__}.{module}"), attribute)
    globals()[name] = value
    return value


def __dir__():
    return sorted(set(globals()) | set(__all__))
