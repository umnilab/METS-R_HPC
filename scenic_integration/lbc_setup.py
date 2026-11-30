"""Require trained LBC weights before permitting an installed LBC policy to run.

Some PCLA registries point LBC at WOR's configuration, and the installed LBC
agent has its checkpoint load commented out. WOR's ``main_model_dir`` is a
different architecture: it must never be used as an LBC checkpoint fallback.
"""
from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path


def resolve_lbc_checkpoint(config_file: str | Path, pcla_root: str | Path) -> Path:
    """Check the exact configured LBC checkpoint before importing GPU models.

    Relative paths follow the installed WOR/LBC asset convention: paths such as
    ``wor_pretrained/...`` are rooted at ``PCLA/pcla_agents``. A path explicitly
    starting with ``pcla_agents`` is rooted at PCLA itself. Absolute paths work
    unchanged. No directory search or substitute checkpoint is attempted.
    """
    import yaml

    config_file = Path(config_file)
    try:
        config = yaml.safe_load(config_file.read_text(encoding="utf-8"))
    except (OSError, ValueError, yaml.YAMLError) as exc:
        raise RuntimeError(f"Cannot read LBC configuration {config_file}: {exc}") from exc
    value = config.get("rgb_model_dir") if isinstance(config, Mapping) else None
    if not isinstance(value, str) or not value.strip():
        raise RuntimeError(
            f"LBC configuration {config_file} does not provide rgb_model_dir. "
            "Configure a trained LBC RGBPointModel checkpoint; WOR's main_model_dir "
            "is incompatible. Refusing to drive with uninitialized LBC planner weights."
        )
    checkpoint = Path(value.strip()).expanduser()
    if not checkpoint.is_absolute():
        root = Path(pcla_root)
        checkpoint = root / checkpoint if checkpoint.parts[0] == "pcla_agents" else root / "pcla_agents" / checkpoint
    checkpoint = checkpoint.resolve()
    if not checkpoint.is_file():
        raise RuntimeError(f"Configured LBC RGBPointModel checkpoint does not exist: {checkpoint}")
    return checkpoint


def load_lbc_checkpoint(agent, checkpoint: str | Path) -> dict[str, str]:
    """Strictly load the preflighted state dictionary into this agent instance."""
    checkpoint = Path(checkpoint).resolve()
    previous = getattr(agent, "_demo5_lbc_checkpoint", None)
    if previous == str(checkpoint):
        return {"lbc_checkpoint": previous}
    model = getattr(agent, "rgb_model", None)
    if not callable(getattr(model, "load_state_dict", None)) or not callable(getattr(model, "eval", None)):
        raise RuntimeError("Unsupported LBC agent: expected rgb_model with load_state_dict and eval")
    if not checkpoint.is_file():
        raise RuntimeError(f"Configured LBC RGBPointModel checkpoint does not exist: {checkpoint}")

    import torch

    try:
        # Loading on CPU avoids a second copy of the model weights on the GPU.
        # weights_only prevents arbitrary checkpoint pickle code execution.
        state = torch.load(str(checkpoint), map_location="cpu", weights_only=True)
        if not isinstance(state, Mapping) or not state:
            raise ValueError("expected a nonempty RGBPointModel state dictionary")
        model.load_state_dict(state, strict=True)
        model.eval()
    except Exception as exc:
        raise RuntimeError(
            f"Cannot load trained LBC RGBPointModel weights from {checkpoint}: {exc}. "
            "The agent will not run with partial or random weights."
        ) from exc
    agent._demo5_lbc_checkpoint = str(checkpoint)
    return {"lbc_checkpoint": str(checkpoint)}
