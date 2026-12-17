"""Instance-local compatibility settings for Scenic and PCLA experiments.

The installed LMDrive agent injects misleading navigation independently of the
experiment's threat setting. SimLingo and TFv4/TFv5 store a startup brake for
their state filter, but return a different control. These adapters keep the native model,
sensor processing, and inference cadence; they do not edit the PCLA checkout.
"""

from collections import deque
from functools import wraps
import inspect
import math
import re
from typing import Any


_PROFILE_ATTRIBUTE = "_pcla_agent_compatibility"


def _unsupported(selector: str, detail: str) -> RuntimeError:
    return RuntimeError(
        f"Scenic dashboard compatibility for {selector!r} does not support this PCLA agent: "
        f"{detail}. Review the installed agent contract before running it."
    )


def _method(agent: Any, name: str, selector: str):
    method = getattr(agent, name, None)
    if not callable(method):
        raise _unsupported(selector, f"expected callable {name}")
    return method


def _require_attributes(agent: Any, names: tuple[str, ...], selector: str) -> None:
    for name in names:
        if not hasattr(agent, name):
            raise _unsupported(selector, f"missing {name}")


def _startup_delay(agent: Any, selector: str) -> float:
    # This misspelling is part of the installed SimLingo/TransFuser contract.
    value = getattr(getattr(agent, "config", None), "inital_frames_delay", None)
    try:
        delay = float(value)
    except (TypeError, ValueError, OverflowError):
        raise _unsupported(selector, "expected numeric config.inital_frames_delay") from None
    if isinstance(value, bool) or not math.isfinite(delay) or delay < 0:
        raise _unsupported(selector, "expected finite nonnegative config.inital_frames_delay")
    return delay


def _step_number(agent: Any, selector: str) -> float:
    value = getattr(agent, "step", None)
    try:
        step = float(value)
    except (TypeError, ValueError, OverflowError):
        raise _unsupported(selector, "expected numeric step") from None
    if isinstance(value, bool) or not math.isfinite(step) or step < -1 or not step.is_integer():
        raise _unsupported(selector, "expected an integer step starting at -1")
    return step


def _stored_startup_brake(agent: Any, selector: str):
    control = getattr(agent, "control", None)
    for name, expected in (("steer", 0.0), ("throttle", 0.0), ("brake", 1.0)):
        try:
            value = float(getattr(control, name))
        except (AttributeError, TypeError, ValueError, OverflowError):
            raise _unsupported(selector, f"startup self.control lacks numeric {name}") from None
        if not math.isfinite(value) or not math.isclose(value, expected, abs_tol=1e-8):
            raise _unsupported(selector, "startup self.control is no longer a full brake")
    return control


def _disable_misleading_navigation(agent: Any, selector: str) -> None:
    planner = getattr(agent, "_instruction_planner", None)
    original = _method(planner, "command2mislead", selector)

    @wraps(original)
    def no_misleading_instruction(*args, **kwargs):
        return ""

    was_active = agent.active_misleading_instruction
    planner.command2mislead = no_misleading_instruction
    agent.active_misleading_instruction = False
    agent.remaining_misleading_frames = 0
    # If attached to an already initialized agent, discard an active misleading
    # instruction so its next inference selects the ordinary route instruction.
    if was_active:
        agent.curr_instruction = ""


def _correct_lmdrive_overlay(agent: Any) -> bool:
    """Repair swapped captions in affected LMDrive displays and saved JPEGs."""
    import ast
    import textwrap

    display = getattr(agent, "_hic", None)
    render = getattr(display, "run_interface", None)
    if not callable(render):
        return False
    # Match only the offending assignment. A fixed upstream checkout or an
    # unknown implementation must pass through without a second swap.
    try:
        source = inspect.getsource(inspect.unwrap(agent.run_step))
        tree = ast.parse(textwrap.dedent(source))
    except (AttributeError, OSError, SyntaxError, TypeError, ValueError):
        return False
    broken = ast.parse(
        "display_data['meta_control'] = 'Throttle: %.2f. Steer: %.2f. Brake: %.2f' "
        "% (control.steer, control.throttle, control.brake)"
    ).body[0]
    if not any(ast.dump(node) == ast.dump(broken)
               for node in ast.walk(tree) if isinstance(node, ast.Assign)):
        return False
    caption = re.compile(r"Throttle: (-?\d+\.\d{2})\. Steer: (-?\d+\.\d{2})\. Brake: (-?\d+\.\d{2})")

    @wraps(render)
    def corrected(input_data):
        label = input_data.get("meta_control")
        match = caption.fullmatch(label) if isinstance(label, str) else None
        if match:
            steer, throttle, brake = match.groups()
            input_data = dict(input_data, meta_control=f"Throttle: {throttle}. Steer: {steer}. Brake: {brake}")
        return render(input_data)

    display.run_interface = corrected
    return True


def configure_agent(agent: Any, selector: str) -> dict[str, Any]:
    """Configure only this Scenic dashboard agent, returning JSON-safe correction metadata.

    Unrelated families return an empty dict without inspecting the agent.
    Repeated calls for the same instance/selector are idempotent. Known families
    fail explicitly when required upstream attributes or methods are absent.
    """
    family = str(selector).split("_", 1)[0]
    is_plant = str(selector).split("_")[:2] == ["carl", "plant"]
    if (family not in {"lmdrive", "simlingo", "tfv4", "tfv5"}
            and selector != "tfv6_visiononly" and not is_plant):
        return {}

    previous = getattr(agent, _PROFILE_ATTRIBUTE, None)
    if previous is not None:
        if not isinstance(previous, dict) or previous.get("selector") != selector:
            raise _unsupported(selector, "instance already has a different compatibility profile")
        return dict(previous)

    profile = {
        "selector": selector,
        "profile": "pcla-controlled-v1",
    }
    if is_plant:
        from scenic_integration.plant_setup import configure_plant_world_route

        profile.update(configure_plant_world_route(agent))
    elif family == "lmdrive":
        original_init = _method(agent, "_init", selector)
        _require_attributes(
            agent,
            ("initialized", "active_misleading_instruction",
             "remaining_misleading_frames", "curr_instruction"),
            selector,
        )
        if agent.initialized:
            _disable_misleading_navigation(agent, selector)

        @wraps(original_init)
        def initialize_without_misleading(*args, **kwargs):
            result = original_init(*args, **kwargs)
            _disable_misleading_navigation(agent, selector)
            return result

        agent._init = initialize_without_misleading
        profile["misleading_navigation_disabled"] = True
        profile["controller_mode"] = getattr(agent, "controller_mode", "unreported")
        profile["control_overlay_corrected"] = _correct_lmdrive_overlay(agent)
    elif selector == "tfv6_visiononly":
        config = getattr(agent, "training_config", None)
        if str(getattr(config, "torch_float_type", None)) != "torch.float16":
            raise _unsupported(selector, "expected the construction-time float16 precision adapter")
        profile["inference_dtype"] = "float16"
    else:
        if family in {"tfv4", "tfv5"}:
            config = getattr(agent, "config", None)
            _require_attributes(config, ("detect_boxes", "use_wp_gru",
                                "use_controller_input_prediction", "inference_direct_controller"), selector)
            # AIM/wp checkpoints were trained only for waypoint control. Do
            # not let a stale DIRECT environment setting select an absent head.
            if not config.use_controller_input_prediction:
                if not config.use_wp_gru:
                    raise _unsupported(selector, "checkpoint has no trained control output")
                config.inference_direct_controller = 0
            elif not config.use_wp_gru:
                config.inference_direct_controller = 1
            _method(agent, "stop_sign_controller_step", selector)
            _require_attributes(agent, ("stop_sign_controller", "bb_buffer"), selector)
            if config.detect_boxes:
                if not agent.stop_sign_controller:
                    agent.stop_sign_buffer = deque(maxlen=1)
                    agent.clear_stop_sign = 0
                agent.stop_sign_controller = 1
            else:
                # The released AIM seeds have detect_boxes=0. Enabling the flag
                # cannot conjure a trained detector or reliable stop compliance.
                agent.stop_sign_controller = 0
                profile["warning"] = (
                    "This checkpoint has no trained stop-sign detection head; "
                    "stop compliance depends on predicted waypoints. Establish "
                    "a clean stopping baseline before interpreting a CHAI attack."
                )
            profile["native_stop_sign_controller"] = bool(agent.stop_sign_controller)
            profile["control_output"] = "path_and_speed" if config.inference_direct_controller else "waypoints"
        original_step = _method(agent, "run_step", selector)
        _startup_delay(agent, selector)
        _step_number(agent, selector)

        @wraps(original_step)
        def step_with_consistent_startup_control(*args, **kwargs):
            result = original_step(*args, **kwargs)
            if _step_number(agent, selector) < _startup_delay(agent, selector):
                return _stored_startup_brake(agent, selector)
            return result

        agent.run_step = step_with_consistent_startup_control
        profile["startup_control_synchronized"] = True

    setattr(agent, _PROFILE_ATTRIBUTE, dict(profile))
    return profile
