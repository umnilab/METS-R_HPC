"""Static figures for comparisons and learning curves."""

import csv
from pathlib import Path

from .errors import ConfigurationError, require

# Validated on a white surface for normal and color-deficient vision, in this order.
SERIES = ("#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac", "#008a17", "#6a4ce2", "#ec4647")
_INK, _SECONDARY, _GRID, _SURFACE = "#191919", "#666666", "#e7e7e7", "#ffffff"
_LABELS = {"reward": "Episode reward", "mean_delay_s": "Mean delay (s)", "mean_queue_veh": "Mean queue (vehicles)",
           "service_rate": "Service rate", "mean_wait_min": "Mean wait (min)", "abandoned": "Abandoned requests",
           "charging_cost": "Charging cost ($)", "empty_km": "Empty distance (km)", "energy_kwh": "Energy (kWh)"}


def _axes(width, height, columns=1):
    pyplot = require("matplotlib.pyplot", "viz", "Drawing figures")
    figure, axes = pyplot.subplots(1, columns, figsize=(width, height), dpi=200, layout="constrained", squeeze=False)
    figure.set_facecolor(_SURFACE)
    for item in axes[0]:
        item.set_facecolor(_SURFACE)
        for side in ("top", "right", "left"):
            item.spines[side].set_visible(False)
        item.spines["bottom"].set_color(_GRID)
        item.tick_params(colors=_SECONDARY, labelsize=8, length=0)
        item.set_axisbelow(True)
    return figure, list(axes[0])


def _minus(number):
    """Write a number with a real minus sign."""
    return number.replace("-", "\u2212")


def label(metric):
    """Return the axis label of a metric."""
    return _LABELS.get(metric, metric.replace("_", " ").capitalize())


def _save(figure, path):
    if path is not None:
        from matplotlib import pyplot
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        figure.savefig(path, facecolor=_SURFACE)
        pyplot.close(figure)
    return figure


def plot_results(results, metric="reward", path=None):
    """Draw one row per policy: every episode, the mean and its 95% interval."""
    rows = [row for row in results.summary(metric) if row["mean"] is not None]
    if not rows:
        raise ConfigurationError(f"No completed episode defines {metric!r}")
    figure, (axes,) = _axes(6.4, 0.9 + 0.5 * len(rows))
    axes.grid(axis="x", color=_GRID, linewidth=0.8)
    for position, row in enumerate(rows):
        values = list(results.values(row["policy"], metric).values())
        axes.plot(values, [position] * len(values), "o", color=SERIES[0], alpha=0.35, markersize=6, markeredgewidth=0)
        if row["interval"] is not None:
            axes.plot([row["mean"] - row["interval"], row["mean"] + row["interval"]], [position] * 2, color=_INK, linewidth=2)
        axes.plot([row["mean"]], [position], "o", color=_INK, markersize=8, markeredgecolor=_SURFACE, markeredgewidth=1.5)
        axes.annotate(f"{row['mean']:.1f}", (row["mean"], position), xytext=(0, 8), textcoords="offset points",
                      ha="center", fontsize=8, color=_INK)
    axes.set_yticks(range(len(rows)), [row["policy"] for row in rows], fontsize=9, color=_INK)
    axes.set_ylim(len(rows) - 0.5, -0.6)
    axes.set_xlabel(f"{label(metric)}. Dots: episodes. Line: 95% interval of the mean", fontsize=8, color=_SECONDARY)
    return _save(figure, path)


def read_evaluations(run_dir, metric="reward"):
    """Return ``[(environment steps, mean over seeds)]`` from one training run."""
    points = {}
    with open(Path(run_dir) / "evaluations.csv", newline="", encoding="utf-8") as stream:
        for row in csv.DictReader(stream):
            if row.get(metric) not in (None, ""):
                points.setdefault(int(row["environment_steps"]), []).append(float(row[metric]))
    return [(steps, sum(values) / len(values)) for steps, values in sorted(points.items())]


def plot_learning_curve(run_dirs, references=(), metric="reward", path=None, title=None, scale="linear", bounds=None,
                        name="PPO"):
    """Draw evaluation results over environment steps for one or more training runs.

    Each run is a thin line, and their mean is the thick one. ``references``
    are ``(name, value)`` pairs, such as the means of rule-based policies.
    ``bounds`` limits the vertical axis. Values outside it are named with an
    arrow, so a poor start or a weak rule does not flatten the rest.
    """
    runs = [read_evaluations(run, metric) for run in run_dirs]
    shared = sorted(set.intersection(*({steps for steps, _ in run} for run in runs)))
    if not shared:
        raise ConfigurationError("These runs have no evaluation step in common")
    figure, (axes,) = _axes(6.4, 3.6)
    axes.grid(axis="y", color=_GRID, linewidth=0.8)
    axes.set_yscale(scale)
    if len(runs) > 1:
        for run in runs:
            axes.plot(*zip(*run), color=SERIES[0], linewidth=1, alpha=0.35)
    means = [sum(dict(run)[steps] for run in runs) / len(runs) for steps in shared]
    axes.plot(shared, means, color=SERIES[0], linewidth=2)
    end = max(steps for run in runs for steps, _ in run)
    if bounds:
        axes.set_ylim(*bounds)
    low, high = axes.get_ylim()

    def mark(who, value):
        arrow = " \u2193" if value < low else " \u2191" if value > high else ""
        return value, f"{who} {_minus(f'{value:,.1f}')}{arrow}"

    for _, value in references:
        if low <= value <= high:
            axes.axhline(value, color=_SECONDARY, linewidth=1, linestyle=(0, (4, 3)), zorder=1)
    axes.set_xlim(0, end)
    _direct_labels(figure, axes, end, [(*mark(name, means[-1]), True), *((*mark(who, value), False) for who, value in references)])
    if not low <= means[0] <= high:
        # Name the first point where the curve enters the plot.
        inside = next((steps for steps, value in zip(shared, means) if low <= value <= high), end)
        axes.annotate(f"starts at {_minus(f'{means[0]:,.0f}')}", (inside, low), xytext=(6, 5), textcoords="offset points",
                      fontsize=8, color=_SECONDARY)
    axes.xaxis.set_major_formatter(lambda value, _: f"{value / 1000:g}k" if value else "0")
    axes.yaxis.set_major_formatter(lambda value, _: _minus(f"{value:,g}"))
    axes.set_xlabel("Environment steps (one step is one decision)", fontsize=8, color=_SECONDARY)
    axes.set_ylabel(label(metric), fontsize=8, color=_SECONDARY)
    note = (f"Thick line: mean of {len(runs)} runs. Thin lines: each run. " if len(runs) > 1 else "") + \
        ("Dashed: rules on the same held-out seeds." if references else "Evaluated on held-out seeds.")
    axes.set_title(" ", fontsize=8)  # reserves the line that the note is written on
    if title:
        figure.suptitle(title, fontsize=10, color=_INK, x=0.01, ha="left")
    figure.canvas.draw()
    height = axes.title.get_window_extent().y0 / figure.bbox.height
    figure.text(0.01, height, note, fontsize=8, color=_SECONDARY, ha="left", va="bottom")
    return _save(figure, path)


def _direct_labels(figure, axes, end, marks):
    """Write names at the right edge, moved apart where they would overlap."""
    figure.canvas.draw()
    height, gap = axes.get_window_extent().height, 11 * figure.dpi / 72
    placed = []
    for value, text, bold in sorted(marks, key=lambda item: item[0]):
        y = axes.transData.transform((end, value))[1] - axes.get_window_extent().y0
        placed.append([min(max(y, 0), height), text, bold])
    for index in range(1, len(placed)):
        placed[index][0] = max(placed[index][0], placed[index - 1][0] + gap)
    overflow = placed[-1][0] - height
    if overflow > 0:
        placed[-1][0] -= overflow
        for index in range(len(placed) - 2, -1, -1):
            placed[index][0] = min(placed[index][0], placed[index + 1][0] - gap)
    for y, text, bold in placed:
        axes.annotate(text, (1, y / height), xycoords="axes fraction", xytext=(6, 0), textcoords="offset points",
                      va="center", fontsize=8, color=_INK, fontweight="bold" if bold else "normal", annotation_clip=False)
