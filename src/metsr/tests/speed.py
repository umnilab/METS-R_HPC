"""Measure speed and memory on this machine.

    python -m metsr.tests.speed session workers training --output speed.json

``session`` compares one simulation with and without its extras. ``workers``
steps 1, 2, 4 and 8 simulators at once. ``training`` runs PPO with and without
an open dashboard. ``prolonged`` resets one session again and again and shows
what grows. Close other programs first. Needs psutil and Docker, or a local JAR
with ``--backend java``. Kafka and the browser are left out when they are
missing.
"""

import argparse
from dataclasses import replace
import gc
import json
import os
from pathlib import Path
import platform
import statistics
import subprocess
import sys
import tempfile
import time

import metsr
from metsr.envs.dispatch import TaxiDispatchEnv
from metsr.tasks import get_task

TRAFFIC = {"trips_per_hour": 900, "vehicles": 20, "taxis": 12, "requests_per_hour": 120}
MIB = 2 ** 20


def python_mib(pid=None):
    """Memory of a Python process, without its children."""
    import psutil
    return psutil.Process(pid).memory_info().rss / MIB


def simulator_mib(handle):
    """Memory of a simulator: its container, or its Java process."""
    if handle.container_id:
        reply = subprocess.run(["docker", "stats", "--no-stream", "--format", "{{.MemUsage}}", handle.container_id], capture_output=True, text=True, check=True)
        number = reply.stdout.split("/")[0].strip()
        return float(number.rstrip("KMGiB")) * (1024 if number.endswith("GiB") else 1)
    import psutil
    parent = psutil.Process(handle.process.pid)
    return sum(item.memory_info().rss for item in [parent, *parent.children(recursive=True)]) / MIB


class Measured(TaxiDispatchEnv):
    """TaxiDispatch-v0 that also reports requests and memory."""

    def usage(self):
        stats = self.session.stats
        return {"rpcs": stats["rpc_count"], "wait_s": stats["socket_wait_time"], "python_mib": python_mib(), "simulator_mib": simulator_mib(self.session.handles[0])}


TASK = replace(get_task("TaxiDispatch-v0"), entry_point=f"{Measured.__module__}:Measured")


def show(row):
    print("  ".join(f"{name} {value:.4g}" if isinstance(value, float) else f"{name} {value}" for name, value in row.items()), flush=True)
    return row


def measure_session(options):
    """Milliseconds per tick on four-zone with 1 s sampling, median of five times 200 ticks after 200 ticks of warm-up."""
    from metsr.tests.browser import Browser, find_browser
    shown, radio, broker = {"record": 1, "dashboard": True}, {"v2x": "builtin"}, {"telemetry": "docker"}
    cases = {"plain": {}, "recording": {"record": 1}, "dashboard, closed": {"dashboard": True}, "dashboard, open": {"dashboard": True},
             "recording and dashboard, open": shown, "radio": radio, "telemetry": broker, "radio and telemetry": {**radio, **broker},
             "everything, dashboard open": {**shown, **radio, **broker}}
    results = []
    for name, extra in cases.items():
        extra, browser = dict(extra), None
        if "telemetry" in extra:
            if options.backend != "docker":
                continue
            extra["telemetry"] = metsr.Telemetry(service="docker", sensor="cv2x")
        if "v2x" in extra:
            extra["v2x"] = metsr.V2X("builtin")
        if name.endswith("open") and not find_browser():
            continue
        with metsr.launch("four-zone", seed=3, backend=options.backend, output_dir=options.folder, traffic=TRAFFIC, **extra) as session:
            try:
                if name.endswith("open"):
                    browser = Browser()
                    page = browser.open(session.dashboard.url + "#run?key=" + next(iter(session.dashboard.monitors)))
                    page.wait_for("document.querySelector('#map-holder iframe')?.contentWindow?.METSRVis?.getPlayback().live")
                session.advance(200)
                spent, before = [], session.stats
                for _ in range(5):
                    started = time.perf_counter()
                    session.advance(200)
                    spent.append((time.perf_counter() - started) / 200 * 1000)
                after = session.stats
                results.append(show({"case": name, "ms_per_tick": statistics.median(spent), "slowest": max(spent), "fastest": min(spent),
                                     "rpcs_per_tick": (after["rpc_count"] - before["rpc_count"]) / 1000,
                                     "python_mib": python_mib(), "simulator_mib": simulator_mib(session.handles[0])}))
            finally:
                if browser:
                    browser.close()
    return results


def measure_workers(options):
    """Random actions on TaxiDispatch-v0. One episode of 120 decisions warms the simulators up, and the next two are measured."""
    import numpy as np
    results = []
    for count in options.workers:
        started = time.perf_counter()
        vector = metsr.make_vec_env(TASK, count, monitor=False, output_dir=options.folder, launch_options={"backend": options.backend})
        try:
            space = vector.action_space
            space.seed(0)
            vector.reset()
            start_s = time.perf_counter() - started

            def play(decisions):
                started = time.perf_counter()
                for _ in range(decisions):
                    infos = vector.step(np.stack([space.sample() for _ in range(count)]))[-1]
                return time.perf_counter() - started, infos
            play(120)
            before = vector.env_method("usage")
            spent, infos = play(240)
            after = vector.env_method("usage")
            steps = 240 * count
            results.append(show({"workers": count, "start_s": start_s, "wall_s": spent, "steps_per_s": steps / spent, "simulated_s_per_s": steps * infos[0]["interval_s"] / spent,
                                 "rpcs_per_step": sum(b["rpcs"] - a["rpcs"] for a, b in zip(before, after)) / steps,
                                 "python_mib_per_worker": statistics.mean(item["python_mib"] for item in after),
                                 "simulator_mib_per_worker": statistics.mean(item["simulator_mib"] for item in after)}))
        finally:
            vector.close()
    return results


def measure_training(options):
    """PPO on TaxiDispatch-v0, four updates of 240 steps per worker, without and with an open page that shows the map of a worker."""
    from metsr.tests.browser import Browser, find_browser
    from metsr.tests.test_training import rows
    from stable_baselines3.common.callbacks import BaseCallback
    results = []
    for count in [number for number in options.workers if number <= 4]:
        for shown in (False, True):
            if shown and not find_browser():
                continue
            dashboard, story = metsr.Dashboard(output_dir=options.folder) if shown else None, {}

            class Visitor(BaseCallback):
                def _on_step(self):
                    if shown and "browser" not in story:
                        story["browser"] = Browser()
                        page = story["browser"].open(dashboard.url + "#run?key=" + next(iter(dashboard.monitors)))
                        page.wait_for("document.querySelectorAll('#worker-list tbody tr').length > 0")
                        page.click("#worker-list tbody tr:nth-child(1) button")
                    return True
            try:
                run_dir = metsr.training.train("TaxiDispatch-v0", total_steps=960 * count, n_envs=count, dashboard=dashboard, callbacks=[Visitor()], output_dir=options.folder,
                                               launch_options={"backend": options.backend}, model_options={"n_steps": 240, "batch_size": 240})
            finally:
                if "browser" in story:
                    story["browser"].close()
                if dashboard:
                    dashboard.close()
            table = rows(run_dir / "training.csv")
            first, last = table[0], table[-1]  # The first update includes the warm-up and the opening of the page.
            spent = float(last["wall_s"]) - float(first["wall_s"])
            steps = int(last["environment_steps"]) - int(first["environment_steps"])
            results.append(show({"workers": count, "dashboard": "open" if shown else "none", "wall_s": spent, "steps_per_s": steps / spent,
                                 "simulated_s_per_s": (float(last["simulated_s"]) - float(first["simulated_s"])) / spent, "learner_mib": python_mib()}))
    return results


def measure_prolonged(options):
    """One session with recording, radio and an open page, through many resets. Only the files may grow."""
    import psutil
    from metsr.tests.browser import Browser, find_browser
    this, results = psutil.Process(), []
    count_handles = this.num_handles if os.name == "nt" else this.num_fds
    with metsr.launch("four-zone", seed=3, backend=options.backend, output_dir=options.folder, traffic=TRAFFIC, record=1, v2x="builtin", dashboard=True) as session:
        browser = Browser() if find_browser() else None
        try:
            if browser:
                page = browser.open(session.dashboard.url + "#run?key=" + next(iter(session.dashboard.monitors)))
                page.wait_for("document.querySelector('#map-holder iframe')?.contentWindow?.METSRVis?.getPlayback().live")
            for episode in range(options.episodes):
                if episode:
                    session.reset()
                started = time.perf_counter()
                session.advance_seconds(options.seconds)
                spent = time.perf_counter() - started
                gc.collect()
                files = [path.stat().st_size for path in session.run_dir.rglob("*") if path.is_file()]
                sampled = [row["time_s"] for row in session.recorder.rows if row["epoch"] == episode]
                results.append(show({
                    "episode": episode, "ms_per_tick": spent / session.current_tick * 1000, "drift_ticks": session.current_tick - round(options.seconds / session.step_size),
                    "wrong_samples": sum(time_s != index for index, time_s in enumerate(sampled)) + abs(options.seconds + 1 - len(sampled)),
                    "python_mib": python_mib(), "simulator_mib": simulator_mib(session.handles[0]), "handles": count_handles(), "threads": this.num_threads(),
                    "page_mib": page.evaluate("performance.memory.usedJSHeapSize") / MIB if browser else None, "files": len(files), "output_mib": sum(files) / MIB}))
        finally:
            if browser:
                browser.close()
    run = metsr.load_run(session.run_dir)
    show({"complete": run.complete, "problems": run.problems(), "samples": len(run.metrics)})
    return results


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("parts", nargs="+", choices=("session", "workers", "training", "prolonged"))
    parser.add_argument("--backend", default="docker", choices=("docker", "java"))
    parser.add_argument("--workers", type=int, nargs="+", default=[1, 2, 4, 8])
    parser.add_argument("--episodes", type=int, default=12, help="for prolonged")
    parser.add_argument("--seconds", type=int, default=900, help="simulated length of an episode, for prolonged")
    parser.add_argument("--output", help="JSON file for the results")
    options = parser.parse_args()
    report = {"machine": {"system": platform.platform(), "processor": platform.processor(), "logical_cpus": os.cpu_count(), "python": sys.version.split()[0],
                          "metsr": metsr.__version__, "backend": options.backend}, "time": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}
    with tempfile.TemporaryDirectory(prefix="metsr-speed-", ignore_cleanup_errors=True) as options.folder:
        for part in options.parts:
            print(part)
            report[part] = {"session": measure_session, "workers": measure_workers, "training": measure_training,
                            "prolonged": measure_prolonged}[part](options)
    if options.output:
        Path(options.output).write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
