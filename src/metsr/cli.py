"""The ``metsr`` command."""

import argparse
from contextlib import contextmanager
import json
from pathlib import Path
import sys

from ._version import __version__
from .errors import MetsrError


def _print_table(rows, columns):
    if not rows:
        print("Nothing to list")
        return
    cells = [list(columns)] + [["" if row.get(name) is None else ", ".join(map(str, row[name]))
                                if isinstance(row[name], (list, tuple)) else str(row[name]) for name in columns]
                               for row in rows]
    widths = [max(len(row[index]) for row in cells) for index in range(len(columns) - 1)]
    for row in cells:
        print("  ".join(cell.ljust(width) for cell, width in zip(row, widths)) + "  " + row[-1])


# Listings and checks
# -------------------

def _check(options):
    from .installation import check_installation
    report = check_installation(probe=options.probe)
    print(json.dumps(report, indent=2) if options.json else report)


def _list(options):
    if options.kind == "scenarios":
        from .scenarios import list_scenarios
        rows = [{"name": item.name, "ready": "yes" if not item.missing() else "needs data", "features": item.features,
                 "description": item.description} for item in list_scenarios()]
        columns = ("name", "ready", "features", "description")
    elif options.kind == "tasks":
        from .tasks import list_tasks
        rows, columns = [item.describe() for item in list_tasks()], ("id", "scenarios", "policies", "description")
    elif options.kind == "policies":
        from .policies import list_policies
        rows = [{"name": item.name, "tasks": item.tasks or ["any"], "description": item.description}
                for item in list_policies()]
        columns = ("name", "tasks", "description")
    elif options.kind == "maps":
        from .maps import list_maps
        rows = [{"name": item.name, "version": item.version, "road network": "yes" if item.network else "display only"}
                for item in list_maps()]
        columns = ("name", "version", "road network")
    else:
        from .datasets import list_available
        rows = [{**item, "ready": "yes" if item["installed"] else "no", "size": f"{item['bytes'] / 1e6:.1f} MB"}
                for item in list_available()]
        columns = ("name", "ready", "version", "installed_version", "size", "license", "description")
    if options.json:
        print(json.dumps(rows, indent=2, default=str))
    else:
        _print_table(rows, columns)


# Data and maps
# -------------

def _datasets(options):
    from . import datasets
    if options.action == "download":
        entry = next((row for row in datasets.list_available() if row["name"] == options.name), None)
        size, seen = entry["bytes"] / 1e6 if entry else 0, [0, -1]

        def progress(count):
            seen[0] += count
            if int(seen[0] / 1e6 / size * 10) > seen[1]:
                seen[1] = int(seen[0] / 1e6 / size * 10)
                print(f"  {seen[0] / 1e6:.0f} of {size:.0f} MB", flush=True)
        folder = datasets.download(options.name, force=options.force, progress=progress)
        print(f"{options.name} is ready in {folder}")
    elif options.action == "register":
        print(datasets.register(options.name, options.folder, version=options.data_version, license=options.license,
                                attribution=options.attribution, replace=options.replace))
    elif options.action == "verify":
        problems = datasets.verify(options.name)
        print("\n".join(problems) if problems else f"{options.name} is complete")
        return 1 if problems else 0
    elif options.action == "remove":
        datasets.remove(options.name)
        print(f"Removed {options.name}")
    return 0


@contextmanager
def _some_map(options):
    """Use a registered map, or a file that stays where it is."""
    from . import maps
    if Path(options.map).exists():
        with maps.opened_map(options.map, network=options.network, id_field=options.id_field) as item:
            yield item
    else:
        yield maps.get_map(options.map)


def _maps(options):
    from . import maps
    if options.action == "import":
        item = maps.import_map(options.file, name=options.name, version=options.map_version, network=options.network, id_field=options.id_field,
                               center=options.center, zoom=options.zoom, origin=options.origin, replace=options.replace)
        print(f"Registered {item.name} version {item.version}")
        _map_report(item.validate())
    elif options.action == "export":
        print(maps.get_map(options.map).export(options.to or f"{options.map}.zip"))
    elif options.action == "preview":
        with _some_map(options) as item:
            print(item.preview(options.to or f"{item.name}-preview.html"))
    elif options.action == "check":
        with _some_map(options) as item:
            return 0 if _map_report(item.validate()) else 1
    elif options.action == "remove":
        maps.remove_map(options.map)
        print(f"Removed {options.map}")
    return 0


def _map_report(report):
    state = "ready to run traffic" if report["launchable"] else "display only, without a road network" if report["valid"] else "not usable"
    print(f"{report['name']} is {state}")
    if report["alignment"]:
        print(f"  {report['alignment']['matched']} roads match their SUMO edges, "
              f"{report['alignment']['median_distance_m']} m apart at the median")
    for kind in ("errors", "warnings"):
        for text in report[kind]:
            print(f"  {kind[:-1].capitalize()}: {text}")
    return report["valid"]


# Simulations
# -----------

def _overrides(pairs):
    """Read NAME=VALUE pairs. ``traffic.vehicles=20`` sets one entry of a mapping, without quotes that a shell may drop."""
    values = {}
    for pair in pairs or ():
        name, separator, text = pair.partition("=")
        if not separator:
            raise MetsrError(f"Settings look like name=value, got {pair!r}")
        try:
            value = json.loads(text)
        except json.JSONDecodeError:
            value = text
        name, _, entry = name.partition(".")
        if entry:
            mapping = values.get(name)
            value = {**(mapping if isinstance(mapping, dict) else {}), entry: value}
        values[name] = value
    return values


def _environment(options):
    """Return the settings of a task's environment, with the way to run its simulators."""
    settings = _overrides(options.set)
    return {**settings, "launch_options": {"backend": options.backend, **settings.get("launch_options", {})}}


def _serve(dashboard, page, options):
    """Keep a page open until Ctrl+C."""
    print(f"Open {page}\nPress Ctrl+C to stop.", flush=True)
    if not options.no_browser:
        import webbrowser
        webbrowser.open(page)
    dashboard.serve_forever()
    return 0


def _run(options):
    from .experiments import Experiment
    telemetry = options.telemetry and ({"service": "docker"} if options.telemetry == "docker" else {"servers": options.telemetry})
    experiment = Experiment.load(options.config, settings=_overrides(options.set), seed=options.seed, horizon_s=options.seconds,
                                 record_s=options.record, task=options.task, policy=options.policy,
                                 v2x={"backend": options.v2x} if options.v2x else None, telemetry=telemetry or None)
    if options.no_record:
        experiment.record_s = None
    experiment.resolve()
    if options.save:
        print(experiment.save(options.save))
        return 0
    if options.dashboard:
        from .dashboard import Dashboard
        dashboard = Dashboard(output_dir=options.output)
        monitor = dashboard.launch(experiment, backend=options.backend)
        return _serve(dashboard, f"{dashboard.url}#run?key={monitor.key}", options)
    print(f"Running {options.config} for {experiment.horizon_s:g} simulated seconds with seed {experiment.seed}", flush=True)
    result = experiment.run(backend=options.backend, output_dir=options.output)
    from .reports import METRICS
    for name, value in result["totals"].items():
        if value is not None:
            label, unit = METRICS.get(name, (name, ""))
            print(f"  {label}: {value:g} {unit}")
    if result["episode"]:
        print(f"  Reward: {result['episode'].reward:g}")
    print(result["run_dir"])
    return 0


def _dashboard(options):
    from .dashboard import Dashboard
    dashboard = Dashboard(host=options.host, port=options.port, output_dir=options.output)
    return _serve(dashboard, dashboard.url, options)


def _replay(options):
    from .dashboard import compare, replay
    dashboard = replay(options.runs[0], port=options.port) if len(options.runs) == 1 else compare(options.runs, port=options.port)
    return _serve(dashboard, dashboard.page, options)


def _report(options):
    from .reports import save_report
    single = Path(options.runs[0]) if len(options.runs) == 1 else None
    print(save_report(options.runs, options.to or (single / "report.html" if single and single.is_dir() else "report.html")))
    return 0


# Policies
# --------

def _evaluate(options):
    from .evaluation import benchmark, console_progress
    seeds = options.seeds if options.first_seed is None else range(options.first_seed, options.first_seed + options.seeds)
    results = benchmark(options.policies, options.task, options.scenario, seeds=seeds, workers=options.workers,
                        progress=console_progress, **_environment(options))
    print(f"\n{results}")
    if options.csv:
        print(results.to_csv(options.csv))
    if options.plot:
        results.plot(options.plot)
        print(options.plot)
    return 1 if results.failures else 0


def _train(options):
    from .training import train
    run_dir = train(options.task, options.scenario, total_steps=options.steps, n_envs=options.workers,
                    seed=options.seed, evaluate_every=options.evaluate_every, output_dir=options.output,
                    resume=options.resume, dashboard=options.dashboard or None, **_environment(options))
    print(f"Policy: {run_dir / 'final.zip'}")
    return 0


def parser():
    """Build the argument parser."""
    main_parser = argparse.ArgumentParser(prog="metsr", description="METS-R traffic simulation")
    main_parser.add_argument("--version", action="version", version=f"metsr {__version__}")
    commands = main_parser.add_subparsers(dest="command", required=True, metavar="command")

    def add(name, function, text):
        item = commands.add_parser(name, help=text, description=text)
        item.set_defaults(function=function)
        return item

    item = add("check", _check, "Show which features this installation can use")
    item.add_argument("--probe", action="store_true", help="also ask the Docker daemon")
    item.add_argument("--json", action="store_true")

    item = add("list", _list, "List scenarios, tasks, policies, maps or datasets")
    item.add_argument("kind", choices=("scenarios", "tasks", "policies", "maps", "datasets"))
    item.add_argument("--json", action="store_true")

    def actions(name, function, text):
        parts = add(name, function, text).add_subparsers(dest="action", required=True, metavar="action")
        return lambda action, about: parts.add_parser(action, help=about, description=about)

    data = actions("datasets", _datasets, "Download, check and register map and demand data")
    item = data("download", "Download a published dataset and check it")
    item.add_argument("name")
    item.add_argument("--force", action="store_true", help="download again even if the files are complete")
    item = data("register", "Copy your own data folder, laid out like the repository's data folder")
    item.add_argument("name")
    item.add_argument("folder")
    item.add_argument("--data-version", default="1", metavar="VERSION")
    item.add_argument("--license")
    item.add_argument("--attribution")
    item.add_argument("--replace", action="store_true")
    data("verify", "Compare an installed dataset with its checksums").add_argument("name")
    data("remove", "Delete an installed dataset").add_argument("name")

    data = actions("maps", _maps, "Import, export, check and preview maps")
    item = data("import", "Register a map from a package, a GeoJSON file or a SUMO network")
    item.add_argument("file", help=".zip package, package folder, .geojson or .net.xml")
    item.add_argument("--name", help="name of the map (default: from the file)")
    item.add_argument("--map-version", metavar="VERSION")
    item.add_argument("--center", nargs=2, type=float, metavar=("LON", "LAT"), help="opening view (default: the whole map)")
    item.add_argument("--zoom", type=float)
    item.add_argument("--origin", nargs=2, type=float, metavar=("X", "Y"), help="initial_x and initial_y of recordings")
    item.add_argument("--replace", action="store_true", help="replace a map with the same name and version")
    files = [item]
    for action, about in (("check", "Report errors, and how the roads line up with the SUMO network"),
                          ("preview", "Write a page that shows the roads and the SUMO network")):
        item = data(action, about)
        item.add_argument("map", help="name of a map, or a file")
        files.append(item)
    item.add_argument("--to", metavar="FILE")
    for item in files:
        item.add_argument("--network", help="SUMO .net.xml file that belongs to a GeoJSON file")
        item.add_argument("--id-field", help="GeoJSON property with the road ID (default: id)")
    item = data("export", "Write a package for another machine")
    item.add_argument("map")
    item.add_argument("--to", metavar="FILE")
    data("remove", "Delete every version of a registered map").add_argument("map")

    item = add("run", _run, "Run a scenario, a map or an exported experiment and record it")
    item.add_argument("config", help="scenario, map name or JSON file")
    item.add_argument("--seconds", type=float, help="simulated seconds (default: from the file, or 600)")
    item.add_argument("--seed", type=int)
    item.add_argument("--record", type=float, metavar="SECONDS", help="sampling interval (default: 1)")
    item.add_argument("--no-record", action="store_true")
    item.add_argument("--task", help="let a policy control this task")
    item.add_argument("--policy", help="policy name or checkpoint file (default: random)")
    item.add_argument("--v2x", metavar="BACKEND", help="radio: builtin, abstract, veins, sim5g_pc5 or sim5g_uu")
    item.add_argument("--telemetry", metavar="BROKER", help="Kafka address, or docker for a private broker")
    item.add_argument("--dashboard", action="store_true", help="watch and control the run in a browser")
    item.add_argument("--save", metavar="FILE", help="write the experiment to a JSON file instead of running it")

    item = add("dashboard", _dashboard, "Configure, start and watch experiments in a browser")
    item.add_argument("--host", default="127.0.0.1", help="address to listen on (default: this machine only)")

    item = add("replay", _replay, "Open a recorded run, or compare several")
    item.add_argument("runs", nargs="+", metavar="run", help="run directory or bundle")
    for name in ("dashboard", "replay"):
        commands.choices[name].add_argument("--port", type=int, default=0, help="default: any free port")
    for name in ("run", "dashboard", "replay"):
        commands.choices[name].add_argument("--no-browser", action="store_true", help="only print the address")

    item = add("report", _report, "Write a report for one or more recorded runs")
    item.add_argument("runs", nargs="+", metavar="run")
    item.add_argument("--to", metavar="FILE", help=".html, .csv or .zip (default: report.html in the run directory)")

    item = add("evaluate", _evaluate, "Compare policies on equal seeds")
    item.add_argument("task")
    item.add_argument("policies", nargs="+", help="policy names or checkpoint files")
    item.add_argument("--seeds", type=int, default=10, help="number of seeds")
    item.add_argument("--first-seed", type=int)
    item.add_argument("--workers", type=int, default=1, help="simulators to run at once")
    item.add_argument("--csv", help="write one row per episode")
    item.add_argument("--plot", help="write a figure")

    item = add("train", _train, "Train a PPO policy")
    item.add_argument("task")
    item.add_argument("--steps", type=int, required=True, help="environment steps")
    item.add_argument("--workers", type=int, default=4, help="simulators to run at once")
    item.add_argument("--seed", type=int, default=0)
    item.add_argument("--evaluate-every", type=int, help="environment steps between evaluations")
    item.add_argument("--resume", help="checkpoint to continue from")
    item.add_argument("--dashboard", action="store_true", help="watch the training in a browser")

    for name in ("evaluate", "train"):
        commands.choices[name].add_argument("--scenario")
    for name in ("run", "evaluate", "train"):
        commands.choices[name].add_argument("--set", action="append", metavar="NAME=VALUE", help="change a setting, such as num_taxis=5 or traffic.vehicles=20")
        commands.choices[name].add_argument("--backend", default="docker", choices=("docker", "java", "apptainer"), help="how to run the simulator")
    for name in ("run", "dashboard", "train"):
        commands.choices[name].add_argument("--output", default=None, help="folder for run directories (default: output)")
    return main_parser


def main(arguments=None):
    """Run one command. Returns the exit code."""
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(errors="replace")  # An old console may lack a character such as "±".
    options = parser().parse_args(arguments)
    if getattr(options, "output", "") is None:
        options.output = "output"
    try:
        return options.function(options) or 0
    except KeyboardInterrupt:
        print("Interrupted", file=sys.stderr)
        return 130
    except MetsrError as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
