"""Run the Town12 transit dashboard from the repository root."""
from __future__ import annotations

import argparse
import json
import math
from pathlib import Path

from demo.transit_dashboard.server import make_server, serve
from utils.transit import TransitService, mounted_network_path, validate_demand_seed


HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
REFRESH_INTERVAL_SECONDS = 5


def parser():
    result = argparse.ArgumentParser(description=__doc__)
    modes = result.add_mutually_exclusive_group()
    modes.add_argument("--preview", action="store_true", help="Plan only; no Scenic/CARLA/METS-R required")
    modes.add_argument("--attach", action="store_true", help="Connect to an existing METS-R SIM without clearing instances")
    modes.add_argument("--launch", action="store_true", help="Clear existing METS-R instances and launch a fresh one (default)")
    result.add_argument("--config", type=Path, default=HERE / "config.json")
    result.add_argument("--network", type=Path, default=ROOT / "data/CARLA/Town12/facility/road/Town12.net.xml")
    result.add_argument("--plan", type=Path, default=HERE / "scenario.json")
    result.add_argument("--demand", type=Path, help="Load uniform or event demand JSON before running")
    result.add_argument("--demand-seed", type=validate_demand_seed, default=42,
                        help="Seed for fractional demand (default: 42; demand JSON can override it)")
    result.add_argument("--taxi-count", type=int, default=300, help="Initial dashboard taxi fleet size (0-1000; default: 300)")
    result.add_argument("--scenic", type=Path, default=HERE / "town12.scenic")
    result.add_argument("--seed", type=int, default=42)
    result.add_argument("--metsr-host", default="127.0.0.1")
    result.add_argument("--metsr-port", type=int, default=4000)
    result.add_argument("--carla-host", default="127.0.0.1")
    result.add_argument("--carla-port", type=int, default=2000)
    result.add_argument("--camera-mode", choices=("follow", "fixed"), default="follow",
                        help="Overhead RGB camera: follow the selected bus, or keep a fixed route overview")
    result.add_argument("--load-world", action="store_true", help="Explicitly reload Town12 in CARLA")
    result.add_argument("--carla-load-timeout", type=float, default=300,
                        help="Seconds allowed for --load-world (default: 300; ordinary CARLA RPCs use 30)")
    result.add_argument("--waiting-passengers", action="store_true", help="Draw capped waiting queues on sidewalks")
    result.add_argument("--max-passengers", type=int, default=120)
    result.add_argument("--bus-blueprint", default=None, help="CARLA vehicle blueprint; defaults to bus/van if available")
    result.add_argument("--host", default="127.0.0.1", help="Dashboard bind address")
    result.add_argument("--port", type=int, default=8091, help="Dashboard HTTP port")
    return result


def main(argv=None):
    argument_parser = parser()
    arguments = argument_parser.parse_args(argv)
    arguments.launch = not (arguments.preview or arguments.attach)
    if arguments.max_passengers < 0:
        argument_parser.error("--max-passengers must be nonnegative")
    if not 0 <= arguments.taxi_count <= 1000:
        argument_parser.error("--taxi-count must be between 0 and 1000")
    if not math.isfinite(arguments.carla_load_timeout) or arguments.carla_load_timeout <= 0:
        argument_parser.error("--carla-load-timeout must be finite and positive")
    service = client = launches = mirror = driver = server = None
    try:
        # Keep the actual HTTP socket reserved while the simulators initialize.
        # A duplicate dashboard must fail before launching METS-R or touching CARLA.
        try:
            server = make_server(None, host=arguments.host, port=arguments.port)
        except OSError as exc:
            raise RuntimeError(
                f"Cannot bind dashboard http://{arguments.host}:{arguments.port}: {exc}. "
                "Stop the dashboard already using that port, or choose another "
                "HTTP port with --port. No simulator was changed."
            ) from exc

        network_available = arguments.network.is_file()
        if not arguments.preview and not network_available:
            raise FileNotFoundError(f"Town12 SUMO network not found: {arguments.network}")
        # Read inputs before starting either simulator, so missing or malformed
        # JSON does not leave an experiment unnecessarily initialized.
        scenario = json.loads(arguments.plan.read_text(encoding="utf-8")) if network_available else None
        demand = json.loads(arguments.demand.read_text(encoding="utf-8")) if arguments.demand else None

        if not arguments.preview:
            # Fail before launching a simulator if optional renderer dependencies are absent.
            try:
                import scenic  # noqa: F401
                import carla  # noqa: F401
            except ImportError as exc:
                raise RuntimeError("Live mode needs Scenic 3.1 and a CARLA Python package matching the server; use --preview for plan editing") from exc
            from clients.METSRClient import METSRClient
            from utils.configuration import read_run_config
            from utils.simulation_setup import prepare_sim_dirs
            from utils.simulation_launch import clear_all, ensure_launch_port_available, run_simulation_in_docker
            from utils.transit_cosim import connect_town12, ScenicTransitDriver
            config = read_run_config(str(arguments.config))
            if float(config.sim_step_size) != 0.1:
                raise ValueError("Town12 transit config must use sim_step_size=0.1")
            config.num_simulations = 1
            config.random_seeds = [arguments.seed]
            config.metsr_host, config.metsr_port = arguments.metsr_host, [arguments.metsr_port]
            if arguments.launch:
                config.network_file = mounted_network_path(arguments.network, config)
                print("Clearing existing METS-R SIM containers and helper servers before startup.")
                cleanup = clear_all(verbose=True)
                failed = [r["id"] for r in cleanup["docker_containers"] if r["returncode"] != 0]
                if failed:
                    raise RuntimeError(f"Failed to stop METS-R containers: {', '.join(failed)}")
                ensure_launch_port_available(arguments.metsr_host, arguments.metsr_port,
                                             wait_seconds=10, port_option="--metsr-port")
                prepare_sim_dirs(config)
                launches = run_simulation_in_docker(config)
            client = METSRClient(arguments.metsr_host, arguments.metsr_port,
                                 config=config, sim_folder=config.sim_dirs[0] if launches else None,
                                 max_connection_attempts=120, max_connection_wait=120, timeout=30)
            mirror = connect_town12(client, host=arguments.carla_host, port=arguments.carla_port,
                                    refresh_interval_seconds=REFRESH_INTERVAL_SECONDS,
                                    load_world=arguments.load_world,
                                    load_timeout=arguments.carla_load_timeout,
                                    waiting_passengers=arguments.waiting_passengers,
                                    max_passengers=arguments.max_passengers,
                                    bus_blueprint=arguments.bus_blueprint,
                                    camera_mode=arguments.camera_mode)
            driver = ScenicTransitDriver(mirror, arguments.scenic, seed=arguments.seed)
        service = TransitService(client=client, city="Town12", step_size=0.1,
                                 visualizer=driver, network_file=arguments.network,
                                 refresh_interval_seconds=REFRESH_INTERVAL_SECONDS,
                                 fixed_routes=True,
                                 default_taxi_count=arguments.taxi_count, demand_seed=arguments.demand_seed)
        # A fresh checkout may omit the large Town12 map. Preview then uses the
        # shared schematic plan, clearly labelled, without pretending roads exist.
        if scenario is not None:
            service.set_scenario(scenario)
        if demand is not None:
            service.set_demand(demand)
        if driver:
            driver.on_snapshot(service.state())
            print("Use the CARLA visualization tab for the fixed route overview."
                  if arguments.camera_mode == "fixed" else
                  "Use the CARLA visualization tab for the live camera. Select a bus to follow it.")
        serve(service, host=arguments.host, server=server)
        return 0
    except KeyboardInterrupt:
        return 0
    except (RuntimeError, ValueError, OSError) as exc:
        print(f"Town12 transit demo: {exc}")
        return 2
    finally:
        if server:
            server.server_close()
        if service:
            service.close()
        elif driver:
            driver.close()
        elif mirror:
            mirror.close()
        if client:
            client.close()
        if launches:
            launches.cleanup()


if __name__ == "__main__":
    raise SystemExit(main())
