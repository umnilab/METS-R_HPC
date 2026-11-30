"""Run from the repository root: python -m demo.transit_dashboard."""
import argparse
import json
import os
from pathlib import Path

from demo.transit_dashboard.server import make_server, serve
from demo.transit_dashboard.default_plan import load_first_route
from utils.configuration import read_run_config
from utils.simulation_launch import ensure_launch_port_available
from utils.transit import TransitService, mounted_network_path, validate_demand_seed

ROOT = Path(__file__).resolve().parents[2]


def main():
    parser = argparse.ArgumentParser(description="Plan Birmingham transit service and measure it in METS-R SIM")
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--preview", action="store_true", help="Plan and preview demand without service simulation")
    modes.add_argument("--attach", action="store_true", help="Connect to a fresh SIM using the supplied demo config")
    modes.add_argument("--launch", action="store_true", help="Clear existing METS-R instances and launch a fresh one (default)")
    parser.add_argument("--config", default=str(Path(__file__).with_name("config.json")))
    parser.add_argument("--host", default="localhost", help="METS-R websocket host")
    parser.add_argument("--sim-port", type=int, default=4000)
    parser.add_argument("--port", type=int, default=8090, help="Local dashboard HTTP port")
    parser.add_argument("--network-file", help="Override SUMO network path; must match attached SIM")
    parser.add_argument("--scenario", help="Load a saved stops/lines JSON before applying it")
    parser.add_argument("--demand", help="Load a demand JSON before running")
    parser.add_argument("--demand-seed", type=validate_demand_seed, default=42,
                        help="Seed for fractional demand (default: 42; demand JSON can override it)")
    args = parser.parse_args()
    args.launch = not (args.preview or args.attach)
    os.chdir(ROOT)
    handles, client, service, server = None, None, None, None
    try:
        # Hold the actual listening socket throughout startup, avoiding a race
        # between checking a port and binding it after simulator initialization.
        # In particular, a duplicate launch must not clear the running SIM.
        try:
            server = make_server(None, port=args.port)
        except OSError as exc:
            parser.error(
                f"Cannot bind dashboard http://127.0.0.1:{args.port}: {exc}. "
                "Stop the dashboard already using that port, or choose another "
                "HTTP port with --port. No simulator was changed."
            )
        config = read_run_config(args.config)
        if args.network_file:
            config.network_file = args.network_file
        network = Path(config.network_file)
        if not args.preview:
            if not network.is_file():
                parser.error(f"Birmingham SUMO network is unavailable: {network}. Supply --network-file or install the ignored Birmingham data.")
            if args.launch:
                from utils.simulation_launch import clear_all
                try:
                    print("Clearing existing METS-R SIM containers and helper servers before startup.")
                    cleanup = clear_all(verbose=True)
                    failed = [r["id"] for r in cleanup["docker_containers"] if r["returncode"] != 0]
                    if failed:
                        raise RuntimeError(f"Failed to stop METS-R containers: {', '.join(failed)}")
                    ensure_launch_port_available(args.host, args.sim_port, wait_seconds=10)
                except RuntimeError as exc:
                    parser.error(str(exc))
            from clients.METSRClient import METSRClient
            if args.launch:
                from utils.simulation_setup import prepare_sim_dirs
                from utils.simulation_launch import run_simulation_in_docker
                config.network_file = mounted_network_path(network, config)
                config.metsr_port = [args.sim_port]
                prepare_sim_dirs(config)
                handles = run_simulation_in_docker(config)
            client = METSRClient(args.host, args.sim_port, config=config,
                                 sim_folder=config.sim_dirs[0] if handles else None,
                                 max_connection_attempts=120, max_connection_wait=120)
        service = TransitService(client=client, city="Birmingham", step_size=config.sim_step_size,
                                 network_file=network, default_taxi_count=300, demand_seed=args.demand_seed)
        if args.scenario:
            service.set_scenario(json.loads(Path(args.scenario).read_text(encoding="utf-8")))
        else:
            scenario = load_first_route(network, service.road_index)
            if scenario is not None:
                service.set_scenario(scenario)
            else:
                print("Birmingham reference route does not match this network; using a generic starter plan.")
        if args.demand:
            service.set_demand(json.loads(Path(args.demand).read_text(encoding="utf-8")))
        serve(service, server=server)
    finally:
        if server:
            server.server_close()
        if service:
            service.close()
        if client:
            client.close()
        if handles:
            handles.cleanup()


if __name__ == "__main__":
    main()
