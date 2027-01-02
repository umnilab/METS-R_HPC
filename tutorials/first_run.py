"""Run Town05 with the low-level client. For the metsr package, start with quickstart.py."""

import os
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from clients.METSRClient import METSRClient
from utils.configuration import read_run_config
from utils.simulation_launch import run_simulation_in_docker
from utils.simulation_setup import prepare_sim_dirs


def main():
    os.chdir(ROOT)
    config = read_run_config("configs/metsr_config/run_cosim_CARLAT5.json")
    config.name = "first_run"
    config.v2x = False  # No Kafka broker needed.
    config.thin_run = True  # Mount the input data read-only.
    config.java_options = "-Xss8M -Xms256M -Xmx2G"
    del config.metsr_port  # Let the launcher choose a free port.
    prepare_sim_dirs(config)
    print("Run directory:", config.sim_dirs[0])

    with run_simulation_in_docker(config):
        client = METSRClient(
            "127.0.0.1", config.ports[0], sim_folder=config.sim_dirs[0],
            config=config, max_connection_wait=90,
        )
        try:
            start = client.query_tick()
            client.tick(10)
            end = client.query_tick()
            print(f"Tick {start} -> {end}")
            if end - start != 10:
                raise RuntimeError("Expected the simulation to advance by ten ticks")
            client.terminate()
        finally:
            client.close()


if __name__ == "__main__":
    main()
