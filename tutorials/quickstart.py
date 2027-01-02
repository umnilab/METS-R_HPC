"""Record one minute of traffic and reopen the result. Run with the core metsr package and Docker."""

import metsr


def main():
    # The four-zone network starts empty. Add vehicles and repeatable demand.
    with metsr.launch(
        "four-zone", seed=7, record=1, traffic={"vehicles": 10, "trips_per_hour": 600}
    ) as sim:
        sim.advance_seconds(60)
        totals = sim.totals()
        print(f"At {sim.time:g} s, {totals['vehicles']} vehicles are on the road.")
        run_dir = sim.run_dir

    # The simulator has stopped. These calls work entirely from the recording.
    run = metsr.load_run(run_dir)
    print(f"Run status: {run.status}")
    print(f"Report: {metsr.save_report(run, run_dir / 'report.html')}")
    print(f'To replay, run: metsr replay "{run_dir}"')


if __name__ == "__main__":
    main()
