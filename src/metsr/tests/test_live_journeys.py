"""The journeys that a release has to pass, taken as a user takes them. See :mod:`metsr.tests.live`.

    METSR_LIVE_TESTS=1 python -m unittest metsr.tests.test_live_journeys

``CoreTest`` and ``InterruptionTest`` need nothing beyond the core package. The others skip without
their extras or a browser. Two journeys are elsewhere: maps in :mod:`metsr.tests.test_live_dashboard`
and CARLA in :mod:`metsr.tests.test_live_carla`.
"""

from concurrent.futures import ThreadPoolExecutor
import csv
from dataclasses import replace
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time
import unittest
import zipfile

import metsr
from metsr.tests.live import BACKEND, LiveCase, end_tree, running, simulators_in
from metsr.tests.test_live_dashboard import FRAME, TRAFFIC, LivePageCase

READY = {name: value["ready"] for name, value in metsr.check_installation()["features"].items()}
OWNER = """
import sys, metsr
with metsr.launch("four-zone", seed=1, backend=sys.argv[1], output_dir=sys.argv[2]) as session:
    session.client.ws.close()  # The server takes one client at a time.
    print("READY", session.client.port, session.handles[0].identifier, flush=True)
    sys.stdin.readline()
"""


class CoreTest(LiveCase):
    def test_launch_query_and_attach_to_the_server_of_another_program(self):
        with self.launch("town05", seed=42) as session:
            container, roads, first = session.handles[0].identifier, session.query_road()["roadIds"], session.current_tick
            session.generate_trip_between_roads([1], roads[:1], roads[-1:])
            session.tick(10)
            self.assertEqual(session.current_tick - first, 10)
            self.assertEqual(session.query_vehicle([1], private_veh=True)["data"][0]["vehicleId"], 1)
        self.assertFalse(running(container))
        owner = subprocess.Popen([sys.executable, "-c", OWNER, BACKEND, self.folder], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
        try:
            port, container = next(line for line in owner.stdout if line.startswith("READY")).split()[1:]
            for tick in (0, 10):
                with metsr.connect(port=int(port)) as attached:
                    self.assertEqual((attached.current_tick, attached.owns_server), (tick, False))
                    attached.tick(10)
            self.assertTrue(running(container), "an attached session must leave the simulator running")
        finally:
            owner.communicate("\n", timeout=60)
        self.assertFalse(running(container))


VICTIM = """
import signal, sys, metsr
if hasattr(signal, "SIGBREAK"):  # A test cannot send Ctrl+C to one process on Windows, but Ctrl+Break.
    signal.signal(signal.SIGBREAK, lambda *_: signal.raise_signal(signal.SIGINT))
moment, backend, folder = sys.argv[1:]
print("NOW" if moment == "start" else "", flush=True)
if moment == "train":
    from metsr.training import train
    from stable_baselines3.common.callbacks import BaseCallback
    class Report(BaseCallback):
        def _on_step(self):
            print("NOW", flush=True)
            return True
    train("TaxiDispatch-v0", total_steps=100_000, n_envs=2, evaluation_seeds=1, evaluation_workers=1, callbacks=[Report()],
          output_dir=folder, launch_options={"backend": backend})
with metsr.launch("four-zone", seed=1, backend=backend, output_dir=folder, record=1, traffic={"vehicles": 20, "trips_per_hour": 900}) as session:
    session.advance_seconds(60)
    while moment == "run":
        session.advance_seconds(10)
        print("NOW", flush=True)
run = metsr.load_run(session.run_dir)
while True:
    metsr.save_report(run, folder + "/report.zip")
    print("NOW", flush=True)
"""


class InterruptionTest(LiveCase):
    """Ctrl+C, or the end of the process without a warning, while a run starts, while it runs, while a report is saved and while a policy learns.

    ``tree`` ends all child processes as well. Restarting a notebook in VS Code does that.
    """

    def interrupt(self, moment, how):
        folder = Path(self.folder) / f"{moment}-{how}"
        folder.mkdir()
        group = {"creationflags": subprocess.CREATE_NEW_PROCESS_GROUP} if os.name == "nt" else {"start_new_session": True}
        with open(folder / "errors.txt", "w", encoding="utf-8") as errors:
            victim = subprocess.Popen([sys.executable, "-c", VICTIM, moment, BACKEND, str(folder)], stdout=subprocess.PIPE, stderr=errors, text=True, **group)
        try:
            next(line for line in victim.stdout if line.startswith("NOW"))
            if moment == "start":  # The container is there, and the simulator inside is not ready yet.
                deadline = time.monotonic() + 60
                while not simulators_in(folder) and time.monotonic() < deadline:
                    time.sleep(0.02)
                self.assertTrue(simulators_in(folder))
            else:
                time.sleep(0.33)  # Somewhere within the next round of the loop.
            if how == "killed":
                victim.kill()
            elif how == "tree":
                end_tree(victim.pid)
            else:
                victim.send_signal(signal.CTRL_BREAK_EVENT if os.name == "nt" else signal.SIGINT)
            victim.communicate(timeout=60)
        finally:
            victim.kill()
            victim.wait()
        deadline = time.monotonic() + 30
        while simulators_in(folder) and time.monotonic() < deadline:
            time.sleep(0.2)
        return folder, victim.returncode, simulators_in(folder)

    def test_nothing_keeps_running_and_the_files_can_be_read(self):
        cases = [(moment, how) for moment in ("start", "run", "save") for how in ("keyboard", "killed")] + [("run", "tree")]
        with ThreadPoolExecutor(7) as pool:
            for (moment, how), (folder, code, left) in zip(cases, pool.map(lambda case: self.interrupt(*case), cases)):
                with self.subTest(moment=moment, how=how):
                    self.assertEqual(left, [], "a simulator goes on without its program")
                    self.assertNotEqual(code, 0)
                    runs = metsr.list_runs(folder)
                    self.assertEqual(len(runs), 1)
                    run = metsr.load_run(runs[0]["path"])
                    if moment == "save":
                        self.assertTrue(run.complete, run.problems())
                        with zipfile.ZipFile(folder / "report.zip") as bundle:
                            self.assertIsNone(bundle.testzip(), "the last complete report has to survive")
                        self.assertEqual(metsr.load_run(folder / "report.zip").metrics, run.metrics)
                    else:
                        self.assertFalse(run.complete)
                        self.assertRegex(run.problems()[0], "interrupted: Interrupted from the keyboard" if how == "keyboard" else "was never closed")
                    if moment == "run":
                        self.assertGreaterEqual(len(run.metrics), 60)
                        self.assertEqual([row["time_s"] for row in run.metrics], [float(index) for index in range(len(run.metrics))])
                        if how != "tree" or BACKEND == "docker":  # Otherwise the simulator died with the tree and could not store its last part.
                            self.assertGreater(len(run.trajectory()["chunks"]), 0)

    @unittest.skipUnless(READY["sb3"], 'needs python -m pip install "metsr[sb3]"')
    def test_training_takes_its_workers_along(self):
        states = {"keyboard": ["interrupted"], "killed": ["running"], "tree": ["running"]}
        if os.name == "nt":
            states["keyboard"].append("failed")  # Ctrl+Break also ends the workers, and the parent can notice that first.
        with ThreadPoolExecutor(3) as pool:
            for how, (folder, code, left) in zip(states, pool.map(lambda how: self.interrupt("train", how), states)):
                with self.subTest(how=how):
                    self.assertEqual(left, [], "a worker goes on without its training")
                    self.assertNotEqual(code, 0)
                    self.assertIn(json.loads(next(folder.glob("train_*/run.json")).read_text(encoding="utf-8"))["status"], states[how])


@unittest.skipUnless(READY["kafka"], 'needs python -m pip install "metsr[kafka]"')
class MessageTest(LivePageCase):
    def test_a_message_from_the_page_its_trace_and_its_replay(self):
        """Radio and Kafka run together. Two vehicles exchange messages by hand, and the replay shows the same totals."""
        with metsr.Dashboard(output_dir=self.folder / "messages") as dashboard:
            page = self.tab(dashboard.url + "#new")
            page.wait_for("typeof catalog === 'object' && catalog !== null")
            fields = {"config": "four-zone", "seed": 5, "horizon_s": 90, "record_s": 1, "backend": BACKEND, "v2x_backend": "builtin", "telemetry_broker": "docker", **TRAFFIC}
            for name, value in fields.items():
                page.fill(f"#experiment [name={name}]", value)
            page.click("#experiment button[type=submit]")
            page.wait_for("page.run?.run_id || page.run?.error || !document.querySelector('#form-error').hidden", timeout=90)
            self.assertTrue(page.evaluate("page.run?.run_id"), page.evaluate("[page.run?.error, document.querySelector('#form-error').textContent]"))
            page.wait_for("page.run.radio?.vehicles?.length >= 2 && page.run.tick > 50", timeout=30)
            page.click("[data-action=pause]")
            page.wait_for("document.querySelector('#run-state').textContent.includes('Paused')")
            page.wait_for("page.run.radio.vehicles.length >= 2")
            pair = page.evaluate("""(vehicles => { let best = null; for (const a of vehicles) for (const b of vehicles) { const gap = Math.hypot(a.x - b.x, a.y - b.y);
                if (a !== b && (!best || gap < best.gap)) best = {gap, names: [a.address, b.address]}; } return best; })(page.run.radio.vehicles)""")
            self.assertLess(pair["gap"], 300)
            shown = []
            for sender, receiver, text in ((*pair["names"], "ice ahead"), (*pair["names"][::-1], "thank you")):
                page.fill(".radio-send [name=sender]", sender)
                page.fill(".radio-send [name=receiver]", receiver)
                page.fill(".radio-send [name=text]", text)
                page.click(".radio-send button")
                page.wait_for("!document.querySelector('.radio-send').dataset.busy")
                page.fill("#step-ticks", 5)
                page.click("[data-action=step]")
                shown.append(page.wait_for(f"page.run.radio.packets.find(packet => packet.payload.application?.text === {json.dumps(text)} && packet.status === 'received')"))
            self.picture(page, "message")
            page.click("[data-action=resume]")
            page.wait_for("document.querySelector('#run-state').textContent.includes('Completed')", timeout=60)
            totals = page.evaluate("page.run.radio")
            run = metsr.load_run(page.evaluate("page.run.run_dir"))
            self.assertEqual(page.problems, [])
        trace = metsr.v2x.read_trace(run.path / "radio" / "trace.jsonl")
        by_hand = [packet for packet in trace["packets"] if packet["manual"]]
        self.assertEqual([(packet["sender"], packet["receiver"], packet["payload"]["application"]["text"]) for packet in by_hand],
                         [(*pair["names"], "ice ahead"), (*pair["names"][::-1], "thank you")])
        for there, here in zip(shown, by_hand):
            self.assertEqual([there[name] for name in ("id", "sender", "status")], [here[name] for name in ("id", "sender", "status")])
            for name in ("sent_s", "received_s", "latency_ms"):
                self.assertAlmostEqual(there[name], here[name], places=6)
        ended = {status: sum(packet["status"] == status for packet in trace["packets"]) for status in ("received", "dropped")}
        self.assertEqual(ended, {"received": totals["received"], "dropped": totals["dropped"]})
        self.assertEqual({name: run.manifest["radio"][name] for name in ("received", "dropped", "manual_messages")}, {**ended, "manual_messages": 2})
        self.assertTrue(run.manifest["telemetry"]["complete"])
        self.assertGreater(run.manifest["telemetry"]["topics"]["bsm"]["received"], 100)
        self.assertEqual(simulators_in(self.folder), [])
        with metsr.Dashboard(output_dir=self.folder / "messages") as dashboard:
            page = self.tab(dashboard.url + "#run?key=" + dashboard.replay(run).key)
            panel = "document.querySelector('[data-panel=recorded-radio]')"
            page.wait_for(f"{panel}?.innerText.includes('received')")
            self.assertRegex(page.evaluate(f"{panel}.innerText").replace(",", ""), rf"(?i)received\s+{ended['received']}\b")
            self.assertEqual(page.problems, [])


@unittest.skipUnless(READY["rl"] and READY["sb3"], 'needs python -m pip install "metsr[sb3]"')
class LearningTest(LiveCase):
    """Only the command line, from a folder of its own."""

    def metsr(self, *arguments):
        done = subprocess.run([sys.executable, "-m", "metsr", *arguments], cwd=self.folder, capture_output=True, text=True, timeout=110)
        self.assertEqual(done.returncode, 0, done.stderr[-2000:])
        return done.stdout

    def test_train_reload_compare_and_export(self):
        short = ("--set", "horizon_seconds=900.0", "--backend", BACKEND)
        self.metsr("train", "TaxiDispatch-v0", "--steps", "512", "--workers", "2", *short, "--output", "training")
        model, = Path(self.folder, "training").glob("*/final.zip")

        def compare(workers):
            table, figure = Path(self.folder, f"{workers}.csv"), f"{workers}.png"
            text = self.metsr("evaluate", "TaxiDispatch-v0", str(model), "nearest-taxi", "matching", "--seeds", "3", "--workers", str(workers), "--csv", str(table),
                              *(("--plot", figure) if READY["viz"] else ()), *short)
            with open(table, newline="", encoding="utf-8") as stream:
                return text, [{key: value for key, value in row.items() if key not in ("run_id", "log", "wall_s")} for row in csv.DictReader(stream)]
        with ThreadPoolExecutor(2) as pool:
            (text, alone), (_, together) = pool.map(compare, (1, 3))
        self.assertEqual(together, alone, "the number of workers changed a result")
        policies, seeds = {row["policy"] for row in alone}, {row["seed"] for row in alone}
        self.assertEqual((len(alone), len(policies), len(seeds)), (9, 3, 3))
        self.assertTrue(all(int(seed) >= 1_000_000 for seed in seeds), "training never uses these seeds")
        for seed in seeds:
            self.assertEqual(len({row["inputs"] for row in alone if row["seed"] == seed}), 1, "all policies get the same demand")
        self.assertEqual({row["status"] for row in alone}, {"completed"})
        self.assertIn("nearest-taxi", text)
        self.assertEqual(Path(self.folder, "3.png").is_file(), READY["viz"])
        self.assertEqual(simulators_in(self.folder), [])


@unittest.skipUnless(READY["rl"], 'needs python -m pip install "metsr[rl]"')
class CombinedTest(LivePageCase):
    def test_an_imported_map_with_a_controller_that_listens(self):
        """The page, the environment and the files agree about one moment of an episode."""
        package = metsr.get_map("Intersection").export(self.folder / "junction.zip")
        metsr.import_map(package, name="our-junction", center=(0.0, 0.0), zoom=16.5)
        task = replace(metsr.get_task("ConnectedTrafficSignal-v0"), id="OurJunction-v0", scenarios=("our-junction",), default_scenario="our-junction")
        with metsr.Dashboard(output_dir=self.folder) as dashboard:
            env = self.make(task, horizon_seconds=120, radio={"seed": 3}, record=1, dashboard=dashboard)
            policy = metsr.get_policy("message-queue").bind(env)
            observation, info = env.reset(seed=9)
            page = self.tab(dashboard.url + "#run?key=" + next(iter(dashboard.monitors)))
            page.wait_for("page.run?.run_id")
            self.assertEqual(self.opening_view(page)[2:], [0.0, 0.0, 16.5])
            moment, done = None, False
            while not done:
                observation, reward, _, done, info = env.step(policy.predict(observation)[0])
                if info["decision"] == 12:
                    tick, heard = env.session.current_tick, env.radio.summary()
                    page.wait_for(f"page.run.tick === {tick} && page.run.radio?.received === {heard['received']} && store.feeds.decisions?.at(-1)?.decision === 12")
                    moment = tick, reward, info, heard, *page.evaluate("[page.run.radio, store.feeds.decisions.at(-1), page.run.map.name]")
                    self.picture(page, "combined")
            session, expiry_s = env.session, env.expiry_s
            env.close()
            self.assertEqual(page.problems, [])
        tick, reward, info, heard, radio, shown, drawn_map = moment
        self.assertEqual({name: radio[name] for name in ("requested_deliveries", "received", "dropped", "pending")},
                         {name: heard[name] for name in ("requested_deliveries", "received", "dropped", "pending")})
        self.assertEqual((drawn_map, shown["reward"], shown["terms"], shown["metrics"]), ("our-junction", reward, info["reward_terms"], info["metrics"]))
        run, time_s = metsr.load_run(session.run_dir), tick * session.step_size
        self.assertTrue(run.complete, run.problems())
        arrived = [packet for packet in metsr.v2x.read_trace(run.path / "radio" / "trace.jsonl")["packets"] if packet["status"] == "received" and packet["received_s"] <= time_s]
        self.assertEqual(len(arrived), heard["received"])
        with open(run.path / "radio" / "decisions.jsonl", encoding="utf-8") as stream:
            saved, = (row for row in map(json.loads, stream) if row["decision"] == 12)
        known = metsr.v2x.newest_messages([metsr.v2x.Packet(**packet) for packet in arrived], time_s, expiry_s)
        self.assertEqual((saved["time_s"], saved["known"], saved["truth"]), (time_s, sorted(packet.id for packet in known.values()), info["truth"]))
        self.assertGreater(len(known), 5)
        self.assertEqual((run.manifest["map"]["name"], run.manifest["episode"]["task"], run.manifest["episode"]["seed"]), ("our-junction", "OurJunction-v0", 9))


if __name__ == "__main__":
    unittest.main()
