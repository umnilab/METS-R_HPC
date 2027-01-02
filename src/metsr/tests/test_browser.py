"""The dashboard page in a real browser, against a fake simulator.

Needs Chrome, Chromium or Edge. ``METSR_BROWSER`` names another executable, and
``METSR_SCREENSHOTS`` a folder that keeps a picture of each view.
"""

import json
import os
from pathlib import Path
import time
import unittest
from unittest import mock

import metsr
from metsr.tests.browser import Browser, find_browser
from metsr.tests.test_dashboard import DashboardCase

SHOTS = os.environ.get("METSR_SCREENSHOTS")
# Every visible text with its contrast to the nearest painted background, as WCAG 2 defines it.
CONTRAST = """(() => {
  const parse = text => { const parts = text.match(/[\\d.]+/g).map(Number); return {rgb: parts.slice(0, 3), alpha: parts[3] ?? 1}; };
  const blend = (top, bottom) => top.rgb.map((value, index) => value * top.alpha + bottom[index] * (1 - top.alpha));
  const light = rgb => { const [r, g, b] = rgb.map(value => { value /= 255; return value <= 0.03928 ? value / 12.92 : ((value + 0.055) / 1.055) ** 2.4; });
    return 0.2126 * r + 0.7152 * g + 0.0722 * b; };
  const behind = node => { const layers = []; for (let item = node; item; item = item.parentElement) {
      const color = parse(getComputedStyle(item).backgroundColor); if (color.alpha) layers.push(color); if (color.alpha === 1) break; }
    return layers.reverse().reduce((below, layer) => blend(layer, below), parse(getComputedStyle(document.documentElement).backgroundColor).alpha
      ? parse(getComputedStyle(document.documentElement).backgroundColor).rgb : [255, 255, 255]); };
  const found = [], walker = document.createTreeWalker(document.body, NodeFilter.SHOW_TEXT);
  while (walker.nextNode()) {
    const node = walker.currentNode.parentElement, text = walker.currentNode.textContent.trim();
    if (!text || !node.checkVisibility({checkOpacity: true, checkVisibilityCSS: true}) || node.closest("script, option, [disabled], :disabled, [aria-hidden=true]")) continue;
    const style = getComputedStyle(node), under = behind(node), color = node instanceof SVGElement && style.fill !== "none" ? style.fill : style.color;
    const [a, b] = [light(blend(parse(color), under)), light(under)].sort((x, y) => y - x);
    const large = parseFloat(style.fontSize) >= 24 || (parseFloat(style.fontSize) >= 18.66 && Number(style.fontWeight) >= 700);
    const ratio = (a + 0.05) / (b + 0.05);
    if (ratio < (large ? 3 : 4.5)) found.push(`${text.slice(0, 40)}: ${ratio.toFixed(2)} (${color})`);
  }
  return [...new Set(found)];
})()"""
# Form fields and buttons without a name for screen readers.
UNNAMED = """[...document.querySelectorAll("button, a[href], input, select, textarea, iframe, summary")]
  .filter(node => node.checkVisibility() && !(node.innerText?.trim() && !node.matches("select, input, textarea")) && !node.getAttribute("aria-label")
    && !node.ariaLabel && !node.title && !node.labels?.length).map(node => node.outerHTML.slice(0, 120))"""


@unittest.skipUnless(find_browser(), "needs Chrome, Chromium or Edge, or METSR_BROWSER")
class BrowserCase(DashboardCase):
    """One browser per class. Every test checks at its end that the page reported no problem."""

    size = 1440, 900

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.browser = Browser(*cls.size)
        cls.addClassCleanup(cls.browser.close)

    def open(self, view="runs", expected=()):
        """Open a tab. ``expected`` lists parts of problems that the test causes on purpose."""
        page = self.browser.open(f"{self.dashboard.url}#{view}")
        self.addCleanup(self.check, page, expected)
        page.wait_for("typeof catalog === 'object' && catalog !== null")
        return page

    def check(self, page, expected):
        page.drain()
        page.close()
        unexpected = [problem for problem in page.problems if not any(part in problem for part in expected)]
        self.assertEqual(unexpected, [])

    def picture(self, page, name):
        if SHOTS:
            page.drain(0.3)
            page.screenshot(Path(SHOTS) / f"{name}.png")

    def fill(self, page, **fields):
        for name, value in fields.items():
            if isinstance(value, bool):
                page.evaluate(f"(() => {{ const box = document.querySelector('#experiment [name={name}]'); if (box.checked !== {str(value).lower()}) box.click(); }})()")
            else:
                page.fill(f"#experiment [name={name}]", value)

    def submit(self, page):
        """Start the experiment in the form and wait until its clock runs."""
        page.click("#experiment button[type=submit]")
        page.wait_for("location.hash.startsWith('#run')")
        page.wait_for("page.run && page.run.run_id")
        return page

    def state(self, page):
        return page.text("#run-state")

    def wait_state(self, page, word):
        page.wait_for(f"document.querySelector('#run-state').textContent.includes({json.dumps(word)})")


class FormPageTest(BrowserCase):
    def test_configure_start_control_and_download(self):
        started = self.simulators(tick_s=0.01)
        page = self.open("new")
        self.picture(page, "new-experiment")
        self.fill(page, config="four-zone", seed=5, horizon_s=3000, vehicles=3)
        page.click("#show-python")
        page.wait_for("!document.querySelector('#python').hidden")
        self.assertIn("metsr.launch('four-zone', seed=5, record=1, traffic={'vehicles': 3})", page.text("#python"))
        page.click("#experiment button[type=submit]", count=2)  # An impatient double click.
        page.wait_for("page.run && page.run.run_id")
        self.wait_state(page, "Running")
        self.assertEqual((len(started), len(self.dashboard.monitors)), (1, 1))
        page.wait_for("document.querySelector('#map-holder iframe')?.contentWindow?.METSRVis?.getPlayback().lastTick > 0")

        page.click("[data-action=pause]")
        self.wait_state(page, "Paused")
        tick = started[0].tick
        page.fill("#step-ticks", 7)
        # The button is off while a command is on its way. Both clicks come at once, because a step is quick.
        page.evaluate("(button => { button.click(); button.click(); })(document.querySelector('[data-action=step]'))")
        page.wait_for(f"page.run.tick === {tick + 7}")
        page.drain(0.5)
        self.assertEqual(started[0].tick, tick + 7)
        self.assertIn(f"at tick {tick + 7:,}", page.text("#command-status"))
        self.assertRegex(page.text("#run-facts"), rf"Tick {tick + 7:,}, .* s of 3,000 s . seed 5")
        # The chart's table has the same value as the simulator: three vehicles at 10 m/s.
        self.assertEqual(page.evaluate("[charts.vehicles, charts.mean_speed_mps].map(chart => !!chart)"), [True, True])
        self.assertEqual(page.evaluate("[...document.querySelectorAll('[data-panel=traffic] .reading')].slice(0, 2).map(node => node.textContent)"),
                         ["3", "10"])
        page.evaluate("document.querySelectorAll('[data-panel=traffic] .chart-table-button, [data-panel=traffic] button').forEach(button => button.click())")
        table = page.text("[data-panel=traffic]")
        self.assertRegex(table, r"\b3\b")
        self.assertRegex(table, r"\b10\b")
        self.picture(page, "run")

        page.click("[data-action=reset]")
        page.wait_for("page.run.epoch === 1 && page.run.tick === 0")
        page.click("[data-action=stop]")
        self.wait_state(page, "Stopped")
        self.assertEqual(page.dialogs, ["Stop this run? The recorded part is kept."])
        self.assertEqual(started[0].handles.stopped, 1)
        with self.subTest("the last values stay visible"):
            self.assertTrue(page.evaluate("page.run.tick === 0 && !!document.querySelector('[data-panel=experiment] a')"))
        exported = page.evaluate("fetch(document.querySelector('[data-panel=experiment] a[href$=\"config.json\"]').href).then(reply => reply.json())")
        self.assertEqual((exported["experiment"]["seed"], exported["traffic"]), (5, {"vehicles": 3}))

        with self.subTest("closing a finished run clears its row"):
            page.click("nav a[href='#runs']")
            page.wait_for("document.querySelector('#open-runs progress')")
            page.click("#open-runs button")
            page.wait_for("document.querySelector('#open-count').textContent === '0'")
            self.assertFalse(page.evaluate("document.querySelector('#open-empty').hidden"))

        with self.subTest("the exported file fills the form"):
            path = self.folder / "exported.json"
            path.write_text(json.dumps(exported), encoding="utf-8")
            page.evaluate("location.hash = 'new'")
            self.fill(page, seed=1, vehicles="")
            page.choose_files("#experiment [name=file]", path)
            page.wait_for("document.querySelector('#scenario-text').textContent.includes('exported.json')")
            self.assertEqual(page.evaluate("document.querySelector('#experiment [name=seed]').value"), "5")
            self.submit(page)
            page.wait_for("page.run.tick > 0")
            page.wait_for("document.querySelector('#map-holder iframe')?.contentWindow?.METSRVis?.getPlayback().lastTick > 0")
            self.assertEqual(page.evaluate("[page.run.seed, page.run.map.name]"), [5, "Grid4x4"])
            page.wait_for("(store.feeds.metrics || []).length > 1")
            self.assertEqual(page.evaluate("store.feeds.metrics[1][page.run.columns.indexOf('vehicles')]"), 3)
            page.click("[data-action=stop]")
            self.wait_state(page, "Stopped")

    def test_every_option_reaches_the_request(self):
        page = self.open("new")
        self.fill(page, config="four-zone", v2x_backend="builtin", v2x_radius_m=250, v2x_penetration=50, record_s="", docker_memory="2g")
        request = page.evaluate("readForm()")
        self.assertEqual(request["v2x"], {"backend": "builtin", "radius_m": 250, "max_vehicles": 8, "max_pairs": 56, "penetration": 0.5})
        self.assertIsNone(request["record_s"])
        self.assertEqual(request["settings"], {"docker_memory": "2g"})
        self.assertNotIn("telemetry", request)
        with self.subTest("a bridge of someone else"):
            self.fill(page, v2x_backend="", v2x_external=True)
            self.assertIn("choose the backend", page.evaluate("(() => { try { readForm(); } catch (error) { return error.message; } })()"))
            self.fill(page, v2x_backend="veins", v2x_host="192.0.2.7", v2x_port=9100)
            value = page.evaluate("readForm().v2x")
            self.assertEqual((value["backend"], value["host"], value["port"]), ("veins", "192.0.2.7", 9100))
            self.assertIn("keeps running", page.text("#radio-text"))
            self.fill(page, v2x_external=False)
        with self.subTest("a task brings its own radio settings"):
            self.fill(page, config="intersection")
            self.fill(page, task="ConnectedTrafficSignal-v0", v2x_backend="builtin", v2x_penetration=100)
            self.assertEqual(page.evaluate("readForm().v2x"), {"backend": "builtin", "radius_m": 250})
            self.assertEqual(page.evaluate("readForm().task"), "ConnectedTrafficSignal-v0")
        if page.evaluate("catalog.features.kafka"):
            with self.subTest("Kafka"):
                self.fill(page, telemetry_broker="servers", telemetry_servers="broker:9092", telemetry_on_failure="stop", telemetry_sensor="")
                self.assertEqual(page.evaluate("readForm().telemetry"), {"servers": "broker:9092", "on_failure": "stop"})
                self.fill(page, telemetry_servers="")
                self.assertRegex(page.evaluate("(() => { try { readForm(); } catch (error) { return error.message; } })()"), "Broker address: ")

    def test_a_task_file_fills_the_form(self):
        exported = self.page.json("/api/export", {"config": "intersection", "task": "TrafficSignal-v0", "policy": "longest-queue", "seed": 3,
                                                  "horizon_s": 90, "record_s": None, "settings": {"n_threads": 1}})
        path = self.folder / "task.json"
        path.write_text(json.dumps(exported), encoding="utf-8")
        page = self.open("new")
        page.choose_files("#experiment [name=file]", path)
        page.wait_for("document.querySelector('#experiment [name=task]').value === 'TrafficSignal-v0'")
        self.assertEqual(self.page.json("/api/export", page.evaluate("readForm()")), exported)

    def test_mistakes_stay_next_to_the_form(self):
        page = self.open("new", expected=("status of 400",))
        for fields, words in (({"horizon_s": 0.33}, "Use 0.2 or 0.4 s"), ({"horizon_s": 60, "other": "{"}, "Other settings"),
                              ({"other": '{"trafic": 1}'}, "Did you mean traffic"), ({"other": "", "seed": -1}, "Seed: ")):
            with self.subTest(fields):
                self.fill(page, config="four-zone", **fields)
                page.click("#experiment button[type=submit]")
                page.wait_for(f"!document.querySelector('#form-error').hidden && document.querySelector('#form-error').textContent.includes({json.dumps(words)})")
                self.assertEqual(page.evaluate("location.hash"), "#new")
        self.assertFalse(self.dashboard.monitors)
        self.assertEqual(page.evaluate("document.querySelector('#experiment button[type=submit]').disabled"), False)


class TabsPageTest(BrowserCase):
    def test_two_tabs_refresh_and_closure(self):
        started = self.simulators(tick_s=0.002)
        first = self.open("new")
        self.fill(first, config="four-zone", horizon_s=9000, vehicles=2)
        self.submit(first)
        address = first.evaluate("location.hash.slice(1)")
        second = self.open(address, expected=("status of 409",))
        self.wait_state(second, "Running")
        second.click("[data-action=pause]")
        self.wait_state(first, "Paused")
        first.click("[data-action=step]")
        first.wait_for("page.run.commands[0].action === 'step' && page.run.commands[0].status === 'applied'")
        second.wait_for(f"page.run.tick === {started[0].tick}")
        with self.subTest("a command that was prepared before a reset is refused"):
            before = second.evaluate("({run_id: page.run.run_id, epoch: page.run.epoch, key: page.run.key})")
            first.click("[data-action=reset]")
            second.wait_for("page.run.epoch === 1")
            reply = second.evaluate(f"""api('/api/runs/{before["key"]}/commands', {{action: 'resume', run_id: '{before["run_id"]}', epoch: 0}})
                .then(() => 'accepted', error => error.message)""")
            self.assertIn("reset after this command", reply)
        with self.subTest("a reload shows the same run with its history"):
            second.click("[data-action=resume]")
            second.wait_for("page.run.tick > 30")
            count = second.evaluate("store.feeds.metrics.length")
            second.reload()
            second.wait_for(f"page.run && (store.feeds.metrics || []).length >= {count}")
        with self.subTest("closing every tab changes nothing"):
            for page in (first, second):
                page.evaluate("location.href = 'about:blank'")
            tick = started[0].tick
            time.sleep(0.5)
            self.assertGreater(started[0].tick, tick + 20)
        self.page.command(self.page.poll(before["key"]), "stop")

    @mock.patch("metsr.dashboard.server._POLL_S", 60.0)  # Longer than any limit here, so the page has to ask at the right moment.
    def test_a_tab_in_the_background_costs_nothing_and_catches_up(self):
        started = self.simulators()
        with self.launch(traffic={"vehicles": 3}, dashboard=self.dashboard) as session:
            key = next(iter(self.dashboard.monitors))
            page = self.open(f"run?key={key}")
            shown = "document.querySelector('#map-holder iframe')?.contentWindow?.METSRVis?.getPlayback().lastTick"
            session.tick(11)
            page.wait_for(f"{shown} === 11")
            front = self.browser.open()
            self.addCleanup(front.close)
            page.wait_for("document.hidden")
            self.wait_for_panels(key, set())
            count = len(started[0].requests)
            session.tick(42)
            page.drain(0.5)
            self.assertEqual({item["messageType"] for item in started[0].requests[count:]}, {"step"})
            page.call("Page.bringToFront")
            page.wait_for(f"!document.hidden && {shown} === 53")
            page.wait_for("store.feeds.metrics.at(-1)[1] === 53")

    def wait_for_panels(self, key, wanted):
        deadline = time.monotonic() + 20
        while self.dashboard.open_panels(key) != wanted:
            self.assertLess(time.monotonic(), deadline)
            time.sleep(0.02)

    def test_the_page_reconnects(self):
        self.simulators(tick_s=0.002)
        page = self.open("new", expected=("ERR_INTERNET_DISCONNECTED", "Failed to fetch"))
        self.fill(page, config="four-zone", horizon_s=2000, vehicles=2)
        self.submit(page)
        page.wait_for("document.querySelector('#map-holder iframe')?.contentWindow?.METSRVis?.getPlayback().lastTick > 0")
        page.offline()
        page.wait_for("document.querySelector('#connection').textContent.includes('Trying again')")
        tick = page.evaluate("page.run.tick")
        page.offline(False)
        page.wait_for(f"document.querySelector('#connection').textContent === '' && page.run.tick > {tick} + 50")
        ticks = page.evaluate("store.feeds.metrics.map(row => row[1])")
        self.assertEqual(ticks, list(range(0, ticks[-1] + 1, 5)), "samples were lost or repeated")
        page.click("[data-action=stop]")
        self.wait_state(page, "Stopped")

    def test_folded_panels_stay_folded_and_stop_work(self):
        started = self.simulators(tick_s=0.002)
        page = self.open("new")
        self.fill(page, config="four-zone", horizon_s=2000, vehicles=2, record_s="")
        self.submit(page)
        page.wait_for("document.querySelector('#map-holder iframe')?.contentWindow?.METSRVis?.getPlayback().lastTick > 0")
        for name in page.evaluate("[...document.querySelectorAll('#view-run details[data-panel]')].filter(node => node.open).map(node => node.dataset.panel)"):
            page.click(f"details[data-panel={name}] > summary")
        page.wait_for("openPanels().length === 0")
        self.wait_for_panels(page.evaluate("page.key"), set())
        page.drain(0.2)
        self.assertIsNone(page.evaluate("document.querySelector('#map-holder iframe')"))
        before = len(started[0].requests)
        page.drain(0.7)
        kinds = {message["messageType"] for message in started[0].requests[before:]}
        self.assertEqual(kinds, {"step"}, "folded panels still query the simulator")
        page.reload()
        page.wait_for("page.run && document.querySelector('[data-panel=traffic]')")
        page.wait_for("document.querySelector('#map-holder iframe')?.contentWindow?.METSRVis?.getPlayback().lastTick > 0")
        self.assertFalse(page.evaluate("document.querySelector('[data-panel=traffic]').open"))
        page.click("[data-panel=traffic] > summary")
        page.wait_for("(store.feeds.metrics || []).length > 0 && charts.vehicles")
        page.click("[data-action=stop]")
        self.wait_state(page, "Stopped")


class RadioPageTest(BrowserCase):
    def test_messages_in_both_directions(self):
        self.simulators(tick_s=0.02)  # The two vehicles leave after 500 ticks.
        page = self.open("new")
        self.fill(page, config="four-zone", horizon_s=2000, vehicles=2, v2x_backend="builtin")
        self.submit(page)
        page.wait_for("page.run.radio?.vehicles?.length === 2")
        page.fill("[name=traffic]", "none")
        page.wait_for("page.run.radio.traffic === 'none'")
        page.click("[data-action=pause]")
        self.wait_state(page, "Paused")
        names = page.evaluate("page.run.radio.vehicles.map(vehicle => vehicle.address)")
        for sender, receiver, text in ((*names, "there"), (*names[::-1], "and back")):
            page.fill(".radio-send [name=sender]", sender)
            page.fill(".radio-send [name=receiver]", receiver)
            page.fill(".radio-send [name=text]", text)
            page.click(".radio-send button")
            page.wait_for("!document.querySelector('.radio-send').dataset.busy")
            page.fill("#step-ticks", 2)
            page.click("[data-action=step]")
            page.wait_for(f"page.run.radio.packets.some(packet => packet.payload.application?.text === {json.dumps(text)} && packet.status === 'received')")
        page.wait_for("document.querySelector('.radio-messages').innerText.includes('and back')")
        rows = page.evaluate("[...document.querySelectorAll('.radio-messages tbody tr')].map(row => [...row.cells].slice(1, 4).map(cell => cell.textContent))")
        label = [name.replace(":", " ") for name in names]
        self.assertEqual(rows[:2], [[label[1], label[0], "Received"], [label[0], label[1], "Received"]])  # Newest first.
        self.picture(page, "radio")
        with self.subTest("the trace can be opened during the run"):
            trace = page.evaluate("fetch(document.querySelector('.radio-trace').href).then(reply => reply.text())")
            sent = [record for record in map(json.loads, trace.splitlines()) if record["type"] == "sent" and record["manual"]]
            self.assertEqual([(record["sender"], record["receiver"]) for record in sent], [tuple(names), tuple(names[::-1])])
        with self.subTest("the inbox of one vehicle"):
            page.fill(".radio-vehicle [name=vehicle]", names[0])
            page.wait_for("document.querySelectorAll('.radio-messages tbody tr').length > 0")
        with self.subTest("a hidden panel and a frozen list stop neither the radio nor the recording"):
            monitor = self.dashboard.monitors[page.evaluate("page.key")]
            session, listed = monitor.session, "document.querySelector('[data-panel=events] ul').innerText"
            tick, exchanges, samples = session.current_tick, session.radio.summary()["exchanges"], len(session.recorder.rows)
            page.click("[data-panel=events] > summary")
            page.wait_for(f"{listed}.includes('is ready')")
            page.click("[data-panel=events] button")
            page.wait_for("document.querySelector('[data-panel=events] button').textContent === 'Continue'")
            frozen = page.evaluate(listed)
            page.click("[data-panel=radio] > summary")
            page.wait_for("!openPanels().includes('radio')")
            monitor.note("incident", "while the list was frozen")
            page.fill("#step-ticks", 20)
            page.click("[data-action=step]")
            page.wait_for(f"page.run.tick === {tick + 20} && store.feeds.events.at(-1).kind === 'incident'")
            self.assertEqual((session.radio.summary()["exchanges"], len(session.recorder.rows)), (exchanges + 20, samples + 4))
            self.assertEqual(page.evaluate(listed), frozen)
            page.click("[data-panel=events] button")
            page.wait_for(f"{listed}.includes('while the list was frozen')")
            page.click("[data-panel=radio] > summary")
            page.wait_for(f"page.run.radio?.exchanges === {exchanges + 20}")
        page.click("[data-action=stop]")
        self.wait_state(page, "Stopped")


class TrainingPageTest(BrowserCase):
    def test_progress_and_a_chosen_worker(self):
        self.simulators()
        monitor = self.dashboard.training("PPO on TaxiDispatch-v0", self.folder, algorithm="PPO")
        for step in range(1, 6):
            monitor.add("update", {"environment_steps": step * 100, "optimizer_updates": step * 10, "simulated_s": step * 3000, "wall_s": step * 5,
                                   "steps_per_wall_s": 20, "recent_reward": step - 3.0, "value_loss": 1 / step, "entropy_loss": -1.0})
            monitor.add("evaluation", {"environment_steps": step * 100, "reward": step - 2.0})
        monitor.add("workers", [{"worker": number, "episode_seed": number, "decision": 4, "time_s": 120.0, "reward": 1.5, "error": None}
                                for number in range(3)])
        page = self.open(f"run?key={monitor.key}")
        self.wait_state(page, "Running")
        page.wait_for("document.querySelectorAll('#worker-list tbody tr').length === 3")
        self.assertIn("3 of 3 workers report", page.text("#worker-list"))
        self.assertIn("500", page.text("#training-facts"))
        self.assertTrue(page.evaluate("document.querySelector('#controls').hidden"), "training is read-only")
        self.assertIn("Choose a worker", page.text("#map-holder"))
        page.click("#worker-list tbody tr:nth-child(2) button")
        page.wait_for("document.querySelector('#worker-list')")
        deadline = time.monotonic() + 5
        while monitor.wanted != 1 and time.monotonic() < deadline:
            page.drain(0.05)
        self.assertEqual(monitor.wanted, 1)
        with self.launch(record=1, traffic={"vehicles": 2}) as session:  # Stands in for the worker's simulator.
            from metsr.live import LiveMap, map_reference
            live = LiveMap(session)
            monitor.map = map_reference(session)
            session.tick(5)
            monitor.show_worker(1, live.open())
            page.wait_for("document.querySelector('#map-holder iframe')?.contentWindow?.METSRVis?.getPlayback().lastTick === 5")
            self.assertIn("Hide map", page.text("#worker-list tbody tr:nth-child(2)"))
            self.picture(page, "training")
            live.close()
        monitor.add("end", {"status": "completed"})
        self.wait_state(page, "Completed")


class AccessibilityTest(BrowserCase):
    def test_empty_dashboard(self):
        page = self.open()
        page.wait_for("document.querySelector('#recorded-empty').checkVisibility() && document.querySelector('#open-empty').checkVisibility()")
        self.assertGreater(page.evaluate("document.querySelector('.brand img').naturalWidth"), 0)
        self.assertEqual(page.text("#version"), f"v{metsr.__version__}")
        self.picture(page, "empty")
        for dark in (False, True):
            page.dark(dark)
            self.assertEqual(page.evaluate(CONTRAST), [])
        page.click(".overview a")
        page.wait_for("!document.querySelector('#view-new').hidden")
        page.evaluate("document.querySelector('.skip').click()")
        self.assertEqual(page.evaluate("[location.hash, document.activeElement.id]"), ["#new", "main-start"])

    def views(self):
        """Yield one page per view, with data in it."""
        self.simulators(tick_s=0.002)
        page = self.open("new")
        yield "new", page
        self.fill(page, config="four-zone", horizon_s=2000, vehicles=3, v2x_backend="builtin")
        self.submit(page)
        page.wait_for("page.run.tick > 60 && page.run.radio?.packets?.length")
        page.evaluate("document.querySelectorAll('#panels details').forEach(node => { node.open = true; })")
        page.drain(0.7)
        yield "run", page
        page.click("[data-action=stop]")
        self.wait_state(page, "Stopped")
        yield "stopped", page
        page.evaluate("location.hash = 'runs'")
        page.wait_for("document.querySelector('#recorded-runs table')")
        yield "runs", page
        page.evaluate("location.hash = 'maps'")
        page.wait_for("document.querySelector('#map-list table')")
        yield "maps", page

    def test_contrast_names_and_sizes(self):
        for name, page in self.views():
            for dark in (False, True):
                page.dark(dark)
                page.drain(0.2)
                with self.subTest(view=name, dark=dark):
                    self.assertEqual(page.evaluate(CONTRAST), [])
                self.picture(page, f"{name}-{'dark' if dark else 'light'}")
            with self.subTest(view=name, check="names"):
                self.assertEqual(page.evaluate(UNNAMED), [])
            for width, height in ((1280, 720), (1366, 768), (2560, 1440), (390, 844)):
                with self.subTest(view=name, width=width):
                    page.resize(width, height)
                    page.drain(0.15)
                    self.assertLessEqual(page.evaluate("document.documentElement.scrollWidth - innerWidth"), 0)
                    self.picture(page, f"{name}-{width}")
            page.resize(*self.size)

    def test_the_keyboard_is_enough(self):
        """Start, pause, step and stop a run without a mouse."""
        started = self.simulators(tick_s=0.002)
        page = self.open("runs")

        def tab_to(condition, limit=80):
            for _ in range(limit):
                page.press("Tab")
                if page.evaluate(f"document.activeElement.matches({json.dumps(condition)})"):
                    self.assertTrue(page.evaluate("getComputedStyle(document.activeElement).outlineStyle !== 'none'"), f"{condition} shows no focus")
                    return
            self.fail(f"Tab never reached {condition}")
        tab_to(".skip", 1)
        tab_to("nav a[href='#new']")
        page.press("Enter")
        page.wait_for("!document.querySelector('#view-new').hidden")
        self.fill(page, config="four-zone", horizon_s=2000)
        tab_to("#experiment button[type=submit]")
        page.press("Enter")
        page.wait_for("page.run && page.run.tick > 0")
        tab_to("[data-action=pause]")
        page.press(" ", " ")
        self.wait_state(page, "Paused")
        tick = started[0].tick
        tab_to("#controls [data-action=step]")
        page.press("Enter")
        page.wait_for(f"page.run.tick === {tick + 1}")
        tab_to("#panels summary")
        was = page.evaluate("document.activeElement.parentElement.open")
        page.press("Enter")
        self.assertNotEqual(page.evaluate("document.activeElement.parentElement.open"), was)
        page.press("Enter")
        page.evaluate("document.activeElement.blur()")
        tab_to("#controls [data-action=stop]")
        page.press("Enter")
        self.wait_state(page, "Stopped")


if __name__ == "__main__":
    unittest.main()
