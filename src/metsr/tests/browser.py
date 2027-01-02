"""Drive a headless Chrome or Edge over the DevTools protocol, for tests of the web pages.

    with Browser() as browser:
        page = browser.open("http://127.0.0.1:8000/")
        page.click("#start")
        page.wait_for("document.title === 'Done'")
"""

import base64
import itertools
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import time
import urllib.request

from metsr.clients.METSRClient import DIRECT_CONNECTION

_CANDIDATES = ("chrome", "google-chrome", "google-chrome-stable", "chromium", "chromium-browser", "msedge", "microsoft-edge")
_FOLDERS = ("Google/Chrome/Application/chrome.exe", "Microsoft/Edge/Application/msedge.exe")


def find_browser():
    """Return the path of an installed browser, or None. METSR_BROWSER takes precedence."""
    wanted = os.environ.get("METSR_BROWSER")
    if wanted:
        return wanted
    for root in filter(None, (os.environ.get(name) for name in ("ProgramFiles", "ProgramFiles(x86)", "LOCALAPPDATA"))):
        for name in _FOLDERS:
            if (Path(root) / name).is_file():
                return str(Path(root) / name)
    return next(filter(None, map(shutil.which, _CANDIDATES)), None)


class Browser:
    """One browser process with its own empty profile."""

    def __init__(self, width=1440, height=900):
        self.size, self._profile = (width, height), tempfile.mkdtemp(prefix="metsr-browser-")
        self.process = subprocess.Popen(
            [find_browser(), "--headless=new", "--remote-debugging-port=0", f"--user-data-dir={self._profile}",
             "--no-first-run", "--no-default-browser-check", "--disable-extensions", "--disable-background-networking",
             "--disable-component-update", "--disable-sync", "--mute-audio", "--enable-unsafe-swiftshader",
             f"--window-size={width},{height}", "about:blank"],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        try:
            port_file, deadline = Path(self._profile) / "DevToolsActivePort", time.monotonic() + 30
            while not (port_file.is_file() and len(port_file.read_text().split()) > 1):
                if self.process.poll() is not None or time.monotonic() > deadline:
                    raise RuntimeError("The browser did not start")
                time.sleep(0.05)
            self.port = int(port_file.read_text().split()[0])
        except BaseException:
            self.close()
            raise

    def _http(self, path, method="GET"):
        request = urllib.request.Request(f"http://127.0.0.1:{self.port}{path}", method=method)
        with urllib.request.urlopen(request, timeout=10) as reply:
            return json.load(reply)

    def open(self, url="about:blank"):
        """Open a tab and wait until it has loaded."""
        page = Page(self._http("/json/new?about:blank", "PUT")["webSocketDebuggerUrl"], self.size)
        if url != "about:blank":
            page.go(url)
        return page

    def close(self):
        """End the process and delete its profile."""
        if os.name == "nt" and self.process.poll() is None:
            subprocess.run(["taskkill", "/F", "/T", "/PID", str(self.process.pid)], capture_output=True, check=False)
        elif self.process.poll() is None:
            self.process.terminate()
        self.process.wait(120)  # Windows needs up to 20 s when many browsers end on a busy computer.
        for _ in range(20):
            shutil.rmtree(self._profile, ignore_errors=True)
            if not Path(self._profile).exists():
                break
            time.sleep(0.1)

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()


class Page:
    """One tab. ``problems`` collects uncaught exceptions, console errors and failed requests; ``requests`` every address."""

    def __init__(self, address, size):
        from websockets.sync.client import connect
        # A test may leave a page alone for a while. Its events then wait here and do not hold up the connection.
        self._socket = connect(address, max_size=None, max_queue=None, ping_interval=None, open_timeout=10, **DIRECT_CONNECTION)
        self._numbers, self.problems, self._loaded, self.dialogs, self.requests = itertools.count(1), [], 0, [], []
        for domain in ("Page", "Runtime", "Log", "Network", "DOM"):
            self.call(f"{domain}.enable")
        self.resize(*size)

    def call(self, method, **parameters):
        """Send one protocol command and return its result."""
        number = next(self._numbers)
        self._socket.send(json.dumps({"id": number, "method": method, "params": parameters}))
        while True:
            message = json.loads(self._socket.recv(timeout=150))
            if message.get("id") == number:
                if "error" in message:
                    raise RuntimeError(f"{method}: {message['error']['message']}")
                return message["result"]
            self._event(message)

    def _event(self, message):
        kind, value = message.get("method"), message.get("params", {})
        if kind == "Runtime.exceptionThrown":
            details = value["exceptionDetails"]
            self.problems.append(details.get("exception", {}).get("description") or details["text"])
        elif kind == "Runtime.consoleAPICalled" and value["type"] == "error":
            self.problems.append(" ".join(str(item.get("value", item.get("description", ""))) for item in value["args"]))
        elif kind == "Log.entryAdded" and value["entry"]["level"] == "error":
            self.problems.append(f"{value['entry']['text']} {value['entry'].get('url', '')}")
        elif kind == "Network.requestWillBeSent":
            self.requests.append(value["request"]["url"])
        elif kind == "Page.loadEventFired":
            self._loaded += 1
        elif kind == "Page.javascriptDialogOpening":
            self.dialogs.append(value["message"])
            self._socket.send(json.dumps({"id": next(self._numbers), "method": "Page.handleJavaScriptDialog", "params": {"accept": True}}))

    def drain(self, seconds=0.0):
        """Read events that have arrived."""
        deadline = time.monotonic() + seconds
        while True:
            try:
                self._event(json.loads(self._socket.recv(timeout=max(0.001, deadline - time.monotonic()))))
            except TimeoutError:
                return

    def go(self, url):
        """Load an address."""
        before = self._loaded
        self.call("Page.navigate", url=url)
        deadline = time.monotonic() + 30
        while self._loaded == before:
            if time.monotonic() > deadline:
                raise TimeoutError(f"{url} did not load")
            self.drain(0.1)
        return self

    def reload(self):
        """Load the current address again. ``go`` would only change the part behind ``#``."""
        before = self._loaded
        self.call("Page.reload")
        deadline = time.monotonic() + 30
        while self._loaded == before:
            if time.monotonic() > deadline:
                raise TimeoutError("The page did not load again")
            self.drain(0.05)
        return self

    def evaluate(self, expression):
        """Return the JSON value of an expression. Promises are awaited."""
        reply = self.call("Runtime.evaluate", expression=expression, awaitPromise=True, returnByValue=True, userGesture=True)
        if "exceptionDetails" in reply:
            details = reply["exceptionDetails"]
            raise RuntimeError(details.get("exception", {}).get("description") or details["text"])
        return reply["result"].get("value")

    def wait_for(self, condition, timeout=60):
        """Wait until an expression is true and return its value. An element counts as true."""
        deadline = time.monotonic() + timeout
        while True:
            value = self.evaluate(f"(value => value?.nodeType ? true : value)({condition})")
            if value:
                return value
            if time.monotonic() > deadline:
                raise TimeoutError(f"Still false after {timeout} s: {condition}")
            time.sleep(0.05)

    def text(self, selector):
        """Return the visible text of an element."""
        return self.evaluate(f"document.querySelector({json.dumps(selector)})?.innerText ?? null")

    def click(self, selector, count=1):
        """Click the middle of an element like a mouse does."""
        self.wait_for(f"!!document.querySelector({json.dumps(selector)})")
        x, y = self.evaluate(f"(() => {{ const node = document.querySelector({json.dumps(selector)}); "
                             "node.scrollIntoView({block: 'center'}); const box = node.getBoundingClientRect(); "
                             "return [box.x + box.width / 2, box.y + box.height / 2]; })()")
        for number in range(1, count + 1):
            for kind in ("mousePressed", "mouseReleased"):
                self.call("Input.dispatchMouseEvent", type=kind, x=x, y=y, button="left", clickCount=number)

    def fill(self, selector, value):
        """Set a form field and send the events that typing or choosing would."""
        self.evaluate(f"(() => {{ const node = document.querySelector({json.dumps(selector)}); node.value = {json.dumps(str(value))}; "
                      "if (node.value !== " + json.dumps(str(value)) + ") throw new Error('cannot set ' + " + json.dumps(selector) + "); "
                      "for (const kind of ['input', 'change']) node.dispatchEvent(new Event(kind, {bubbles: true})); })()")

    def press(self, key, text=None):
        """Press one key, for example Tab or Enter."""
        code = {"Tab": 9, "Enter": 13, " ": 32, "Escape": 27, "ArrowRight": 39, "ArrowLeft": 37, "ArrowDown": 40}.get(key, 0)
        text = text or {"Enter": "\r", " ": " "}.get(key)
        self.call("Input.dispatchKeyEvent", type="keyDown", key=key, windowsVirtualKeyCode=code, **({"text": text} if text else {}))
        self.call("Input.dispatchKeyEvent", type="keyUp", key=key, windowsVirtualKeyCode=code)

    def choose_files(self, selector, *paths):
        """Pick files in a file input."""
        root = self.call("DOM.getDocument")["root"]["nodeId"]
        node = self.call("DOM.querySelector", nodeId=root, selector=selector)["nodeId"]
        self.call("DOM.setFileInputFiles", files=[str(Path(path).resolve()) for path in paths], nodeId=node)

    def resize(self, width, height):
        self.call("Emulation.setDeviceMetricsOverride", width=width, height=height, deviceScaleFactor=1, mobile=False)

    def dark(self, on=True):
        self.call("Emulation.setEmulatedMedia", features=[{"name": "prefers-color-scheme", "value": "dark" if on else "light"}])

    def offline(self, on=True):
        self.call("Network.emulateNetworkConditions", offline=on, latency=0, downloadThroughput=-1, uploadThroughput=-1)

    def screenshot(self, path):
        """Save the visible part of the page as a PNG file."""
        path = Path(path)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(base64.b64decode(self.call("Page.captureScreenshot", format="png")["data"]))
        return path

    def close(self):
        """Close the tab."""
        try:
            self.call("Page.close")
        except Exception:
            pass
        self._socket.close()
