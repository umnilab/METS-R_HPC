"""Shared parts of the tests that start real simulators.

    METSR_LIVE_TESTS=1 python -m unittest metsr.tests.test_live_tasks

``METSR_TEST_BACKEND=java`` uses the JAR in ``METSR_SIMULATOR_JAR`` instead of Docker, and
``METSR_TEST_BACKEND=apptainer`` the image without Docker. Both need psutil.
"""

import os
from pathlib import Path
import shutil
import tempfile
import unittest

LIVE = os.environ.get("METSR_LIVE_TESTS") == "1"
BACKEND = os.environ.get("METSR_TEST_BACKEND", "docker")
needs_simulator = unittest.skipUnless(LIVE, "set METSR_LIVE_TESTS=1 to start real simulators")


@needs_simulator
class LiveCase(unittest.TestCase):
    """Runs write to a temporary folder that disappears after the class."""

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.folder = tempfile.mkdtemp(prefix="metsr-live-")
        cls.addClassCleanup(shutil.rmtree, cls.folder, ignore_errors=True)

    @classmethod
    def launch(cls, *arguments, **options):
        import metsr
        session = metsr.launch(*arguments, **{"backend": BACKEND, "output_dir": cls.folder, **options})
        cls.addClassCleanup(session.close)
        return session

    @classmethod
    def make(cls, task, **options):
        import metsr
        env = metsr.make(task, **{"output_dir": cls.folder, "launch_options": {"backend": BACKEND}, **options})
        cls.addClassCleanup(env.close)
        return env

    @staticmethod
    def manifest(session):
        import json
        return json.loads((session.run_dir / "run.json").read_text(encoding="utf-8"))


def simulators_in(folder):
    """Return the simulators that run below ``folder``, which must have a unique name: containers, or processes without Docker."""
    if BACKEND != "docker":
        import psutil
        return [process.pid for process in psutil.process_iter() if os.path.basename(str(folder)) in _folders(process)]
    import json
    import subprocess
    listed = subprocess.run(["docker", "ps", "--quiet", "--no-trunc"], capture_output=True, text=True, check=True).stdout.split()
    details = subprocess.run(["docker", "inspect", *listed], capture_output=True, text=True).stdout if listed else "[]"
    return [item["Id"] for item in json.loads(details) if any(os.path.basename(str(folder)) in mount.get("Source", "") for mount in item["Mounts"])]


def _folders(process):
    """Name the folders that a Java process uses. Apptainer gives the run directory another name, so read the mounts too."""
    import psutil
    try:
        if "java" not in process.name():
            return ""
        mounts = Path(f"/proc/{process.pid}/mountinfo")
        return process.cwd() + (mounts.read_text(encoding="utf-8") if mounts.exists() else "")
    except (psutil.Error, OSError):
        return ""


def running(simulator):
    """Tell whether a simulator is running, by container or process number. Other tests may run next to this one."""
    if BACKEND != "docker":
        import psutil
        return psutil.pid_exists(int(simulator)) and psutil.Process(int(simulator)).status() != psutil.STATUS_ZOMBIE
    import subprocess
    reply = subprocess.run(["docker", "inspect", "--format", "{{.State.Running}}", str(simulator)], capture_output=True, text=True)
    return reply.stdout.strip() == "true"


def kill(simulator):
    """End a simulator the hard way, by container or process number."""
    if BACKEND != "docker":
        import psutil
        return psutil.Process(int(simulator)).kill()
    import subprocess
    subprocess.run(["docker", "kill", str(simulator)], capture_output=True, check=True)


def end_tree(pid):
    """End a process with all of its child processes, as VS Code does when somebody restarts the kernel of a notebook."""
    if os.name == "nt":
        import subprocess
        subprocess.run(["taskkill", "/F", "/T", "/PID", str(pid)], capture_output=True)
        return
    import signal
    parents, tree = {}, {pid}
    for status in Path("/proc").glob("[0-9]*/stat"):
        try:
            parents[int(status.parent.name)] = int(status.read_text().rpartition(")")[2].split()[1])
        except OSError:
            pass  # It has just ended.
    while more := {child for child, parent in parents.items() if parent in tree} - tree:
        tree |= more
    for member in tree:
        try:
            os.kill(member, signal.SIGKILL)
        except ProcessLookupError:
            pass
