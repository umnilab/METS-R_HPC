"""Worker processes that each own one environment and its simulator.

Workers start with ``spawn`` on every platform, so scripts that use them need
an ``if __name__ == "__main__":`` guard and options that can be pickled.
"""

import atexit
import itertools
import multiprocessing
from multiprocessing import connection as pipes
import os
import pickle
import sys
import traceback
import weakref

from .errors import ConfigurationError, WorkerError
from .ports import free_ports

_groups = weakref.WeakSet()
_UNPICKLABLE = (pickle.PicklingError, AttributeError, TypeError)
_TOP_LEVEL = "Define functions and classes at the top level of a module."


@atexit.register
def _close_groups():
    for group in list(_groups):
        group.close()


def check_count(count):
    """Raise ConfigurationError unless ``count`` can be a number of workers."""
    if not isinstance(count, int) or isinstance(count, bool) or count < 1:
        raise ConfigurationError(f"The number of workers must be a positive integer, got {count!r}")


# Inside the worker
# -----------------

def _reset(env, seeds, payload):
    seed, options = payload
    if seed is not None:
        seeds[:] = [itertools.count(seed, seeds[1]), seeds[1]]
    return env.reset(seed=next(seeds[0]), options=options)


def _step(env, seeds, action):
    """Step, and start the next episode right away when this one ends."""
    observation, reward, terminated, truncated, info = env.step(action)
    info["TimeLimit.truncated"] = truncated and not terminated
    reset_info = None
    if terminated or truncated:
        info["terminal_observation"] = observation
        observation, reset_info = env.reset(seed=next(seeds[0]))
    return observation, reward, terminated or truncated, info, reset_info


def _episode(env, seeds, payload):
    from .evaluation import run_episode
    return run_episode(env, *payload)


def _get(env, seeds, name):
    return getattr(env, name)


def _set(env, seeds, payload):
    setattr(env, *payload)


def _call(env, seeds, payload):
    name, arguments, options = payload
    return getattr(env, name)(*arguments, **options)


_COMMANDS = {"reset": _reset, "step": _step, "episode": _episode, "get": _get, "set": _set, "call": _call}


def _use_one_thread():
    """Keep the thread pools of NumPy and PyTorch from competing between workers.

    An OMP_NUM_THREADS set by the user takes precedence.
    """
    if "OMP_NUM_THREADS" in os.environ:
        return
    for name in ("OMP_NUM_THREADS", "MKL_NUM_THREADS", "OPENBLAS_NUM_THREADS"):
        os.environ[name] = "1"
    if "torch" in sys.modules:  # Imported by the script. Too late for the variables.
        sys.modules["torch"].set_num_threads(1)


def _serve(channel, options):
    """Own one environment and answer the parent until it says stop or goes away."""
    env = None
    _use_one_thread()
    try:
        from .envs import make
        seeds = [itertools.count(options["seed"], options["stride"]), options["stride"]]
        env = make(options["task"], options["scenario"], **options["settings"])
        channel.send(("ok", (env.observation_space, env.action_space)))
        while True:
            command, payload = channel.recv()
            if command == "stop":
                break
            channel.send(("ok", _COMMANDS[command](env, seeds, payload)))
    except (EOFError, KeyboardInterrupt, ConnectionError):
        pass  # The parent is gone or is stopping. The simulator closes below.
    except BaseException as exc:
        try:
            channel.send(("error", f"{type(exc).__name__}: {exc}", traceback.format_exc(), [kind.__name__ for kind in type(exc).__mro__]))
        except OSError:
            pass
    finally:
        try:
            if env is not None:
                env.close()
        finally:
            channel.close()


# In the parent
# -------------

class Worker:
    """One worker process. Each request gets one reply."""

    def __init__(self, index, options):
        self.index, self.options, self.waiting = index, options, False
        self.start()

    def start(self):
        """Start the process. ``result`` then returns both spaces."""
        context = multiprocessing.get_context("spawn")
        self.channel, child = context.Pipe()
        self.process = context.Process(target=_serve, args=(child, self.options), name=f"metsr-worker-{self.index}")
        try:
            self.process.start()
        except _UNPICKLABLE as exc:
            self.channel.close()
            raise ConfigurationError(f"Worker processes cannot receive these options: {exc}. {_TOP_LEVEL}") from exc
        finally:
            child.close()
        self.waiting = True

    def request(self, command, payload=None):
        try:
            self.channel.send((command, payload))
        except OSError as exc:
            raise self._failure("its process has ended") from exc
        except _UNPICKLABLE as exc:
            raise ConfigurationError(f"A worker process cannot receive this: {exc}. {_TOP_LEVEL}") from exc
        self.waiting = True

    def result(self, timeout=None):
        """Wait for the reply to the last request.

        A wrong setting raises ConfigurationError, as it does without workers.
        Everything else raises WorkerError.
        """
        try:
            if timeout is not None and not self.channel.poll(timeout):
                raise self._failure(f"no reply within {timeout:g} s")
            reply = self.channel.recv()
        except (EOFError, ConnectionError) as exc:
            self.process.join(5)
            raise self._failure(f"its process ended with exit code {self.process.exitcode}") from exc
        self.waiting = False
        if reply[0] == "error":
            if "ConfigurationError" in reply[3]:
                raise ConfigurationError(reply[1].partition(": ")[2])
            raise self._failure(f"{reply[1]}\n{reply[2]}".rstrip(), reply[3])
        return reply[1]

    def _failure(self, reason, kinds=()):
        self.waiting = False
        port = self.options["settings"].get("launch_options", {}).get("port")
        return WorkerError(f"Worker {self.index} (port {port}) failed: {reason}", self.index, kinds)

    def stop(self, timeout=30):
        """Ask the process to close its simulator, and end it if it does not."""
        try:
            self.channel.send(("stop", None))
        except OSError:
            pass
        self.channel.close()
        self.process.join(timeout)
        if self.process.is_alive():
            self.process.terminate()  # The launcher's guard process still removes the container.
            self.process.join(5)


class WorkerGroup:
    """Workers with separate simulators, seeds, ports and run directories.

    Worker ``i`` of ``n`` plays episodes with seeds ``seed + i``,
    ``seed + i + n`` and so on, so every episode has its own number.
    ``simulator_seeds`` gives each worker a seed for driver behavior.
    """

    def __init__(self, count, task, scenario, settings, *, seed=0, simulator_seeds=None):
        check_count(count)
        self.workers = []
        launch_options = settings.get("launch_options") or {}
        if "port" in launch_options:
            raise ConfigurationError("Workers choose their own ports. Remove port from launch_options.")
        try:
            for index, port in enumerate(free_ports(count)):
                own = {**settings, "launch_options": {**launch_options, "port": port}}
                if simulator_seeds is not None:
                    own["simulator_seed"] = simulator_seeds[index]
                self.workers.append(Worker(index, {"task": task, "scenario": scenario, "settings": own,
                                                   "seed": seed + index, "stride": count}))
            _groups.add(self)
            self.spaces = [worker.result() for worker in self.workers][0]
        except BaseException:
            self.close()
            raise

    def __len__(self):
        return len(self.workers)

    def request_all(self, command, payloads):
        """Send one request to each worker, then collect the replies in order."""
        for worker, payload in zip(self.workers, payloads):
            worker.request(command, payload)
        return [worker.result() for worker in self.workers]

    def restart(self, index):
        """Replace a failed worker. Its seed sequence starts over."""
        worker = self.workers[index]
        worker.stop()
        worker.options["settings"]["launch_options"]["port"] = free_ports(1)[0]
        worker.start()
        worker.result()

    def ready(self):
        """Block until at least one waiting worker has a reply. Returns those workers."""
        waiting = {worker.channel: worker for worker in self.workers if worker.waiting}
        return [waiting[channel] for channel in pipes.wait(list(waiting))]

    def close(self):
        """Stop all workers and their simulators."""
        _groups.discard(self)
        for worker in self.workers:
            try:
                worker.channel.send(("stop", None))
            except OSError:
                pass
        for worker in self.workers:
            worker.stop()
        self.workers = []
