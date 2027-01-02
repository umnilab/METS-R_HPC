"""Write your own learning task: how many vehicles may enter a small network?

    python tutorials/custom_task.py

A gate holds vehicles back, as in perimeter control. Every ten seconds the agent
lets some of them in. Waiting at the gate costs reward, and so does time spent on
the road. The task lives in this file alone. Copy it anywhere and change it.

From the repository root, run ``python -m pip install -e ".[rl]"`` and start Docker.
"""

import gymnasium
import metsr
from metsr.envs.base import bounded, box

ENTRY, EXIT = "E00_01", "E33_32"  # Two roads of the four-zone scenario.


class GateControlEnv(metsr.MetsrEnv):
    """Decide how many waiting vehicles enter in each interval."""

    decision_seconds, horizon_seconds = 10.0, 900.0
    reward_weights = {"arrived": 1.0, "waiting_min": -0.2, "driving_min": -0.3}
    uses_requests = False  # This task has no ride requests.

    def define_spaces(self):
        """Called once, before the simulator starts."""
        self.action_space = gymnasium.spaces.Discrete(6)
        self.observation_space = box(0, 1, (3,))  # Waiting, driving, time.

    def begin_episode(self, options):
        """Called at every reset. Take all randomness from self.np_random, so that seeds work."""
        self.arrivals = self.np_random.poisson(1.5, self.max_decisions).tolist()
        self.waiting, self.entered, self.arrived, self.driving = self.arrivals[0], 0, 0, []

    def apply_action(self, action):
        """Turn the action into simulator commands. The returned dictionary goes to info["action"]."""
        admitted = min(int(action), self.waiting)
        if admitted:
            vehicles = list(range(self.entered + 1, self.entered + admitted + 1))
            self.session.generate_trip_between_roads(vehicles, [ENTRY] * admitted, [EXIT] * admitted)
            self.driving += vehicles
        self.entered += admitted
        self.waiting -= admitted
        return {"admitted": admitted}

    def update(self, events):
        """Called after the simulator has advanced by one decision interval."""
        finished = set()
        if self.driving:
            records = self.session.query_vehicle(self.driving, private_veh=True)["data"]
            finished = {vehicle for vehicle, record in zip(self.driving, records)
                        if record["state"] == -1 and not record["onRoad"]}
        self.driving = [vehicle for vehicle in self.driving if vehicle not in finished]
        self.arrived += len(finished)
        minutes = self.decision_seconds / 60
        self.terms = {"arrived": len(finished), "waiting_min": self.waiting * minutes,
                      "driving_min": len(self.driving) * minutes}
        if self.decision + 1 < self.max_decisions:
            self.waiting += self.arrivals[self.decision + 1]

    def observe(self):
        return bounded([self.waiting / 20, len(self.driving) / 60, self.decision / self.max_decisions])

    def reward_terms(self):
        """Raw values. The reward is their sum, weighted with reward_weights."""
        return self.terms

    def episode_metrics(self):
        """Totals for tables and plots."""
        return {"arrived": self.arrived, "waiting": self.waiting, "driving": len(self.driving)}

    def episode_inputs(self):
        """The random inputs of this episode. Equal seeds must give equal inputs."""
        return self.arrivals


class OpenGate(metsr.Policy):
    """Let everybody in at once."""

    name = "open-gate"

    def predict(self, observation, state=None, episode_start=None, deterministic=True):
        return 5, state


class SteadyGate(metsr.Policy):
    """Let one vehicle in at a time, and two when more than five wait."""

    name = "steady-gate"

    def predict(self, observation, state=None, episode_start=None, deterministic=True):
        return (2 if observation[0] > 5 / 20 else 1), state


TASK = metsr.register_task(metsr.Task(
    "GateControl-v0", GateControlEnv, "Meter vehicles into a small network",
    requires=("zones",), default_scenario="four-zone"), replace_existing=True)


def main():
    print(metsr.check_compatibility(TASK))

    # The same call works for built-in tasks and yours.
    results = metsr.benchmark([OpenGate(), SteadyGate()], TASK, seeds=3)
    print(results.table(["reward", "arrived", "waiting"]))

    # Change only the reward. The simulated traffic stays the same.
    impatient = metsr.evaluate(SteadyGate(), TASK, seeds=3, reward_weights={"waiting_min": -2.0})
    print("Steady gate when waiting costs ten times as much:", round(impatient.summary()[0]["mean"], 1))

    # Save the experiment, so that others can load and repeat it.
    print("Saved", metsr.Experiment("four-zone", task=TASK.id, seed=1_000_000, horizon_s=900).save("gate_control.json"))


if __name__ == "__main__":
    main()
