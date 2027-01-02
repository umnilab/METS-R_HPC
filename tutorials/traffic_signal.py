"""Step through a Gymnasium episode and compare two signal controllers. Requires the rl extra."""

import metsr


TASK = "TrafficSignal-v0"


def main():
    # One decision every five simulated seconds gives twelve decisions in a minute.
    with metsr.make(TASK, decision_seconds=5, horizon_seconds=60) as env:
        observation, info = env.reset(seed=7)
        env.action_space.seed(7)  # Seed the random actions separately from the traffic.
        print("Observation fields:", sorted(observation))
        print("Actions:", env.action_space)

        total_reward = 0.0
        while True:
            action = env.action_space.sample()
            observation, reward, terminated, truncated, info = env.step(action)
            total_reward += reward
            if terminated or truncated:
                break
        print(f"Decisions: {info['decision']}, total reward: {total_reward:.2f}")
        print("Final metrics:", info["metrics"])

    # Give both rules the same two traffic patterns and five minutes per episode.
    results = metsr.benchmark(
        ["fixed-time", "longest-queue"], TASK, seeds=[1_000_000, 1_000_001], horizon_seconds=300
    )
    print(results.table(["reward", "mean_delay_s", "mean_queue_veh"]))


if __name__ == "__main__":
    main()
