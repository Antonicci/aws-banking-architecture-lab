"""Deterministic backlog-per-task model, not AWS Application Auto Scaling."""
import math

def desired_tasks(backlog, seconds_per_message=0.2, target_latency=10, minimum=1, maximum=20):
    if backlog < 0 or seconds_per_message <= 0 or target_latency <= 0 or not 0 <= minimum <= maximum:
        raise ValueError("invalid scaling parameters")
    return min(maximum, max(minimum, math.ceil(backlog * seconds_per_message / target_latency)))

if __name__ == "__main__":
    for backlog in (0, 50, 100, 500, 1000, 10000):
        print(f"backlog={backlog:5} desired_tasks={desired_tasks(backlog)}")
