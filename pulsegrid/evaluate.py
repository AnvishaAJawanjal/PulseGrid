"""Reproducible event-level benchmark. Labels come from fault injection."""
from random import Random

from .detection import detect
from .schema import Event
from .simulator import simulate


def benchmark() -> list[tuple[Event, bool]]:
    rng = Random(901)
    events = simulate(seed=902, ticks=200)
    indices = rng.sample(range(len(events)), 200)
    faults = {index: n % 5 for n, index in enumerate(indices)}
    cases = []
    for i, event in enumerate(events):
        # Mild normal variation outside the simulator's narrow training ranges.
        row = event.model_dump()
        row["engine_temp_c"] += rng.gauss(0, 1.4)
        row["battery_voltage_v"] += rng.gauss(0, 0.16)
        match faults.get(i):
            case 0:
                row["speed_kph"] = rng.uniform(106, 145)
            case 1:
                row["engine_temp_c"] = rng.uniform(106, 130)
            case 2:
                row["fuel_pct"] = rng.uniform(0, 9)
            case 3:
                row["battery_voltage_v"] = rng.uniform(11, 13.3)
            case 4:
                row["engine_temp_c"] += rng.uniform(3, 10)
        cases.append((Event(**row), i in faults))
    return cases


def evaluate() -> dict[str, list[int]]:
    counts = {name: [0, 0, 0, 0] for name in ("rules", "model", "combined")}
    for event, label in benchmark():
        hits = detect(event)
        rules = any(hit.kind != "gaussian_v1" for hit in hits)
        model = any(hit.kind == "gaussian_v1" for hit in hits)
        for name, predicted in (("rules", rules), ("model", model), ("combined", bool(hits))):
            counts[name][2 * int(not predicted) + int(not label)] += 1
    return counts


if __name__ == "__main__":
    for name, (tp, fp, fn, tn) in evaluate().items():
        print(name, f"{tp=} {fp=} {fn=} {tn=} precision={tp/(tp+fp):.4f}",
              f"recall={tp/(tp+fn):.4f} F1={2*tp/(2*tp+fp+fn):.4f}")
