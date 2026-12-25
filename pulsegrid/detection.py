"""Version 1 point anomalies. Fit a diagonal Gaussian on normal synthetic data."""
from functools import cache
from statistics import mean, pstdev
from typing import NamedTuple

from .schema import Event
from .simulator import simulate


class Finding(NamedTuple):
    kind: str
    severity: str
    reason: str


FEATURES = ("speed_kph", "engine_temp_c", "battery_voltage_v")


@cache
def baseline() -> tuple[tuple[float, float], ...]:
    training = simulate(seed=710, ticks=200)
    columns = [[getattr(e, key) for e in training] for key in FEATURES]
    return tuple((mean(values), pstdev(values)) for values in columns)


def detect(event: Event) -> list[Finding]:
    findings = []
    if event.speed_kph > 105:
        findings.append(Finding("speed", "high", "Speed above 105 km/h"))
    if event.engine_temp_c is not None and event.engine_temp_c > 105:
        findings.append(Finding("heat", "high", "Engine above 105 C"))
    if event.fuel_pct is not None and event.fuel_pct < 10:
        findings.append(Finding("fuel", "medium", "Fuel below 10%"))
    values = [getattr(event, key) for key in FEATURES]
    if None not in values:
        score = sum(((value - mu) / sigma) ** 2
                    for value, (mu, sigma) in zip(values, baseline(), strict=True))
        if score > 14:
            findings.append(Finding("gaussian_v1", "medium",
                                    f"Unusual speed, heat or voltage (distance squared {score:.1f})"))
    return findings
