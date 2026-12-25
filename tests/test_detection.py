import pytest
from pulsegrid.detection import detect
from pulsegrid.evaluate import evaluate
from pulsegrid.simulator import simulate


@pytest.mark.parametrize("field,boundary,fault,kind", [
    ("speed_kph", 105, 106, "speed"), ("fuel_pct", 10, 9, "fuel"),
    ("engine_temp_c", 105, 106, "heat"), ("battery_voltage_v", 14, 11, "gaussian_v1"),
])
def test_boundaries(field: str, boundary: float, fault: float, kind: str) -> None:
    event = simulate(ticks=1)[0]
    assert kind not in {a.kind for a in detect(event.model_copy(update={field: boundary}))}
    assert kind in {a.kind for a in detect(event.model_copy(update={field: fault}))}


def test_missing_features() -> None:
    event = simulate(ticks=1)[0].model_copy(update={"engine_temp_c": None, "fuel_pct": 0})
    assert [a.kind for a in detect(event)] == ["fuel"]


def test_evaluation() -> None:
    result = evaluate()
    assert result == evaluate()
    for tp, fp, fn, tn in result.values():
        assert tp + fn == 200 and fp + tn == 1800 and tp > 0
