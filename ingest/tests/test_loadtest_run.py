"""The arithmetic of loadtest/run.py: a wrong percentile would end up on a CV."""

import importlib.util
from pathlib import Path
from types import ModuleType
from typing import Any

import pytest


@pytest.fixture(scope="module")
def run() -> ModuleType:
    path = Path(__file__).resolve().parents[2] / "loadtest" / "run.py"
    spec = importlib.util.spec_from_file_location("loadtest_run", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def histogram(*counts: tuple[str, int]) -> str:
    return "\n".join(f'd_seconds_bucket{{x="1",le="{le}"}} {n}.0' for le, n in counts)


def test_percentiles_are_read_from_the_difference_of_two_histograms(run: Any) -> None:
    before = histogram(("0.1", 1000), ("0.2", 1000), ("1.0", 1000), ("+Inf", 1000))
    after = histogram(("0.1", 1050), ("0.2", 1090), ("1.0", 1100), ("+Inf", 1100))
    # new since then: 50 up to 100 ms, 40 from 100 to 200 ms, 10 from 200 to 1000 ms
    assert run.percentiles(before, after, "d") == {
        "count": 100,
        "p50": 100.0,
        "p95": 600.0,
        "p99": 920.0,
    }


def test_nothing_measured_is_none_and_not_zero(run: Any) -> None:
    text = histogram(("0.1", 5), ("+Inf", 5))
    assert run.percentiles(text, text, "d") is None
    assert run.percentiles(None, None, "d") is None


def test_a_metric_is_matched_by_its_whole_name(run: Any) -> None:
    text = 'lag{partition="0"} 3.0\nlag{partition="1"} 4.0\nlag_max{partition="0"} 9.0\nlag NaN'
    assert run.total(text, "lag") == 7.0
    assert run.total(text, "lag", partition="1") == 4.0


@pytest.mark.parametrize(
    ("text", "expected"),
    [("71.5MiB / 100MiB", 71.5), ("1.5GiB / 4GiB", 1536.0), ("512KiB / 1GiB", 0.5), ("--", 0.0)],
)
def test_docker_memory_text(run: Any, text: str, expected: float) -> None:
    assert run.megabytes(text) == expected
