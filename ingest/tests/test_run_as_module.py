"""`python -m skystream_ingest.db_writer` loads that file under the name __main__. When another
module then imports skystream_ingest.db_writer, Python loads it a second time, and every class in
it exists twice: `except StoreUnavailable` in one copy does not catch the StoreUnavailable raised
by the other. That is how a stopped database crashed the db-writer although its retry tests passed
(found by loadtest/run.py resilience). So each service only starts the normally imported copy."""

import importlib
import runpy

import pytest

SERVICES = ["alert_writer", "collector", "db_writer", "detector_service", "state_cache"]


@pytest.mark.parametrize("name", SERVICES)
@pytest.mark.filterwarnings("ignore:.*found in sys.modules.*:RuntimeWarning")
def test_the_service_runs_the_imported_module_not_a_second_copy(
    name: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    module = importlib.import_module(f"skystream_ingest.{name}")
    monkeypatch.setattr(module, "main", lambda: 42)
    with pytest.raises(SystemExit) as stopped:
        runpy.run_module(f"skystream_ingest.{name}", run_name="__main__")
    assert stopped.value.code == 42
