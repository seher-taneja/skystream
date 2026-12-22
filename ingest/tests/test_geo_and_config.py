import pytest

from skystream_ingest.config import ConfigError, OpenSkyConfig
from skystream_ingest.geo import BoundingBox

SECRET = "super-secret-value"


def box(lat_span: float, lon_span: float) -> BoundingBox:
    return BoundingBox(lamin=0.0, lomin=0.0, lamax=lat_span, lomax=lon_span)


@pytest.mark.parametrize(
    ("lat_span", "lon_span", "cost"),
    [(5, 5, 1), (4, 6, 1), (5, 5.2, 2), (10, 10, 2), (10, 10.1, 3), (20, 20, 3), (20, 20.1, 4)],
)
def test_credit_cost_follows_the_area_table(lat_span: float, lon_span: float, cost: int) -> None:
    assert box(lat_span, lon_span).credit_cost == cost


def test_default_focus_box_is_exactly_25_square_degrees_and_costs_one_credit() -> None:
    focus = OpenSkyConfig(client_id="id", client_secret=SECRET).focus
    assert focus.area_sq_deg == 25.0
    assert focus.credit_cost == 1


def test_box_parameters_use_opensky_names() -> None:
    assert BoundingBox(29.5, -99.5, 34.5, -94.5).as_params() == {
        "lamin": "29.5",
        "lomin": "-99.5",
        "lamax": "34.5",
        "lomax": "-94.5",
    }


@pytest.mark.parametrize(
    "args",
    [(10, 0, 5, 5), (0, 10, 5, 5), (-91, 0, 5, 5), (0, -181, 5, 5), (0, 0, 91, 5), (0, 0, 5, 181)],
)
def test_invalid_boxes_are_rejected(args: tuple[float, float, float, float]) -> None:
    with pytest.raises(ValueError, match="bounding box"):
        BoundingBox(*args)


def test_config_from_env_uses_defaults() -> None:
    config = OpenSkyConfig.from_env(
        {"OPENSKY_CLIENT_ID": "my-client", "OPENSKY_CLIENT_SECRET": SECRET}
    )
    assert config.client_id == "my-client"
    assert config.world_interval_s == 150.0
    assert config.focus_interval_s == 60.0
    assert config.credit_reset_utc_hour == 0
    assert config.focus == BoundingBox(29.5, -99.5, 34.5, -94.5)


def test_config_reads_focus_box_and_intervals_from_env() -> None:
    config = OpenSkyConfig.from_env(
        {
            "OPENSKY_CLIENT_ID": "x",
            "OPENSKY_CLIENT_SECRET": SECRET,
            "OPENSKY_FOCUS_LAMIN": "40",
            "OPENSKY_FOCUS_LAMAX": "42",
            "OPENSKY_FOCUS_LOMIN": "-75",
            "OPENSKY_FOCUS_LOMAX": "-72",
            "OPENSKY_WORLD_INTERVAL_S": "300",
            "OPENSKY_FOCUS_INTERVAL_S": "90",
            "OPENSKY_CREDIT_RESET_UTC_HOUR": "6",
        }
    )
    assert config.focus == BoundingBox(40, -75, 42, -72)
    assert config.world_interval_s == 300.0
    assert config.focus_interval_s == 90.0
    assert config.credit_reset_utc_hour == 6


def test_missing_credentials_name_the_variables_but_never_a_value() -> None:
    with pytest.raises(ConfigError) as info:
        OpenSkyConfig.from_env({})
    message = str(info.value)
    assert "OPENSKY_CLIENT_ID" in message
    assert "OPENSKY_CLIENT_SECRET" in message


def test_bad_number_is_a_config_error_that_names_the_variable() -> None:
    env = {"OPENSKY_CLIENT_ID": "x", "OPENSKY_CLIENT_SECRET": SECRET, "OPENSKY_FOCUS_LAMIN": "abc"}
    with pytest.raises(ConfigError, match="OPENSKY_FOCUS_LAMIN"):
        OpenSkyConfig.from_env(env)


def test_bad_interval_and_hour_are_rejected() -> None:
    base = {"OPENSKY_CLIENT_ID": "x", "OPENSKY_CLIENT_SECRET": SECRET}
    with pytest.raises(ConfigError, match="OPENSKY_FOCUS_INTERVAL_S"):
        OpenSkyConfig.from_env(base | {"OPENSKY_FOCUS_INTERVAL_S": "0"})
    with pytest.raises(ConfigError, match="OPENSKY_CREDIT_RESET_UTC_HOUR"):
        OpenSkyConfig.from_env(base | {"OPENSKY_CREDIT_RESET_UTC_HOUR": "24"})


def test_secret_never_appears_in_repr_or_str() -> None:
    config = OpenSkyConfig(client_id="id", client_secret=SECRET)
    assert SECRET not in repr(config)
    assert SECRET not in str(config)
