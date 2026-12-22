from skystream_ingest import ping


def test_ping() -> None:
    assert ping() == "pong"
