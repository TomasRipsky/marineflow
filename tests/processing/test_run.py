"""run.py without Spark: arguments, the stop marker (at start-up and while running), the stop drain."""
import signal

import pytest

from marineflow import run
from marineflow.streams import BACKFILLS, STREAMS


class Log:
    def __init__(self):
        self.lines = []

    def info(self, event, **fields):
        self.lines.append((event, fields))

    error = info


class FakeQuery:
    def __init__(self, ends_after=None, active_polls=0):
        self.polls, self.ends_after, self.stopped = 0, ends_after, False
        self.active_polls = active_polls

    def awaitTermination(self, timeout):
        self.polls += 1
        return self.ends_after is not None and self.polls >= self.ends_after

    @property
    def status(self):
        self.active_polls -= 1
        return {"isTriggerActive": self.active_polls >= 0}

    def stop(self):
        self.stopped = True


def test_c1_stream_names():
    assert sorted(STREAMS) == ["bronze_metadata", "bronze_positions", "hot_alerts", "silver_metadata",
                               "silver_positions"]
    assert sorted(BACKFILLS) == ["silver_metadata", "silver_positions"]
    assert all(STREAMS[name].NAME == name for name in STREAMS)


def test_parse_stream_args():
    args = run.parse_args(["silver_positions", "silver_positions", "hot_alerts"], STREAMS, BACKFILLS)
    assert (args.mode, args.streams) == ("stream", ["silver_positions", "hot_alerts"])
    with pytest.raises(SystemExit):
        run.parse_args(["nope"], STREAMS, BACKFILLS)


def test_parse_backfill_args():
    args = run.parse_args(["backfill", "silver_metadata", "--date", "2026-11-01"], STREAMS, BACKFILLS)
    assert (args.mode, args.streams, args.date) == ("backfill", ["silver_metadata"], "2026-11-01")
    with pytest.raises(SystemExit):
        run.parse_args(["backfill", "bronze_positions"], STREAMS, BACKFILLS)


def test_marker_path_is_the_c1_contract(tmp_path):
    assert run.marker_path("/opt/spark/run", "hot_alerts") == "/opt/spark/run/hot_alerts.stop"
    assert not run.stop_requested(str(tmp_path), "hot_alerts")
    (tmp_path / "hot_alerts.stop").touch()
    assert run.stop_requested(str(tmp_path), "hot_alerts")


def test_existing_marker_at_startup_exits_0_before_spark(tmp_path, monkeypatch):
    (tmp_path / "silver_positions.stop").touch()
    monkeypatch.setenv("STOP_MARKER_DIR", str(tmp_path))
    monkeypatch.setenv("GCS_BUCKET", "bucket")
    monkeypatch.setenv("GCP_PROJECT_ID", "project")
    monkeypatch.setattr(run, "_session", lambda *a: pytest.fail("a SparkSession must not be created"))
    assert run.main(["silver_positions"]) == 0


def test_missing_config_exits_1_before_spark(monkeypatch):
    for name in ("GCS_BUCKET", "GCP_PROJECT_ID", "OUTPUT_ROOT", "CHECKPOINT_ROOT"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(run, "_session", lambda *a: pytest.fail("a SparkSession must not be created"))
    assert run.main(["bronze_positions"]) == 1


def test_supervise_stops_a_stream_when_asked():
    query, stopped = FakeQuery(), []
    run.supervise({"a": query}, should_stop=lambda name: query.polls >= 3, log=Log(), poll=0,
                  stop=stopped.append)
    assert stopped == [query]


def test_supervise_returns_when_queries_end_by_themselves():
    queries = {"a": FakeQuery(ends_after=1), "b": FakeQuery(ends_after=2)}
    run.supervise(queries, should_stop=lambda name: False, log=Log(), poll=0, stop=pytest.fail)


def test_supervise_lets_a_query_failure_propagate():
    class Failed(FakeQuery):
        def awaitTermination(self, timeout):
            raise RuntimeError("query failed")

    with pytest.raises(RuntimeError):
        run.supervise({"a": Failed()}, should_stop=lambda name: False, log=Log(), poll=0)


def test_drain_waits_for_the_running_batch_then_stops():
    query = FakeQuery(active_polls=2)
    run.drain_and_stop(query, timeout=10, poll=0, sleep=lambda s: None)
    assert query.stopped and query.active_polls < 0


def test_drain_gives_up_after_the_timeout():
    query, now = FakeQuery(active_polls=10 ** 6), iter(range(10 ** 6))
    run.drain_and_stop(query, timeout=5, poll=0, clock=lambda: next(now), sleep=lambda s: None)
    assert query.stopped


def test_sigterm_requests_a_clean_stop():
    shutdown = run.Shutdown()
    previous = signal.getsignal(signal.SIGTERM)
    try:
        shutdown.install()
        signal.raise_signal(signal.SIGTERM)
    finally:
        signal.signal(signal.SIGTERM, previous)
    assert shutdown.requested


def test_parse_maintain_and_convert_args():
    assert run.parse_args(["maintain"], STREAMS, BACKFILLS).once is False
    assert run.parse_args(["maintain", "--once"], STREAMS, BACKFILLS).once is True
    assert run.parse_args(["convert", "bronze"], STREAMS, BACKFILLS).mode == "convert"
    with pytest.raises(SystemExit):
        run.parse_args(["convert", "silver"], STREAMS, BACKFILLS)


def test_maintenance_marker_at_startup_exits_0_before_spark(tmp_path, monkeypatch):
    (tmp_path / "lake_maintenance.stop").touch()
    monkeypatch.setenv("STOP_MARKER_DIR", str(tmp_path))
    monkeypatch.setenv("GCS_BUCKET", "bucket")
    monkeypatch.setattr(run, "_session", lambda *a: pytest.fail("a SparkSession must not be created"))
    assert run.main(["maintain"]) == 0


def test_wait_or_stop_returns_early_on_a_stop():
    now = iter(range(10 ** 6))
    assert run.wait_or_stop(100, lambda: True, poll=0, clock=lambda: next(now), sleep=lambda s: None)
    assert not run.wait_or_stop(3, lambda: False, poll=0, clock=lambda: next(now), sleep=lambda s: None)
