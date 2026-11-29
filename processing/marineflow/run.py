"""The only entry point.

    spark-submit <flags> /opt/spark/processing/marineflow/run.py <stream> [<stream> ...]
    spark-submit <flags> /opt/spark/processing/marineflow/run.py backfill silver_positions|silver_metadata [--date YYYY-MM-DD]
    spark-submit <flags> /opt/spark/processing/marineflow/run.py maintain [--once]
    spark-submit <flags> /opt/spark/processing/marineflow/run.py convert bronze

with PYTHONPATH=/opt/spark/processing. One stream per process is the default; several names share
one process (and one failure domain) only where memory is short.

Stopping: a stream stops cleanly, between two micro-batches, once the marker file
<STOP_MARKER_DIR>/<stream>.stop exists, or on SIGTERM; the process then exits 0. A stream whose
marker already exists at start-up is not started at all, so a container restarted after a clean
stop exits again at once. Removing the marker is up to whoever created it. A failing query exits
non-zero, so the container is restarted and resumes from its checkpoint.

`maintain` runs the lake maintenance (maintenance/lake.py) every hour, or once with --once; it stops
the same way, with the marker lake_maintenance.stop, between two cycles. `convert bronze` turns the
Bronze Parquet tables into Delta tables in place, once (re-running it skips what is converted);
run it with every Bronze writer stopped.
"""
import argparse
import os
import signal
import sys
import time
from pathlib import Path

POLL_SECONDS = 1.0
DRAIN_TIMEOUT_SECONDS = 120.0
MAINTENANCE_INTERVAL_SECONDS = 3600.0


def _use_package_imports():
    """`spark-submit .../marineflow/run.py` puts this folder first on sys.path, where logging.py
    and io/ would shadow the standard library modules of the same name."""
    here = Path(__file__).resolve().parent
    sys.path[:] = [p for p in sys.path if Path(p or ".").resolve() != here]
    if str(here.parent) not in sys.path:
        sys.path.insert(0, str(here.parent))


def parse_args(argv, stream_names, backfill_names):
    if argv[:1] == ["backfill"]:
        parser = argparse.ArgumentParser(prog="run.py backfill", description="Rebuild Silver from Bronze Parquet.")
        parser.add_argument("stream", choices=sorted(backfill_names))
        parser.add_argument("--date", default=None, help="one partition_date, YYYY-MM-DD (default: all of Bronze)")
        args = parser.parse_args(argv[1:])
        return argparse.Namespace(mode="backfill", streams=[args.stream], date=args.date)
    if argv[:1] == ["maintain"]:
        parser = argparse.ArgumentParser(prog="run.py maintain", description="OPTIMIZE and VACUUM the Delta tables.")
        parser.add_argument("--once", action="store_true", help="one cycle, then exit (default: every hour)")
        args = parser.parse_args(argv[1:])
        return argparse.Namespace(mode="maintain", streams=[], once=args.once)
    if argv[:1] == ["convert"]:
        parser = argparse.ArgumentParser(prog="run.py convert", description="Convert Parquet tables to Delta in place.")
        parser.add_argument("layer", choices=["bronze"])
        parser.parse_args(argv[1:])
        return argparse.Namespace(mode="convert", streams=[])
    parser = argparse.ArgumentParser(prog="run.py", description="Run MarineFlow streams by name.")
    parser.add_argument("streams", nargs="+", choices=sorted(stream_names))
    args = parser.parse_args(argv)
    return argparse.Namespace(mode="stream", streams=list(dict.fromkeys(args.streams)), date=None)


def marker_path(marker_dir, stream):
    return os.path.join(marker_dir, stream + ".stop")


def stop_requested(marker_dir, stream):
    return os.path.exists(marker_path(marker_dir, stream))


class Shutdown:
    """Set by SIGTERM (docker stop): every stream then stops as if its marker existed."""

    def __init__(self):
        self.requested = False

    def install(self):
        signal.signal(signal.SIGTERM, self._handle)

    def _handle(self, signum, frame):
        self.requested = True


def drain_and_stop(query, timeout=DRAIN_TIMEOUT_SECONDS, poll=POLL_SECONDS, clock=time.monotonic, sleep=time.sleep):
    """Stop the query between micro-batches: a batch cut after its write and before its commit is
    replayed. After the timeout it is stopped anyway."""
    deadline = clock() + timeout
    while query.status["isTriggerActive"] and clock() < deadline:
        sleep(poll)
    query.stop()


def supervise(queries, should_stop, log, poll=POLL_SECONDS, stop=drain_and_stop):
    """Wait until every query has ended. A failed query raises (awaitTermination re-raises its error)."""
    running = dict(queries)
    while running:
        for name, query in list(running.items()):
            if query.awaitTermination(poll):
                del running[name]
            elif should_stop(name):
                log.info("stop requested, stopping between micro-batches", stream=name)
                stop(query)
                del running[name]


def wait_or_stop(seconds, should_stop, poll=POLL_SECONDS, clock=time.monotonic, sleep=time.sleep):
    """Sleep up to `seconds`; return True as soon as a stop is requested."""
    deadline = clock() + seconds
    while clock() < deadline:
        if should_stop():
            return True
        sleep(poll)
    return should_stop()


def maintain(spark, cfg, once, should_stop, log, interval=MAINTENANCE_INTERVAL_SECONDS):
    from marineflow.config import LAKE_MAINTENANCE
    from marineflow.maintenance import lake as maintenance

    state = maintenance.VacuumState(os.path.join(cfg.stop_marker_dir, LAKE_MAINTENANCE + ".state"))
    while True:
        maintenance.run_cycle(spark, cfg, state, log)
        log.info("maintenance cycle complete", once=once)
        if once or wait_or_stop(interval, should_stop):
            return


def _session(names, cfg, streams):
    from marineflow.spark import build_session

    extra = {}
    for name in names:
        extra.update(streams[name].SPARK_CONF)
    if not names:
        app_name = "MarineFlow-Lake-Maintenance"
    elif len(names) == 1:
        app_name = streams[names[0]].APP_NAME
    else:
        app_name = "MarineFlow-" + "-".join(names)
    return build_session(app_name, cfg.spark_master, extra)


def main(argv=None):
    from marineflow import config
    from marineflow.logging import configure, get_logger
    from marineflow.streams import BACKFILLS, STREAMS

    configure()
    log = get_logger("run")
    args = parse_args(sys.argv[1:] if argv is None else argv, STREAMS, BACKFILLS)
    try:
        config.validate(args.streams or [config.LAKE_MAINTENANCE])
    except config.ConfigError as error:
        log.error(str(error))
        return 1
    cfg = config.load()

    if args.mode == "stream":
        stopped = [n for n in args.streams if stop_requested(cfg.stop_marker_dir, n)]
        if stopped:
            log.info("stop marker present, not starting", streams=stopped)
        names = [n for n in args.streams if n not in stopped]
        if not names:
            return 0
    elif args.mode == "maintain" and stop_requested(cfg.stop_marker_dir, config.LAKE_MAINTENANCE):
        log.info("stop marker present, not starting", streams=[config.LAKE_MAINTENANCE])
        return 0
    else:
        names = args.streams

    shutdown = Shutdown()
    shutdown.install()
    spark = _session(names, cfg, STREAMS)
    try:
        if args.mode == "backfill":
            rows = BACKFILLS[names[0]].backfill(spark, cfg, args.date)
            log.info("backfill complete", stream=names[0], partition_date=args.date, rows_written=rows)
            return 0
        if args.mode == "convert":
            from marineflow.maintenance import lake as maintenance
            maintenance.convert_bronze(spark, cfg, log)
            return 0
        if args.mode == "maintain":
            maintain(spark, cfg, args.once,
                     lambda: shutdown.requested or stop_requested(cfg.stop_marker_dir, config.LAKE_MAINTENANCE), log)
            log.info("lake maintenance stopped cleanly")
            return 0
        queries = {name: STREAMS[name].start(spark, cfg) for name in names}
        log.info("streams started", streams=names, stop_marker_dir=cfg.stop_marker_dir)
        supervise(queries, lambda n: shutdown.requested or stop_requested(cfg.stop_marker_dir, n), log)
        log.info("streams stopped cleanly", streams=names)
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    _use_package_imports()
    sys.exit(main())
