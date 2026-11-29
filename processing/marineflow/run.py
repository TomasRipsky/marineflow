"""The only entry point.

    spark-submit <flags> /opt/spark/processing/marineflow/run.py <stream> [<stream> ...]
    spark-submit <flags> /opt/spark/processing/marineflow/run.py backfill silver_positions|silver_metadata [--date YYYY-MM-DD]

with PYTHONPATH=/opt/spark/processing. One stream per process is the default; several names share
one process (and one failure domain) only where memory is short.

Stopping: a stream stops cleanly, between two micro-batches, once the marker file
<STOP_MARKER_DIR>/<stream>.stop exists, or on SIGTERM; the process then exits 0. A stream whose
marker already exists at start-up is not started at all, so a container restarted after a clean
stop exits again at once. Removing the marker is up to whoever created it. A failing query exits
non-zero, so the container is restarted and resumes from its checkpoint.
"""
import argparse
import os
import signal
import sys
import time
from pathlib import Path

POLL_SECONDS = 1.0
DRAIN_TIMEOUT_SECONDS = 120.0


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


def _session(names, cfg, streams):
    from marineflow.spark import build_session

    extra = {}
    for name in names:
        extra.update(streams[name].SPARK_CONF)
    app_name = streams[names[0]].APP_NAME if len(names) == 1 else "MarineFlow-" + "-".join(names)
    return build_session(app_name, cfg.spark_master, extra)


def main(argv=None):
    from marineflow import config
    from marineflow.logging import configure, get_logger
    from marineflow.streams import BACKFILLS, STREAMS

    configure()
    log = get_logger("run")
    args = parse_args(sys.argv[1:] if argv is None else argv, STREAMS, BACKFILLS)
    try:
        config.validate(args.streams)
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
