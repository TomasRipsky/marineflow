"""Console logging for every stream: structlog, UTC timestamps, INFO and up."""
import logging as stdlib_logging

import structlog


def configure():
    # py4j logs every JVM call at INFO and drowns the stream's own lines.
    stdlib_logging.getLogger("py4j").setLevel(stdlib_logging.WARNING)
    structlog.configure(
        processors=[
            structlog.processors.TimeStamper(fmt="%Y-%m-%d %H:%M:%S", utc=True),
            structlog.processors.add_log_level,
            structlog.dev.ConsoleRenderer(),
        ],
        wrapper_class=structlog.make_filtering_bound_logger(stdlib_logging.INFO),
    )


def get_logger(name):
    return structlog.get_logger(name)
