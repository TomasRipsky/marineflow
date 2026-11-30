"""The foreachBatch wrapper every GCS-writing stream uses: batch id, idle skip, counts, timing, logs."""
import time
import uuid

from marineflow.logging import get_logger


def new_batch_id():
    return uuid.uuid4().hex[:8]


def foreach_batch(stream, process):
    """Turn process(df, batch_id, epoch_id) -> {count name: value} into a foreachBatch callback.

    batch_id is a fresh lineage id; epoch_id is Spark's, stable across a replay (the Delta txnVersion).

    The input is cached for the length of the batch, because each output re-reads it.
    """
    log = get_logger(stream)

    def callback(df, epoch_id):
        started = time.monotonic()
        df.persist()
        try:
            rows_read = df.count()
            if rows_read == 0:
                log.info("idle, no new messages this cycle", stream=stream, epoch=epoch_id)
                return
            batch_id = new_batch_id()
            log.info("micro-batch started", stream=stream, epoch=epoch_id, batch_id=batch_id, rows_read=rows_read)
            counts = process(df, batch_id, epoch_id)
            log.info("micro-batch complete", stream=stream, epoch=epoch_id, batch_id=batch_id, rows_read=rows_read,
                     duration_ms=int((time.monotonic() - started) * 1000), **counts)
        finally:
            df.unpersist()

    return callback


def write_counted(df, write):
    """Run write(df) unless df is empty; return its row count. df is cached around both actions."""
    df.persist()
    try:
        rows = df.count()
        if rows:
            write(df)
        return rows
    finally:
        df.unpersist()
