"""Start-up shared by the foreachBatch streams."""

TRIGGER = "30 seconds"


def start_foreach_batch(df, name, callback, checkpoint):
    """queryName is the stream name: the Grafana metric names depend on it."""
    return (df.writeStream.queryName(name)
            .foreachBatch(callback)
            .option("checkpointLocation", checkpoint)
            .trigger(processingTime=TRIGGER)
            .start())
