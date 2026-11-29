"""Registry of the streams run.py can start, by name."""
from marineflow.streams import bronze_metadata, bronze_positions, hot_alerts, silver_metadata, silver_positions

STREAMS = {module.NAME: module for module in
           (bronze_positions, bronze_metadata, silver_positions, silver_metadata, hot_alerts)}
BACKFILLS = {name: module for name, module in STREAMS.items() if hasattr(module, "backfill")}
