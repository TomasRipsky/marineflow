# =============================================================================
# MARINEFLOW — Spark image
# processing/Dockerfile
#
# Bakes the Python deps and the Kafka and Delta Lake jars into the image at build
# time, so no container installs or downloads anything when it starts.
# Shared by every spark-* and stream-* service in docker-compose.yml.
# The base image runs Python 3.8, which caps the pandas/numpy versions pinned in
# spark_streaming/requirements.txt.
# =============================================================================
FROM apache/spark:3.5.0

USER root

COPY spark_streaming/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt && rm /tmp/requirements.txt

# Resolve the packages and their transitive jars once with Spark's own Ivy, then copy into /opt/spark/jars (on
# every driver's classpath) only the jars whose artifact the base image does not already ship.
ARG SPARK_PACKAGES=org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,io.delta:delta-spark_2.12:3.2.0
RUN echo "pass" > /tmp/noop.py \
 && /opt/spark/bin/spark-submit --master "local[1]" --conf spark.jars.ivy=/tmp/ivy --packages "$SPARK_PACKAGES" /tmp/noop.py \
 && for jar in /tmp/ivy/jars/*.jar; do \
      artifact="$(basename "$jar" | sed 's/^[^_]*_//; s/-[0-9][^-]*\.jar$//')"; \
      if ls /opt/spark/jars/"$artifact"-[0-9]*.jar >/dev/null 2>&1; then echo "in base image: $jar"; \
      else cp "$jar" /opt/spark/jars/; fi; \
    done \
 && rm -rf /tmp/ivy /tmp/noop.py
