#!/usr/bin/env bash
# Run the new stream layout: one container per stream (compose profile "streams"), supervised by Docker.
#
#   scripts/streams.sh start  [stream...]   start the streams (all five and lake_maintenance by default)
#   scripts/streams.sh stop   [stream...]   graceful stop: stop marker, wait for the batch to commit, stop the container
#   scripts/streams.sh status               state, restarts, OOM kills and memory of every stream
#   scripts/streams.sh logs   [stream]      follow one stream's log (all of them without a name)
#
# Streams: bronze_positions silver_positions bronze_metadata silver_metadata hot_alerts, plus lake_maintenance
# (service lake-maintenance: hourly OPTIMIZE, daily VACUUM of the Delta tables; same stop marker protocol)
#
# A stream never starts while the old job of the same role (scripts/jobs.sh) is running, and jobs.sh refuses the
# reverse: two processes on one checkpoint corrupt it.
#
# Environment (all optional):
#   STOP_TIMEOUT=120    seconds to wait for a stream to exit after its stop marker, before a forced stop
set -euo pipefail

STOP_TIMEOUT="${STOP_TIMEOUT:-120}"
MARKER_DIR=/opt/spark/run

ALL_STREAMS=(bronze_positions silver_positions bronze_metadata silver_metadata hot_alerts)
MAINTENANCE=lake_maintenance
ALL_SERVICES=("${ALL_STREAMS[@]}" "$MAINTENANCE")

compose() { docker compose --profile streams "$@"; }

check_stream() {
  case " ${ALL_SERVICES[*]} " in
    *" $1 "*) ;;
    *) echo "unknown stream: $1 (streams: ${ALL_SERVICES[*]})" >&2; return 1 ;;
  esac
}

service_of()   { if [ "$1" = "$MAINTENANCE" ]; then echo lake-maintenance; else echo "stream-${1//_/-}"; fi; }
container_of() { echo "marineflow-$(service_of "$1")"; }

# The old job with the same role: its container and its script (bronze_positions ran in marineflow-spark-bronze).
old_container_of() { case "$1" in bronze_positions) echo marineflow-spark-bronze ;; *) echo "marineflow-spark-${1//_/-}" ;; esac; }

running()     { docker ps --format '{{.Names}}' | grep -qx "$1"; }
# The JVM's own command line, as in jobs.sh status; the [o] keeps pgrep from matching itself.
old_job_alive() { [ "$1" != "$MAINTENANCE" ] && running "$(old_container_of "$1")" &&
  docker exec "$(old_container_of "$1")" pgrep -f "[o]rg.apache.spark.deploy.SparkSubmit.*spark_streaming/$1.py" >/dev/null 2>&1; }

started_at() { docker inspect "$(container_of "$1")" --format '{{.State.Running}} {{.State.StartedAt}}' 2>/dev/null || echo "false -"; }

streams_or_all() { if [ "$#" -eq 0 ]; then echo "${ALL_SERVICES[@]}"; else echo "$@"; fi; }

start_stream() {
  local stream="$1"
  if old_job_alive "$stream"; then
    echo "  $stream: the old job is running in $(old_container_of "$stream"); stop it first (scripts/jobs.sh stop)" >&2
    return 1
  fi
  compose up -d "$(service_of "$stream")"
  echo "  $stream: started (log: scripts/streams.sh logs $stream)"
}

# run.py exits 0 between batches once the marker exists; Docker would restart it, so the container is stopped next.
stop_stream() {
  local stream="$1" service before waited=0
  service="$(service_of "$stream")"
  if ! running "$(container_of "$stream")"; then echo "  $stream: not running"; return 0; fi
  before="$(started_at "$stream")"
  docker exec "$(container_of "$stream")" touch "$MARKER_DIR/$stream.stop"
  while [ "$(started_at "$stream")" = "$before" ] && [ "$waited" -lt "$STOP_TIMEOUT" ]; do
    sleep 2; waited=$((waited + 2))
  done
  if [ "$waited" -ge "$STOP_TIMEOUT" ]; then
    echo "  $stream: no graceful exit after ${STOP_TIMEOUT}s; forcing the stop (the last batch may be replayed)" >&2
  fi
  compose stop "$service" >/dev/null
  compose run --rm --no-deps --entrypoint rm "$service" -f "$MARKER_DIR/$stream.stop" >/dev/null
  echo "  $stream: stopped"
}

for_each() {
  local action="$1" stream status=0; shift
  for stream in $(streams_or_all "$@"); do check_stream "$stream"; done
  for stream in $(streams_or_all "$@"); do "$action" "$stream" || status=1; done
  return "$status"
}

cmd_status() {
  local stream c mem
  printf '%-18s %-10s %-9s %-9s %s\n' STREAM STATE RESTARTS OOMKILLED MEMORY
  for stream in "${ALL_SERVICES[@]}"; do
    c="$(container_of "$stream")"
    if ! docker inspect "$c" >/dev/null 2>&1; then printf '%-18s %s\n' "$stream" "not created"; continue; fi
    mem=-
    if running "$c"; then mem="$(docker stats --no-stream --format '{{.MemUsage}}' "$c" | cut -d/ -f1)"; fi
    printf '%-18s %-10s %-9s %-9s %s\n' "$stream" \
      "$(docker inspect "$c" --format '{{.State.Status}}')" \
      "$(docker inspect "$c" --format '{{.RestartCount}}')" \
      "$(docker inspect "$c" --format '{{.State.OOMKilled}}')" "$mem"
  done
}

cmd_logs() {
  [ "$#" -le 1 ] || { echo "usage: $0 logs [stream]" >&2; exit 2; }
  if [ "$#" -eq 0 ]; then compose logs -f --tail 60; return; fi
  check_stream "$1"
  compose logs -f --tail 60 "$(service_of "$1")"
}

case "${1:-}" in
  start)  shift; for_each start_stream "$@" ;;
  stop)   shift; for_each stop_stream "$@" ;;
  status) cmd_status ;;
  logs)   shift; cmd_logs "$@" ;;
  *) sed -n '2,16p' "$0" | sed 's/^# \{0,1\}//'; exit 2 ;;
esac
