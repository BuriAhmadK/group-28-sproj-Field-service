#!/bin/sh
set -eu
exec spark-submit --master "${SPARK_MASTER:-local[4]}" --driver-memory "${SPARK_DRIVER_MEMORY:-2g}" /app/stream_processor/main.py
