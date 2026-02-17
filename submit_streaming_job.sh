#!/bin/bash
# Submit the Streaming job to the Spark Master container

docker exec spark-master spark-submit \
  --master spark://spark-master:7077 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.postgresql:postgresql:42.6.0 \
  --driver-memory 1G \
  --executor-memory 1G \
  /opt/bitnami/spark/work/streaming_processor.py
