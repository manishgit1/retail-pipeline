#!/bin/bash
# Submit the Spark job to the Spark Master container

docker exec spark-master spark-submit \
  --master spark://spark-master:7077 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.apache.kafka:kafka-clients:3.5.0,org.postgresql:postgresql:42.6.0,com.google.cloud.spark:spark-bigquery-with-dependencies_2.12:0.35.0 \
  --driver-memory 1G \
  --executor-memory 1G \
  /opt/bitnami/spark/work/etl_job.py
