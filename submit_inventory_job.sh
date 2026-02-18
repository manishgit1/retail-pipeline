#!/bin/bash
# Submit the Inventory Spark job to the Spark Master container

docker exec spark-master spark-submit \
  --master spark://spark-master:7077 \
  --packages org.postgresql:postgresql:42.6.0,com.google.cloud.spark:spark-bigquery-with-dependencies_2.12:0.35.0 \
  --driver-memory 512m \
  --executor-memory 512m \
  /opt/bitnami/spark/work/inventory_job.py
