#!/bin/bash
JARS=/opt/spark-jobs/jars
docker exec spark-master /opt/spark/bin/spark-submit \
  --jars $JARS/spark-sql-kafka-0-10_2.12-3.5.3.jar,$JARS/kafka-clients-3.4.1.jar,$JARS/commons-pool2-2.11.1.jar,$JARS/spark-token-provider-kafka-0-10_2.12-3.5.3.jar,$JARS/hadoop-aws-3.3.4.jar,$JARS/aws-java-sdk-bundle-1.12.262.jar,$JARS/postgresql-42.7.3.jar \
  /opt/spark-jobs/transformation.py
