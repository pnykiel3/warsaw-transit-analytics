# Warsaw Transit Analytics

## Overview

Real-time streaming pipeline ingesting live Warsaw public transit GPS telemetry via Kafka and Apache Spark. Enriches vehicle coordinates against static GTFS stops using WGS84 geodesic spatial joins (`50m` radius) to classify live `AT_STOP` / `IN_TRANSIT` states, writing concurrently to Redis for low-latency state lookup and Delta Lake for partitioned historical storage.

## Stack

- **Language & Build:** Scala, Java 17, sbt
- **Compute & Storage:** Apache Spark Structured Streaming, Delta Lake (`delta-spark`), Parquet, GeographicLib
- **Messaging & State:** Apache Kafka, Redis (`Jedis` pipelined writes)

## Run

1. Start Kafka (`localhost:9092`) and Redis (`localhost:6379`).
2. Ensure `data/parquet/stops` exists (run `GtfsBatchProcessor` if needed).
3. Start stream processor:
   ```bash
   sbt run # select GpsStreamingProcessor
   ```
4. Start GPS producer in a second shell:
    ```bash
    sbt run # select GpsKafkaProducer
   ```