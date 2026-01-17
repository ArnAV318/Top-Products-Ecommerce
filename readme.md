# CDC Pipeline: MySQL → Kafka → HDFS (Batch Ready)

This project sets up a Change Data Capture (CDC) pipeline using Debezium to stream changes from MySQL to Kafka, and then sinks the data to HDFS (or compatible storage) in Parquet format. This enables efficient batch processing on the ingested data.

## Architecture Overview

1. **MySQL**: Source database with CDC enabled.
2. **Debezium**: Captures changes from MySQL and streams them to Kafka topics.
3. **Kafka Connect**: Manages connectors for Debezium (source) and HDFS/Parquet (sink).
4. **HDFS/S3**: Destination for batch analytics (Parquet files).

## Prerequisites

- [Docker](https://www.docker.com/get-started)
- [Docker Compose](https://docs.docker.com/compose/)
- [curl](https://curl.se/)
- [jq](https://stedolan.github.io/jq/) (for pretty-printing JSON)

## Quick Start

### 1. Start the Pipeline

Bring up all services (MySQL, Kafka, Kafka Connect, etc.):

```sh
docker-compose down && docker-compose up -d
```

### 2. Register the MySQL Source Connector (Debezium)

This sets up Debezium to capture changes from MySQL and stream them to Kafka.

```sh
curl --http1.1 -i --max-time 120 \
	-H "Content-Type: application/json" \
	-H "Expect:" \
	--data-binary @mysql-orders.json \
	http://127.0.0.1:8083/connectors
```

### 3. Register the Parquet Sink Connector

This connector writes data from Kafka topics to HDFS/S3 in Parquet format for batch jobs.

```sh
curl -i -X POST -H "Content-Type: application/json" -d @parquet-sink.json http://127.0.0.1:8083/connectors
```

### 4. Verify the Sink Connector is Running

Check the status of the Parquet sink connector:

```sh
curl -s http://127.0.0.1:8083/connectors/parquet-sink-connector/status | jq
```

You should see a status of `"RUNNING"`.

## Files

- `docker-compose.yml`: Defines all services (MySQL, Kafka, Kafka Connect, etc.)
- `mysql-orders.json`: Debezium MySQL source connector configuration
- `parquet-sink.json`: Parquet sink connector configuration
- `connect-plugins/`: Contains required Kafka Connect plugins (e.g., S3, HDFS, Parquet)

## Notes

- Ensure the connector configs (`mysql-orders.json`, `parquet-sink.json`) are properly set for your environment (database credentials, topic names, HDFS/S3 endpoints, etc.).
- The pipeline can be extended to other sinks (e.g., S3, GCS) by changing the connector configuration.
- For production, secure your services and use persistent storage.

## Batch Processing

Once data lands in HDFS/S3 as Parquet, you can run batch jobs using Spark, Hive, or other analytics engines.

---
For more details, see the documentation in the `connect-plugins` directory or the official [Debezium](https://debezium.io/) and [Kafka Connect](https://docs.confluent.io/platform/current/connect/index.html) docs.
