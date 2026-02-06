# Real-Time Stream Processing with ksqlDB (WSL2)

This document lists **all commands executed so far** during the setup,
verification, and initial usage of the Kafka + ksqlDB environment.

All commands are executed **inside WSL2 (Linux)** unless stated otherwise.

------

## 1. Verify WSL2 Environment (Windows)

```powershell
wsl --list --verbose
Purpose:
Ensure that Ubuntu is running on WSL2 (Version 2).
```

## 2. Enter the Linux Environment (WSL2)

```
wsl
```

**Purpose:**
 Switch from Windows to the Linux environment where the Docker Engine is running.

------

## 3. Verify Docker Inside WSL2

```
docker --version
docker ps
```

**Purpose:**
 Confirm that Docker is installed and accessible inside WSL2.

------

## 4. Navigate to the Project Directory (Linux Filesystem)

```
cd ~/kafka-projects/project-02-ksqldb
pwd
```

**Purpose:**
 Ensure the project is located inside the Linux filesystem
 (`/home/...`) and **not** under `/mnt/d`.

## 5. Start the Kafka + ksqlDB Stack

```
docker-compose up -d
```

**Purpose:**
 Start ZooKeeper, Kafka, ksqlDB Server, and ksqlDB CLI containers
 in detached mode.

## 6. Check Running Containers

```
docker ps
```

**Purpose:**
 Verify that all containers are running and stable
 (no restart loops).

------

## 7. Inspect Container Logs (Optional Troubleshooting)

```
docker logs kafka
docker logs ksqldb-server
```

**Purpose:**
 Inspect logs if a container fails to start or behaves unexpectedly.

------

## 8. Create the Input Kafka Topic

```
docker exec -it kafka kafka-topics \
  --bootstrap-server localhost:9092 \
  --create \
  --topic energy-raw-events \
  --partitions 1 \
  --replication-factor 1
```

**Purpose:**
 Create the **raw input Kafka topic** used by the Python producer.

------

## 9. List Kafka Topics

```
docker exec -it kafka kafka-topics \
  --bootstrap-server localhost:9092 \
  --list
```

**Purpose:**
 Verify that the input topic was created successfully.



## 10. Enter the ksqlDB CLI Container

```
docker exec -it ksqldb-cli bash
```

**Purpose:**
 Open an interactive shell inside the ksqlDB CLI container.



## 11. Connect to the ksqlDB Server

```
ksql http://ksqldb-server:8088
```

**Purpose:**
 Connect the ksqlDB CLI to the running ksqlDB server.



## 12. Verify Kafka Visibility in ksqlDB

```
SHOW TOPICS;
```

**Purpose:**
 Confirm that ksqlDB can see Kafka topics
 (including `energy-raw-events`).



## 13. Create the Raw Events Stream

```
CREATE STREAM energy_raw_events (
  device_id STRING,
  timestamp BIGINT,
  power_usage DOUBLE,
  status STRING
)
WITH (
  KAFKA_TOPIC = 'energy-raw-events',
  VALUE_FORMAT = 'JSON',
  TIMESTAMP = 'timestamp'
);
```

**Purpose:**
 Define a ksqlDB stream over the raw Kafka topic
 and explicitly configure **event-time processing**.



## 14. Verify Stream Creation

```
SHOW STREAMS;
DESCRIBE ENERGY_RAW_EVENTS;
```

**Purpose:**
 Validate stream existence, schema, value format,
 and event-time configuration.

## 15. Run the Python Producer

```bash
python producer/producer.py
Purpose:
Generate real-time JSON events and publish them to the
energy-raw-events Kafka topic.


```

------

## 16. Consume Stream Data in Real Time (ksqlDB)

```
SELECT * FROM ENERGY_RAW_EVENTS EMIT CHANGES;
```

**Purpose:**
 Continuously consume and display incoming events from Kafka
 using a ksqlDB continuous query.

------

## 17. Create Clean Stream (Data Validation & Filtering)

```
CREATE STREAM energy_clean
WITH (
  KAFKA_TOPIC = 'energy-clean',
  VALUE_FORMAT = 'JSON'
) AS
SELECT
  device_id,
  timestamp,
  power_usage,
  status
FROM ENERGY_RAW_EVENTS
WHERE power_usage IS NOT NULL
  AND power_usage >= 0
  AND device_id IS NOT NULL
  AND status IN ('OK', 'WARN')
EMIT CHANGES;
```

**Purpose:**
 Create a clean, validated stream from raw events by filtering out
 invalid records before downstream analytics and aggregations.

------

## 18. Verify Clean Stream

```
SHOW STREAMS;
DESCRIBE ENERGY_CLEAN;
```

**Purpose:**
 Confirm that the clean stream was created successfully
 and validate its schema and configuration.

------

## 19. Consume Clean Stream in Real Time

```
SELECT * FROM ENERGY_CLEAN EMIT CHANGES;
```

**Purpose:**
 Continuously consume and observe validated events
 flowing through the clean stream in real time.

```

```

------

## **20. Create Aggregated Table (Average Power Usage per Device)**

```
CREATE TABLE energy_usage_by_device AS
SELECT
  device_id,
  AVG(power_usage) AS avg_power_usage
FROM ENERGY_CLEAN
GROUP BY device_id
EMIT CHANGES;
```

**Purpose:**
 Create a **materialized table** that maintains the real-time
 average power usage per device based on validated events.

------

## **21. Verify Aggregated Table**

```
SHOW TABLES;
DESCRIBE ENERGY_USAGE_BY_DEVICE;
```

**Purpose:**
 Confirm that the aggregation table was created successfully
 and validate its schema and update behavior.

------

## **22. Consume Aggregated Results in Real Time**

```
SELECT * FROM ENERGY_USAGE_BY_DEVICE EMIT CHANGES;
```

**Purpose:**
 Continuously observe real-time updates to the average
 power usage per device as new events arrive.

------

## 23. Create Windowed Aggregation (1-Minute Average)

```sql
CREATE TABLE energy_usage_by_device_1m AS
SELECT
  device_id,
  AVG(power_usage) AS avg_power_usage
FROM ENERGY_CLEAN
WINDOW TUMBLING (SIZE 1 MINUTE)
GROUP BY device_id
EMIT CHANGES;
Purpose:
Compute time-based average power usage per device using
event-time tumbling windows.


```

------

## 24. Consume Windowed Aggregation in Real Time

```
SELECT * FROM ENERGY_USAGE_BY_DEVICE_1M EMIT CHANGES;
```

**Purpose:**
 Observe real-time updates of windowed aggregation results.

```

```

------

## 25. Create Alert Table (High Power Usage)

```
CREATE TABLE energy_alerts AS
SELECT
  device_id,
  WINDOWSTART AS window_start,
  WINDOWEND   AS window_end,
  AVG(power_usage) AS avg_power_usage,
  'HIGH_POWER_USAGE' AS alert_type
FROM ENERGY_CLEAN
WINDOW TUMBLING (SIZE 1 MINUTE)
GROUP BY device_id
HAVING AVG(power_usage) > 80
EMIT CHANGES;
```

**Purpose:**
 Create a **windowed alert table** that detects devices with
 average power usage greater than a defined threshold
 within 1-minute tumbling windows.

This table continuously evaluates incoming events and
 materializes alert states in real time.



------

## 26. Verify Alert Table Creation

```
SHOW TABLES;
DESCRIBE ENERGY_ALERTS;
```

**Purpose:**
 Confirm that the alert table was created successfully,
 verify its schema, window configuration, and key structure.

------

## 27. Consume Alerts in Real Time

```
SELECT * FROM ENERGY_ALERTS EMIT CHANGES;
```

**Purpose:**
 Continuously observe real-time alert updates as devices
 exceed the defined power usage threshold.

Alerts are updated dynamically per `(device_id, window)` pair.

------

## Notes on Alert Semantics

- `ENERGY_ALERTS` is a **windowed TABLE**, not a STREAM
- Each row represents the **current alert state** for a device within a window
- Values are **updated**, not endlessly appended
- Window boundaries are defined using **event time**