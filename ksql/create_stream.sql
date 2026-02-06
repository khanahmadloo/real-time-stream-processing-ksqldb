-- Create a stream over the raw Kafka topic
-- This stream represents incoming sensor events in real time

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