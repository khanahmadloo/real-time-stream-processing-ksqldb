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