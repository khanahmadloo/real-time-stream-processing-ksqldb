-- =========================================================
-- Aggregation: Average power usage per device
-- Purpose:
-- Create a materialized table for real-time analytics
-- =========================================================

CREATE TABLE energy_usage_by_device AS
SELECT
  device_id,
  AVG(power_usage) AS avg_power_usage
FROM ENERGY_CLEAN
GROUP BY device_id
EMIT CHANGES;


-- =========================================================
-- Windowed Aggregation: 1-minute average power usage
-- =========================================================

CREATE TABLE energy_usage_by_device_1m AS
SELECT
  device_id,
  AVG(power_usage) AS avg_power_usage
FROM ENERGY_CLEAN
WINDOW TUMBLING (SIZE 1 MINUTE)
GROUP BY device_id
EMIT CHANGES;
