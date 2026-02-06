CREATE STREAM energy_alerts AS
SELECT
  device_id,
  WINDOWSTART AS window_start,
  WINDOWEND   AS window_end,
  avg_power_usage,
  'HIGH_POWER_USAGE' AS alert_type
FROM ENERGY_USAGE_BY_DEVICE_1M
WHERE avg_power_usage > 80
EMIT CHANGES;