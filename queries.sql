-- 1. View the latest analytics-ready sensor records
SELECT *
FROM sensor_records
ORDER BY event_timestamp DESC
LIMIT 20;

-- 2. Average temperature by device
SELECT device_id, ROUND(AVG(temperature)::numeric, 2) AS avg_temperature
FROM sensor_records
GROUP BY device_id
ORDER BY device_id;

-- 3. Count records by schema version
SELECT schema_version, COUNT(*) AS total_records
FROM sensor_records
GROUP BY schema_version
ORDER BY schema_version;

-- 4. See detected schema drift
SELECT * FROM schema_changes ORDER BY last_seen DESC;

-- 5. View rejected records
SELECT * FROM dead_letter ORDER BY failed_at DESC;
