SELECT
    location.location_id,
    alert.device_id AS fridge_id,
    dim_time.full_date,
    dim_time.hour,
    COUNT(DISTINCT alert.episode_id) AS excursion_episodes,
    COUNT(*) FILTER (WHERE alert.severity = 'warning') AS warning_events,
    COUNT(*) FILTER (WHERE alert.severity = 'critical') AS critical_events
FROM fact_alert AS alert
JOIN dim_location AS location
    ON location.location_id = alert.location_id
JOIN dim_device AS device
    ON device.device_id = alert.device_id
JOIN dim_time
    ON dim_time.time_key = alert.time_key
WHERE device.device_type = 'medicine_fridge'
  AND alert.severity IN ('warning', 'critical')
  AND alert.event_time >= CURRENT_TIMESTAMP - INTERVAL '7 days'
GROUP BY location.location_id, alert.device_id, dim_time.full_date, dim_time.hour
ORDER BY excursion_episodes DESC, critical_events DESC,
    dim_time.full_date DESC, dim_time.hour DESC;
