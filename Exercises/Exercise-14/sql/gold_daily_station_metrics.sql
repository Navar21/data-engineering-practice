SELECT 
  ride_date,
  start_station_name,
  COUNT(*) AS rides,
  ROUND(AVG(duration_seconds) / 60.0, 2) AS avg_duration_minutes,
  COUNT(
    CASE WHEN member_casual = 'member' THEN 1 END
  ) AS member_rides
FROM silver_trips
WHERE is_valid = TRUE
AND start_station_name IS NOT NULL
GROUP BY ride_date, start_station_name
ORDER BY ride_date;