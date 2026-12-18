WITH ride_date AS (
    SELECT 
        CAST(
            DATE_TRUNC('month', ride_date) AS DATE
        ) AS ride_month,
        start_station_name,
        end_station_name
    FROM silver_trips
    WHERE is_valid = TRUE
    AND start_station_name IS NOT NULL
    AND end_station_name IS NOT NULL
), count_rides AS (
    SELECT *,
        COUNT(*) AS rides
    FROM ride_date
    GROUP BY ride_month, start_station_name, end_station_name
), ranking AS (
    SELECT *,
        ROW_NUMBER() OVER (PARTITION BY ride_month ORDER BY rides DESC, start_station_name) AS route_rank
    FROM count_rides
)
SELECT *
FROM ranking
WHERE route_rank <= 10
ORDER BY ride_month, route_rank;