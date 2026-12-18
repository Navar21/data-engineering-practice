SELECT
    ride_id,
    rideable_type,
    started_at,
    ended_at,
    CAST(started_at AS DATE) AS ride_date,
    CAST(date_diff('second', started_at, ended_at) AS BIGINT) AS duration_seconds,
    NULLIF(TRIM(start_station_name), '') AS start_station_name,
    start_station_id,
    NULLIF(TRIM(end_station_name), '') AS end_station_name,
    end_station_id,
    start_lat,
    start_lng,
    end_lat,
    end_lng,
    member_casual,
    CAST(
        date_diff('second', started_at, ended_at) BETWEEN 60 AND 86400
        AS BOOLEAN
    ) AS is_valid
FROM bronze_trips
