WITH TEMP AS (
    SELECT
    ride_date,
    member_casual,
    CAST(COUNT(*) AS BIGINT) AS rides
    FROM silver_trips
    WHERE is_valid = TRUE
    GROUP BY ride_date, member_casual
)
SELECT *,
    CAST(
        SUM(rides) OVER (
            PARTITION BY member_casual
            ORDER BY ride_date
            RANGE BETWEEN INTERVAL 6 DAY PRECEDING AND CURRENT ROW
        ) AS BIGINT
    ) AS rides_7d
FROM TEMP;