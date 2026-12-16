WITH rolling AS (
    SELECT
        city,
        forecast_date,
        max_temp_c,
        AVG(max_temp_c) OVER w AS avg_3d,
        COUNT(*)        OVER w AS days_in_window
    FROM {{ ref('city_daily_temps') }}
    WINDOW w AS (
        PARTITION BY city
        ORDER BY forecast_date
        ROWS BETWEEN 2 PRECEDING AND CURRENT ROW
    )
)
SELECT
    city,
    forecast_date,
    max_temp_c,
    CASE WHEN days_in_window = 3 THEN ROUND(avg_3d, 1) END AS rolling_avg_3d
FROM rolling