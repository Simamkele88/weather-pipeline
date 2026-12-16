select
    d.name as city,
    f.forecast_date,
    f.max_temp_c
from {{ source('raw', 'fact_daily_weather') }} f
join {{ source('raw', 'dim_city') }} d
    on d.city_id = f.city_id