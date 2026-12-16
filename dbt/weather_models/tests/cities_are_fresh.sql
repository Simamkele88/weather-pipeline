select
    city,
    max(forecast_date) as latest_date
from {{ ref('city_daily_temps') }}
group by city
having max(forecast_date) < current_date + 6