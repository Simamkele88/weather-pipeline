select *
from {{ ref('city_daily_temps') }}
where max_temp_c not between -60 and 60