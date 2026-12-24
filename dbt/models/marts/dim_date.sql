with days as (
    select explode(sequence(date '1990-01-01', date '2030-12-31', interval 1 day)) as date_day
)

select
    date_day,
    year(date_day) as year,
    quarter(date_day) as quarter,
    month(date_day) as month,
    day(date_day) as day_of_month,
    -- Spark numbers days 1 = Sunday to 7 = Saturday.
    dayofweek(date_day) as day_of_week,
    dayofweek(date_day) in (1, 7) as is_weekend
from days