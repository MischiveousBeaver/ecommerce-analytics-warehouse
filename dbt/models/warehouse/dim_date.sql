-- Calendar covering the whole Olist history (orders from Sep 2016, estimated deliveries to Nov 2018).
with days as (
    select generate_series('2016-01-01'::date, '2018-12-31'::date, interval '1 day')::date as date_day
)

select
    date_day,
    to_char(date_day, 'YYYYMMDD')::int              as date_key,
    extract(year from date_day)::int                as year,
    extract(quarter from date_day)::int             as quarter,
    extract(month from date_day)::int               as month,
    to_char(date_day, 'Mon')                        as month_name,
    to_char(date_day, 'YYYY-MM')                    as year_month,
    date_trunc('month', date_day)::date             as month_start,
    extract(week from date_day)::int                as iso_week,
    extract(isodow from date_day)::int              as day_of_week,
    to_char(date_day, 'Dy')                         as day_name,
    extract(isodow from date_day) in (6, 7)         as is_weekend,
    -- the Friday after the fourth Thursday of November
    (extract(month from date_day) = 11 and extract(isodow from date_day) = 5
        and extract(day from date_day) between 23 and 29) as is_black_friday
from days
