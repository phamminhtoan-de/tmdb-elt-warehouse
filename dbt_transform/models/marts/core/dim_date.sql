with date_spine as (

    select generate_series(
        date '1870-01-01',
        (current_date + interval '10 years')::date,
        interval '1 day'
    )::date as full_date

)

select
    to_char(full_date, 'YYYYMMDD')::int as date_key,
    full_date,
    extract(year from full_date)::int as year,
    extract(quarter from full_date)::int as quarter,
    extract(month from full_date)::int as month,
    trim(to_char(full_date, 'Month'))::varchar as month_name,
    extract(isodow from full_date)::int as day_of_week,
    (floor(extract(year from full_date) / 10) * 10)::int as decade
from date_spine
