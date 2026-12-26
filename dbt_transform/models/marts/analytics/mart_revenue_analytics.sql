with latest_movie_snapshot as (

    select distinct on (movie_key)
        movie_key,
        snapshot_date_key,
        release_date_key,
        budget,
        revenue,
        runtime_minutes
    from {{ ref('fct_movie_daily_snapshot') }}
    order by movie_key, snapshot_date_key desc

)

select
    m.movie_key,
    m.movie_id,
    m.title,
    m.original_language,
    m.status,
    m.is_adult,
    m.release_date,
    d.year as release_year,
    d.decade as release_decade,
    f.budget,
    f.revenue,
    (f.revenue - f.budget) as profit,
    (f.revenue - f.budget)::numeric / nullif(f.budget, 0) as roi,
    (f.revenue is not null) as has_revenue,
    (f.budget is not null) as has_budget,
    f.runtime_minutes,
    f.snapshot_date_key
from latest_movie_snapshot f
inner join {{ ref('dim_movie') }} m
    on f.movie_key = m.movie_key
left join {{ ref('dim_date') }} d
    on f.release_date_key = d.date_key
where m.is_active
