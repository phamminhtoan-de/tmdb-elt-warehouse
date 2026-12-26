with latest_movie_snapshot as (

    select distinct on (movie_key)
        movie_key,
        snapshot_date_key,
        release_date_key,
        popularity,
        vote_average,
        vote_count,
        runtime_minutes
    from {{ ref('fct_movie_daily_snapshot') }}
    order by movie_key, snapshot_date_key desc

)

select
    m.movie_key,
    m.movie_id,
    m.title,
    m.original_title,
    m.original_language,
    m.status,
    m.is_adult,
    m.release_date,
    d.year as release_year,
    d.quarter as release_quarter,
    d.month as release_month,
    d.decade as release_decade,
    f.popularity,
    f.vote_average,
    f.vote_count,
    f.runtime_minutes,
    f.snapshot_date_key
from latest_movie_snapshot f
inner join {{ ref('dim_movie') }} m
    on f.movie_key = m.movie_key
left join {{ ref('dim_date') }} d
    on f.release_date_key = d.date_key
where m.is_active
