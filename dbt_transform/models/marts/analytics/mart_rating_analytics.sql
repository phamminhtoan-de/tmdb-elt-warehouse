with latest_movie_snapshot as (

    select distinct on (movie_key)
        movie_key,
        snapshot_date_key,
        release_date_key,
        vote_average,
        vote_count,
        popularity
    from {{ ref('fct_movie_daily_snapshot') }}
    order by movie_key, snapshot_date_key desc

)

select
    g.genre_key,
    g.genre_id,
    g.genre_name,
    m.movie_key,
    m.movie_id,
    m.title,
    m.original_language,
    m.status,
    m.is_adult,
    m.release_date,
    d.year as release_year,
    d.decade as release_decade,
    f.vote_average,
    f.vote_count,
    f.popularity,
    f.snapshot_date_key
from {{ ref('bridge_movie_genre') }} bg
inner join {{ ref('dim_genre') }} g
    on bg.genre_key = g.genre_key
inner join {{ ref('dim_movie') }} m
    on bg.movie_key = m.movie_key
inner join latest_movie_snapshot f
    on bg.movie_key = f.movie_key
left join {{ ref('dim_date') }} d
    on f.release_date_key = d.date_key
