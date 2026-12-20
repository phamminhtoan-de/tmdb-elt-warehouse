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
    p.person_key,
    p.person_id,
    p.name as person_name,
    p.gender,
    p.known_for_department,
    p.is_inferred_member,
    m.movie_key,
    m.movie_id,
    m.title,
    m.status,
    m.is_adult,
    m.release_date,
    d.year as release_year,
    d.decade as release_decade,
    bc.cast_order,
    bc.characters,
    bc.role_count,
    f.vote_average,
    f.vote_count,
    f.popularity,
    f.snapshot_date_key
from {{ ref('bridge_movie_cast') }} bc
inner join {{ ref('dim_person') }} p
    on bc.person_key = p.person_key
inner join {{ ref('dim_movie') }} m
    on bc.movie_key = m.movie_key
inner join latest_movie_snapshot f
    on bc.movie_key = f.movie_key
left join {{ ref('dim_date') }} d
    on f.release_date_key = d.date_key
