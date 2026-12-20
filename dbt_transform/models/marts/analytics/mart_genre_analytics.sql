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
    d.decade as release_decade
from {{ ref('bridge_movie_genre') }} bg
inner join {{ ref('dim_genre') }} g
    on bg.genre_key = g.genre_key
inner join {{ ref('dim_movie') }} m
    on bg.movie_key = m.movie_key
left join {{ ref('dim_date') }} d
    on m.release_date = d.full_date
