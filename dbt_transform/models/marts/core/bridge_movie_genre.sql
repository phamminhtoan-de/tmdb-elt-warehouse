select
    m.movie_key,
    g.genre_key
from {{ ref('int_movie_genres_exploded') }} mg
inner join {{ ref('dim_movie') }} m
    on mg.movie_id = m.movie_id
inner join {{ ref('dim_genre') }} g
    on mg.genre_id = g.genre_id
