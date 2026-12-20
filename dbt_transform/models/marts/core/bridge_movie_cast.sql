select
    m.movie_key,
    p.person_key,
    c.cast_order,
    c.characters,
    c.role_count
from {{ ref('int_movie_cast_exploded') }} c
inner join {{ ref('dim_movie') }} m
    on c.movie_id = m.movie_id
inner join {{ ref('dim_person') }} p
    on c.person_id = p.person_id
