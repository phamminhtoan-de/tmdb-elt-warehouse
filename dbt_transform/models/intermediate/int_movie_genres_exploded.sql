select distinct
    m.movie_id,
    (g->>'id')::int as genre_id
from {{ ref('int_movies_latest') }} m
cross join lateral jsonb_array_elements(
    case
        when jsonb_typeof(m.genres_json) = 'array' then m.genres_json
        else '[]'::jsonb
    end
) as g
where (g->>'id') is not null
