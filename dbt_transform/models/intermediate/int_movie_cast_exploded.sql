select
    m.movie_id,
    (c->>'id')::bigint as person_id,
    min((c->>'order')::int) as cast_order,
    string_agg(
        distinct nullif(trim(c->>'character'), ''),
        ' / '
        order by nullif(trim(c->>'character'), '')
    ) as characters,
    count(*)::int as role_count,
    max(nullif(trim(c->>'name'), '')) as cast_person_name,
    max((c->>'gender')::smallint) as cast_person_gender,
    max(nullif(trim(c->>'known_for_department'), '')) as cast_known_for_department,
    max(m.extracted_at) as movie_extracted_at
from {{ ref('int_movies_latest') }} m
cross join lateral jsonb_array_elements(
    case
        when jsonb_typeof(m.cast_json) = 'array' then m.cast_json
        else '[]'::jsonb
    end
) as c
where (c->>'id') is not null
group by m.movie_id, (c->>'id')::bigint
