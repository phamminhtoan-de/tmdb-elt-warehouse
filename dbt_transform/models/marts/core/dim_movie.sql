-- Retain the last known attributes for historical facts after a 404.
with last_known as (
    select distinct on (s.movie_id) s.*
    from {{ ref('stg_movies') }} s
    where not s.is_deleted
    order by s.movie_id, s.extracted_at desc, s.loaded_at desc, s.batch_id desc
)

select
    {{ dbt_utils.generate_surrogate_key(['movie_id']) }} as movie_key,
    movie_id,
    title::varchar as title,
    original_title::varchar as original_title,
    original_language::varchar as original_language,
    status::varchar as status,
    is_adult,
    release_date,
    extracted_at as updated_at,
    exists (
        select 1 from {{ ref('int_movies_latest') }} a
        where a.movie_id = last_known.movie_id
    ) as is_active
from last_known
