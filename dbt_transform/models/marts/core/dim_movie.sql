select
    {{ dbt_utils.generate_surrogate_key(['movie_id']) }} as movie_key,
    movie_id,
    title::varchar as title,
    original_title::varchar as original_title,
    original_language::varchar as original_language,
    status::varchar as status,
    is_adult,
    release_date,
    extracted_at as updated_at
from {{ ref('int_movies_latest') }}
