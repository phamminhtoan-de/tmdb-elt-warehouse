with source as (

    select * from {{ source('bronze', 'movie_genres') }}

)

select
    id::int as genre_id,
    nullif(trim(payload->>'name'), '')::varchar as genre_name,
    is_deleted,
    batch_id,
    extracted_at,
    loaded_at
from source
