with ranked as (

    select
        *,
        row_number() over (
            partition by movie_id
            order by extracted_at desc, loaded_at desc
        ) as rn
    from {{ ref('stg_movies') }}

)

select
    movie_id,
    title,
    original_title,
    original_language,
    status,
    is_adult,
    release_date,
    popularity,
    vote_average,
    vote_count,
    budget,
    revenue,
    runtime_minutes,
    genres_json,
    cast_json,
    snapshot_date,
    batch_id,
    extracted_at,
    loaded_at
from ranked
where rn = 1
  and not is_deleted
