with ranked as (

    select
        *,
        row_number() over (
            partition by genre_id
            order by extracted_at desc, loaded_at desc
        ) as rn
    from {{ ref('stg_movie_genres') }}

)

select
    {{ dbt_utils.generate_surrogate_key(['genre_id']) }} as genre_key,
    genre_id,
    genre_name
from ranked
where rn = 1
  and not is_deleted
