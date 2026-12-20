with ranked as (

    select
        *,
        row_number() over (
            partition by tv_id
            order by extracted_at desc, loaded_at desc
        ) as rn
    from {{ ref('stg_tv') }}

)

select
    tv_id,
    name,
    original_language,
    status,
    tv_type,
    in_production,
    first_air_date,
    number_of_seasons,
    number_of_episodes,
    popularity,
    vote_average,
    vote_count,
    snapshot_date,
    batch_id,
    extracted_at,
    loaded_at
from ranked
where rn = 1
  and not is_deleted
