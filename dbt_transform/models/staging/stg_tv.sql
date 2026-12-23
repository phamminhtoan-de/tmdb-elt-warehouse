{{ config(
    materialized='incremental', incremental_strategy='append',
    indexes=[{'columns': ['batch_id']}],
    pre_hook="{{ remove_replaced_batches('tv') }}"
) }}

with source as (

    select b.* from {{ source('bronze', 'tv') }} b
    {% if is_incremental() %}
    where not exists (
        select 1 from {{ this }} s where s.batch_id = b.batch_id
    )
    {% endif %}

)

select
    id::bigint as tv_id,
    payload->>'name' as name,
    payload->>'original_language' as original_language,
    payload->>'status' as status,
    payload->>'type' as tv_type,
    (payload->>'in_production')::boolean as in_production,
    case
        when nullif(trim(payload->>'first_air_date'), '') ~ '^\d{4}-\d{2}-\d{2}$'
            then (payload->>'first_air_date')::date
    end as first_air_date,
    (payload->>'number_of_seasons')::int as number_of_seasons,
    (payload->>'number_of_episodes')::int as number_of_episodes,
    (payload->>'popularity')::numeric as popularity,
    (payload->>'vote_average')::numeric as vote_average,
    (payload->>'vote_count')::int as vote_count,
    (extracted_at at time zone 'UTC')::date as snapshot_date,
    is_deleted,
    batch_id,
    extracted_at,
    loaded_at
from source
