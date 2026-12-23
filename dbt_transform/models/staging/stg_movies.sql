{{ config(
    materialized='incremental', incremental_strategy='append',
    indexes=[{'columns': ['batch_id']}],
    pre_hook="{{ remove_replaced_batches('movies') }}"
) }}

with source as (

    select b.* from {{ source('bronze', 'movies') }} b
    {% if is_incremental() %}
    where not exists (
        select 1 from {{ this }} s where s.batch_id = b.batch_id
    )
    {% endif %}

)

select
    id::bigint as movie_id,
    payload->>'title' as title,
    payload->>'original_title' as original_title,
    payload->>'original_language' as original_language,
    payload->>'status' as status,
    (payload->>'adult')::boolean as is_adult,
    case
        when nullif(trim(payload->>'release_date'), '') ~ '^\d{4}-\d{2}-\d{2}$'
            then (payload->>'release_date')::date
    end as release_date,
    (payload->>'popularity')::numeric as popularity,
    (payload->>'vote_average')::numeric as vote_average,
    (payload->>'vote_count')::int as vote_count,
    nullif((payload->>'budget')::bigint, 0) as budget,
    nullif((payload->>'revenue')::bigint, 0) as revenue,
    nullif((payload->>'runtime')::int, 0) as runtime_minutes,
    payload->'genres' as genres_json,
    payload->'credits'->'cast' as cast_json,
    (extracted_at at time zone 'UTC')::date as snapshot_date,
    is_deleted,
    batch_id,
    extracted_at,
    loaded_at
from source
