{{ config(
    materialized='incremental', incremental_strategy='append',
    indexes=[{'columns': ['batch_id']}],
    pre_hook="{{ remove_replaced_batches('people') }}"
) }}

with source as (

    select b.* from {{ source('bronze', 'people') }} b
    {% if is_incremental() %}
    where not exists (
        select 1 from {{ this }} s where s.batch_id = b.batch_id
    )
    {% endif %}

)

select
    id::bigint as person_id,
    payload->>'name' as name,
    (payload->>'gender')::smallint as gender,
    payload->>'known_for_department' as known_for_department,
    case
        when nullif(trim(payload->>'birthday'), '') ~ '^\d{4}-\d{2}-\d{2}$'
            then (payload->>'birthday')::date
    end as birthday,
    payload->>'place_of_birth' as place_of_birth,
    is_deleted,
    batch_id,
    extracted_at,
    loaded_at
from source
