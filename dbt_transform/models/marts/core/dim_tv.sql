-- Retain the last known attributes for historical facts after a 404.
with last_known as (
    select distinct on (s.tv_id) s.*
    from {{ ref('stg_tv') }} s
    where not s.is_deleted
    order by s.tv_id, s.extracted_at desc, s.loaded_at desc, s.batch_id desc
)

select
    {{ dbt_utils.generate_surrogate_key(['tv_id']) }} as tv_key,
    tv_id,
    name::varchar as name,
    original_language::varchar as original_language,
    status::varchar as status,
    tv_type::varchar as tv_type,
    in_production,
    first_air_date,
    extracted_at as updated_at,
    exists (
        select 1 from {{ ref('int_tv_latest') }} a
        where a.tv_id = last_known.tv_id
    ) as is_active
from last_known
