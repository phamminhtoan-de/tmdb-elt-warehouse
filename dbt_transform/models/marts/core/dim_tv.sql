select
    {{ dbt_utils.generate_surrogate_key(['tv_id']) }} as tv_key,
    tv_id,
    name::varchar as name,
    original_language::varchar as original_language,
    status::varchar as status,
    tv_type::varchar as tv_type,
    in_production,
    first_air_date,
    extracted_at as updated_at
from {{ ref('int_tv_latest') }}
