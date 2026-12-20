select
    {{ dbt_utils.generate_surrogate_key(['person_id']) }} as person_key,
    person_id,
    name::varchar as name,
    gender,
    known_for_department::varchar as known_for_department,
    birthday,
    place_of_birth::varchar as place_of_birth,
    is_inferred_member,
    updated_at
from {{ ref('int_people_unified') }}
