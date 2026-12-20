select
    p.person_key,
    p.person_id,
    p.name as person_name,
    p.gender,
    p.known_for_department,
    p.birthday,
    p.place_of_birth,
    p.is_inferred_member,
    m.movie_key,
    m.movie_id,
    m.title,
    m.status,
    m.is_adult,
    m.release_date,
    d.year as release_year,
    d.decade as release_decade,
    bc.cast_order,
    bc.characters,
    bc.role_count
from {{ ref('bridge_movie_cast') }} bc
inner join {{ ref('dim_person') }} p
    on bc.person_key = p.person_key
inner join {{ ref('dim_movie') }} m
    on bc.movie_key = m.movie_key
left join {{ ref('dim_date') }} d
    on m.release_date = d.full_date
