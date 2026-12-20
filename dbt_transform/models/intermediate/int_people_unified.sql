with ranked_people as (

    select
        *,
        row_number() over (
            partition by person_id
            order by extracted_at desc, loaded_at desc
        ) as rn
    from {{ ref('stg_people') }}

),

active_people as (

    select
        person_id,
        name::varchar as name,
        gender::smallint as gender,
        known_for_department::varchar as known_for_department,
        birthday::date as birthday,
        place_of_birth::varchar as place_of_birth,
        false as is_inferred_member,
        extracted_at as updated_at
    from ranked_people
    where rn = 1
      and not is_deleted

),

inferred_people as (

    select
        c.person_id,
        max(c.cast_person_name)::varchar as name,
        max(c.cast_person_gender)::smallint as gender,
        max(c.cast_known_for_department)::varchar as known_for_department,
        null::date as birthday,
        null::varchar as place_of_birth,
        true as is_inferred_member,
        max(c.movie_extracted_at) as updated_at
    from {{ ref('int_movie_cast_exploded') }} c
    where not exists (
        select 1
        from active_people p
        where p.person_id = c.person_id
    )
    group by c.person_id

)

select * from active_people
union all
select * from inferred_people
