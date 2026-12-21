{{
    config(
        materialized='incremental',
        incremental_strategy='append',
        indexes=[{'columns': ['tv_id'], 'unique': true}],
        pre_hook="{{ prepare_silver_changes('tv', 'tv_id', false) }}",
        post_hook="{{ finish_silver_changes() }}"
    )
}}

with ranked as (

    select
        *,
        row_number() over (
            partition by tv_id
            order by extracted_at desc, loaded_at desc, batch_id desc
        ) as rn
    from {{ ref('stg_tv') }} s
    {% if is_incremental() %}
    where exists (
        select 1 from pg_temp.silver_changed_keys k
        where k.tv_id = s.tv_id
    )
    {% endif %}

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
