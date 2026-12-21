{{
    config(
        materialized='incremental',
        incremental_strategy='append',
        indexes=[{'columns': ['tv_id', 'snapshot_date'], 'unique': true}],
        pre_hook="{{ prepare_silver_changes('tv', 'tv_id', true) }}",
        post_hook="{{ finish_silver_changes() }}"
    )
}}

with ranked as (

    select
        *,
        row_number() over (
            partition by tv_id, snapshot_date
            order by extracted_at desc, loaded_at desc, batch_id desc
        ) as rn
    from {{ ref('stg_tv') }} s
    {% if is_incremental() %}
    where exists (
        select 1 from pg_temp.silver_changed_keys k
        where k.tv_id = s.tv_id and k.snapshot_date = s.snapshot_date
    )
    {% endif %}

),

active_tv as (

    select tv_id
    from {{ ref('int_tv_latest') }}

)

select
    r.tv_id,
    r.snapshot_date,
    r.first_air_date,
    r.number_of_seasons,
    r.number_of_episodes,
    r.popularity,
    r.vote_average,
    r.vote_count,
    r.extracted_at,
    r.loaded_at
from ranked r
inner join active_tv a
    on r.tv_id = a.tv_id
where r.rn = 1
  and not r.is_deleted
