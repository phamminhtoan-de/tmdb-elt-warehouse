{{
    config(
        materialized='incremental',
        unique_key=['tv_key', 'snapshot_date_key'],
        indexes=[{'columns': ['tv_key', 'snapshot_date_key'], 'unique': true}],
        incremental_strategy='merge',
        post_hook="delete from {{ this }} where not exists (select 1 from {{ ref('dim_tv') }} d where d.tv_key = {{ this }}.tv_key)"
    )
}}

select
    t.tv_key,
    to_char(f.snapshot_date, 'YYYYMMDD')::int as snapshot_date_key,
    to_char(f.first_air_date, 'YYYYMMDD')::int as first_air_date_key,
    f.number_of_seasons,
    f.number_of_episodes,
    f.popularity,
    f.vote_average,
    f.vote_count,
    f.loaded_at as snapshot_loaded_at
from {{ ref('int_tv_daily_dedup') }} f
inner join {{ ref('dim_tv') }} t
    on f.tv_id = t.tv_id
{% if is_incremental() %}
where not exists (
    select 1
    from {{ this }} as existing
    where existing.tv_key = t.tv_key
      and existing.snapshot_date_key = to_char(f.snapshot_date, 'YYYYMMDD')::int
      and existing.snapshot_loaded_at = f.loaded_at
)
{% endif %}
