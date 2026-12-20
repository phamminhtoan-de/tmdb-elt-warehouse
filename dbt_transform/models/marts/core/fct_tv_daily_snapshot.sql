{{
    config(
        materialized='incremental',
        unique_key=['tv_key', 'snapshot_date_key'],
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
where f.snapshot_date >= (
    select coalesce(max(to_date(snapshot_date_key::text, 'YYYYMMDD')), date '1870-01-01')
    from {{ this }}
)
{% endif %}
