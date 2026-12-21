{{
    config(
        materialized='incremental',
        unique_key=['movie_key', 'snapshot_date_key'],
        indexes=[{'columns': ['movie_key', 'snapshot_date_key'], 'unique': true}],
        incremental_strategy='merge',
        post_hook="delete from {{ this }} where not exists (select 1 from {{ ref('dim_movie') }} d where d.movie_key = {{ this }}.movie_key)"
    )
}}

select
    m.movie_key,
    to_char(f.snapshot_date, 'YYYYMMDD')::int as snapshot_date_key,
    to_char(f.release_date, 'YYYYMMDD')::int as release_date_key,
    f.popularity,
    f.vote_average,
    f.vote_count,
    f.budget,
    f.revenue,
    f.runtime_minutes,
    f.loaded_at as snapshot_loaded_at
from {{ ref('int_movies_daily_dedup') }} f
inner join {{ ref('dim_movie') }} m
    on f.movie_id = m.movie_id
{% if is_incremental() %}
where not exists (
    select 1
    from {{ this }} as existing
    where existing.movie_key = m.movie_key
      and existing.snapshot_date_key = to_char(f.snapshot_date, 'YYYYMMDD')::int
      and existing.snapshot_loaded_at = f.loaded_at
)
{% endif %}
