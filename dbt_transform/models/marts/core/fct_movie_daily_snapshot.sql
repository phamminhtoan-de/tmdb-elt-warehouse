{{
    config(
        materialized='incremental',
        unique_key=['movie_key', 'snapshot_date_key'],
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
where f.snapshot_date >= (
    select coalesce(max(to_date(snapshot_date_key::text, 'YYYYMMDD')), date '1870-01-01')
    from {{ this }}
)
{% endif %}
