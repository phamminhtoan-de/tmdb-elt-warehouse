{{
    config(
        materialized='incremental',
        incremental_strategy='append',
        indexes=[{'columns': ['movie_id'], 'unique': true}],
        pre_hook="{{ prepare_silver_changes('movies', 'movie_id', false) }}",
        post_hook="{{ finish_silver_changes() }}"
    )
}}

with ranked as (

    select
        *,
        row_number() over (
            partition by movie_id
            order by extracted_at desc, loaded_at desc, batch_id desc
        ) as rn
    from {{ ref('stg_movies') }} s
    {% if is_incremental() %}
    where exists (
        select 1 from pg_temp.silver_changed_keys k
        where k.movie_id = s.movie_id
    )
    {% endif %}

)

select
    movie_id,
    title,
    original_title,
    original_language,
    status,
    is_adult,
    release_date,
    popularity,
    vote_average,
    vote_count,
    budget,
    revenue,
    runtime_minutes,
    genres_json,
    cast_json,
    snapshot_date,
    batch_id,
    extracted_at,
    loaded_at
from ranked
where rn = 1
  and not is_deleted
