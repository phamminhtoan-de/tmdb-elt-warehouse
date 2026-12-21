{{
    config(
        materialized='incremental',
        incremental_strategy='append',
        indexes=[{'columns': ['movie_id', 'snapshot_date'], 'unique': true}],
        pre_hook="{{ prepare_silver_changes('movies', 'movie_id', true) }}",
        post_hook="{{ finish_silver_changes() }}"
    )
}}

with ranked as (

    select
        *,
        row_number() over (
            partition by movie_id, snapshot_date
            order by extracted_at desc, loaded_at desc, batch_id desc
        ) as rn
    from {{ ref('stg_movies') }} s
    {% if is_incremental() %}
    where exists (
        select 1 from pg_temp.silver_changed_keys k
        where k.movie_id = s.movie_id and k.snapshot_date = s.snapshot_date
    )
    {% endif %}

),

active_movies as (

    select movie_id
    from {{ ref('int_movies_latest') }}

)

select
    r.movie_id,
    r.snapshot_date,
    r.release_date,
    r.popularity,
    r.vote_average,
    r.vote_count,
    r.budget,
    r.revenue,
    r.runtime_minutes,
    r.extracted_at,
    r.loaded_at
from ranked r
inner join active_movies a
    on r.movie_id = a.movie_id
where r.rn = 1
  and not r.is_deleted
