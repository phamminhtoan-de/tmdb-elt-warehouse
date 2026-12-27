with latest_tv_snapshot as (

    select distinct on (tv_key)
        tv_key,
        snapshot_date_key,
        first_air_date_key,
        number_of_seasons,
        number_of_episodes,
        popularity,
        vote_average,
        vote_count
    from {{ ref('fct_tv_daily_snapshot') }}
    order by tv_key, snapshot_date_key desc

)

select
    t.tv_key,
    t.tv_id,
    t.name,
    t.original_language,
    t.status,
    t.tv_type,
    t.in_production,
    t.first_air_date,
    d.year as first_air_year,
    d.decade as first_air_decade,
    f.number_of_seasons,
    f.number_of_episodes,
    f.number_of_episodes::numeric / nullif(f.number_of_seasons, 0) as avg_episodes_per_season,
    f.popularity,
    f.vote_average,
    f.vote_count,
    f.snapshot_date_key
from latest_tv_snapshot f
inner join {{ ref('dim_tv') }} t
    on f.tv_key = t.tv_key
left join {{ ref('dim_date') }} d
    on f.first_air_date_key = d.date_key
where t.is_active
