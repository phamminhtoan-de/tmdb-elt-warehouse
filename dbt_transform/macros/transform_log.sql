{% macro tmdb_transform_model_map() %}
    {{ return({
        'stg_movie_genres': {'source_layer': 'bronze', 'target_layer': 'silver_stg', 'entities': ['movie_genres'], 'metric_mode': 'stg'},
        'stg_movies': {'source_layer': 'bronze', 'target_layer': 'silver_stg', 'entities': ['movies'], 'metric_mode': 'stg'},
        'stg_tv': {'source_layer': 'bronze', 'target_layer': 'silver_stg', 'entities': ['tv'], 'metric_mode': 'stg'},
        'stg_people': {'source_layer': 'bronze', 'target_layer': 'silver_stg', 'entities': ['people'], 'metric_mode': 'stg'},

        'int_movies_latest': {'source_layer': 'silver_stg', 'target_layer': 'silver_int', 'entities': ['movies'], 'metric_mode': 'int_entity'},
        'int_movies_daily_dedup': {'source_layer': 'silver_stg', 'target_layer': 'silver_int', 'entities': ['movies'], 'metric_mode': 'int_entity'},
        'int_movie_cast_exploded': {'source_layer': 'silver_stg', 'target_layer': 'silver_int', 'entities': ['movies'], 'metric_mode': 'model_total'},
        'int_movie_genres_exploded': {'source_layer': 'silver_stg', 'target_layer': 'silver_int', 'entities': ['movies'], 'metric_mode': 'model_total'},
        'int_tv_latest': {'source_layer': 'silver_stg', 'target_layer': 'silver_int', 'entities': ['tv'], 'metric_mode': 'int_entity'},
        'int_tv_daily_dedup': {'source_layer': 'silver_stg', 'target_layer': 'silver_int', 'entities': ['tv'], 'metric_mode': 'int_entity'},
        'int_people_unified': {'source_layer': 'silver_stg', 'target_layer': 'silver_int', 'entities': ['people', 'movies'], 'metric_mode': 'model_total'},

        'dim_genre': {'source_layer': 'silver_int', 'target_layer': 'gold_core', 'entities': ['movie_genres'], 'metric_mode': 'model_total'},
        'dim_movie': {'source_layer': 'silver_int', 'target_layer': 'gold_core', 'entities': ['movies'], 'metric_mode': 'model_total'},
        'dim_tv': {'source_layer': 'silver_int', 'target_layer': 'gold_core', 'entities': ['tv'], 'metric_mode': 'model_total'},
        'dim_person': {'source_layer': 'silver_int', 'target_layer': 'gold_core', 'entities': ['people', 'movies'], 'metric_mode': 'model_total'},
        'fct_movie_daily_snapshot': {'source_layer': 'silver_int', 'target_layer': 'gold_core', 'entities': ['movies'], 'metric_mode': 'model_total'},
        'fct_tv_daily_snapshot': {'source_layer': 'silver_int', 'target_layer': 'gold_core', 'entities': ['tv'], 'metric_mode': 'model_total'},
        'bridge_movie_genre': {'source_layer': 'silver_int', 'target_layer': 'gold_core', 'entities': ['movies', 'movie_genres'], 'metric_mode': 'model_total'},
        'bridge_movie_cast': {'source_layer': 'silver_int', 'target_layer': 'gold_core', 'entities': ['movies', 'people'], 'metric_mode': 'model_total'},

        'mart_movie_analytics': {'source_layer': 'gold_core', 'target_layer': 'gold_analytics', 'entities': ['movies'], 'metric_mode': 'model_total'},
        'mart_revenue_analytics': {'source_layer': 'gold_core', 'target_layer': 'gold_analytics', 'entities': ['movies'], 'metric_mode': 'model_total'},
        'mart_genre_analytics': {'source_layer': 'gold_core', 'target_layer': 'gold_analytics', 'entities': ['movies', 'movie_genres'], 'metric_mode': 'model_total'},
        'mart_rating_analytics': {'source_layer': 'gold_core', 'target_layer': 'gold_analytics', 'entities': ['movies', 'movie_genres'], 'metric_mode': 'model_total'},
        'mart_tv_analytics': {'source_layer': 'gold_core', 'target_layer': 'gold_analytics', 'entities': ['tv'], 'metric_mode': 'model_total'},
        'mart_people_analytics': {'source_layer': 'gold_core', 'target_layer': 'gold_analytics', 'entities': ['people', 'movies'], 'metric_mode': 'model_total'},
        'mart_cast_analytics': {'source_layer': 'gold_core', 'target_layer': 'gold_analytics', 'entities': ['people', 'movies'], 'metric_mode': 'model_total'}
    }) }}
{% endmacro %}


{% macro log_dbt_run_results(results) %}
    {% if execute and results %}
        {% set table_check = run_query("select to_regclass('metadata.transform_log')") %}
        {% if table_check and table_check.columns[0].values()[0] is not none %}
            {% set model_map = tmdb_transform_model_map() %}
            {% for res in results %}
                {% if res.node.resource_type == 'model' and res.node.name in model_map %}
                    {% set meta = model_map[res.node.name] %}
                    {% set model_name = res.node.name %}
                    {% set source_layer = meta['source_layer'] %}
                    {% set target_layer = meta['target_layer'] %}
                    {% set metric_mode = meta['metric_mode'] %}
                    {% set status_str = (res.status | string) | lower %}
                    {% set is_success = status_str in ('success', 'pass') %}
                    {% set is_failed = status_str in ('error', 'fail') %}

                    {% if is_success and metric_mode != 'int_entity' %}
                        {% set rows_affected = res.adapter_response.get('rows_affected') if res.adapter_response else none %}
                        {% set rows_sql = (rows_affected | int) if (rows_affected is not none and (rows_affected | int) >= 0) else 'null::bigint' %}
                        {% set target_rel = '"' ~ res.node.schema ~ '"."' ~ res.node.alias ~ '"' %}

                        {% for entity in meta['entities'] %}
                            {% set bronze_model = 'bronze_' ~ entity %}
                            {% set sql_stmt %}
                                {% if metric_mode == 'stg' %}
                                    with candidate_batches as (
                                        select
                                            bt.batch_id,
                                            b.run_id,
                                            bt.source_loaded_at
                                        from metadata.transform_log bt
                                        inner join metadata.batch_log b
                                            on b.batch_id = bt.batch_id
                                        where b.entity_name = '{{ entity }}'
                                          and bt.model_name = '{{ bronze_model }}'
                                          and bt.target_layer = 'bronze'
                                          and bt.status = 'SUCCESS'
                                          {% if not flags.FULL_REFRESH %}
                                          and not exists (
                                              select 1
                                              from metadata.transform_log cur
                                              where cur.batch_id = bt.batch_id
                                                and cur.model_name = '{{ model_name }}'
                                                and cur.target_layer = '{{ target_layer }}'
                                                and cur.status = 'SUCCESS'
                                                and cur.source_loaded_at is not distinct from bt.source_loaded_at
                                          )
                                          {% endif %}
                                    ),
                                    bronze_counts as (
                                        select batch_id, count(*)::bigint as cnt
                                        from "bronze"."{{ entity }}"
                                        group by batch_id
                                    ),
                                    stg_counts as (
                                        select batch_id, count(*)::bigint as cnt
                                        from {{ target_rel }}
                                        group by batch_id
                                    )
                                    insert into metadata.transform_log (
                                        batch_id,
                                        model_name,
                                        source_layer,
                                        target_layer,
                                        source_loaded_at,
                                        input_records,
                                        output_records,
                                        inserted_records,
                                        updated_records,
                                        rejected_records,
                                        status,
                                        started_at,
                                        finished_at,
                                        last_invocation_id,
                                        error_message
                                    )
                                    select
                                        cb.batch_id,
                                        '{{ model_name }}',
                                        '{{ source_layer }}',
                                        '{{ target_layer }}',
                                        cb.source_loaded_at,
                                        coalesce(bc.cnt, 0),
                                        coalesce(sc.cnt, 0),
                                        coalesce(sc.cnt, 0),
                                        0,
                                        greatest(0, coalesce(bc.cnt, 0) - coalesce(sc.cnt, 0)),
                                        'SUCCESS',
                                        now(),
                                        now(),
                                        '{{ invocation_id }}'::uuid,
                                        null
                                    from candidate_batches cb
                                    left join bronze_counts bc on bc.batch_id = cb.run_id
                                    left join stg_counts sc on sc.batch_id = cb.run_id
                                    on conflict (batch_id, model_name, target_layer) do update set
                                        source_loaded_at = excluded.source_loaded_at,
                                        input_records = excluded.input_records,
                                        output_records = excluded.output_records,
                                        inserted_records = excluded.inserted_records,
                                        updated_records = excluded.updated_records,
                                        rejected_records = excluded.rejected_records,
                                        status = 'SUCCESS',
                                        finished_at = now(),
                                        last_invocation_id = excluded.last_invocation_id,
                                        error_message = null;
                                {% else %}
                                    with candidate_batches as (
                                        select
                                            bt.batch_id,
                                            bt.source_loaded_at
                                        from metadata.transform_log bt
                                        inner join metadata.batch_log b
                                            on b.batch_id = bt.batch_id
                                        where b.entity_name = '{{ entity }}'
                                          and bt.model_name = '{{ bronze_model }}'
                                          and bt.target_layer = 'bronze'
                                          and bt.status = 'SUCCESS'
                                          {% if not flags.FULL_REFRESH %}
                                          and not exists (
                                              select 1
                                              from metadata.transform_log cur
                                              where cur.batch_id = bt.batch_id
                                                and cur.model_name = '{{ model_name }}'
                                                and cur.target_layer = '{{ target_layer }}'
                                                and cur.status = 'SUCCESS'
                                                and cur.source_loaded_at is not distinct from bt.source_loaded_at
                                          )
                                          {% endif %}
                                    )
                                    insert into metadata.transform_log (
                                        batch_id,
                                        model_name,
                                        source_layer,
                                        target_layer,
                                        source_loaded_at,
                                        input_records,
                                        output_records,
                                        inserted_records,
                                        updated_records,
                                        rejected_records,
                                        status,
                                        started_at,
                                        finished_at,
                                        last_invocation_id,
                                        error_message
                                    )
                                    select
                                        cb.batch_id,
                                        '{{ model_name }}',
                                        '{{ source_layer }}',
                                        '{{ target_layer }}',
                                        cb.source_loaded_at,
                                        null::bigint,
                                        {{ rows_sql }},
                                        {{ rows_sql }},
                                        0,
                                        0,
                                        'SUCCESS',
                                        now(),
                                        now(),
                                        '{{ invocation_id }}'::uuid,
                                        null
                                    from candidate_batches cb
                                    on conflict (batch_id, model_name, target_layer) do update set
                                        source_loaded_at = excluded.source_loaded_at,
                                        input_records = excluded.input_records,
                                        output_records = excluded.output_records,
                                        inserted_records = excluded.inserted_records,
                                        updated_records = excluded.updated_records,
                                        rejected_records = excluded.rejected_records,
                                        status = 'SUCCESS',
                                        finished_at = now(),
                                        last_invocation_id = excluded.last_invocation_id,
                                        error_message = null;
                                {% endif %}
                            {% endset %}
                            {% do run_query(sql_stmt) %}
                        {% endfor %}
                    {% elif is_failed %}
                        {% set raw_err = (res.message or 'dbt model failed') %}
                        {% set safe_err = raw_err[:2000] | replace("'", "''") %}
                        {% for entity in meta['entities'] %}
                            {% set bronze_model = 'bronze_' ~ entity %}
                            {% set fail_sql %}
                                with candidate_batches as (
                                    select
                                        bt.batch_id,
                                        bt.source_loaded_at
                                    from metadata.transform_log bt
                                    inner join metadata.batch_log b
                                        on b.batch_id = bt.batch_id
                                    where b.entity_name = '{{ entity }}'
                                      and bt.model_name = '{{ bronze_model }}'
                                      and bt.target_layer = 'bronze'
                                      and bt.status = 'SUCCESS'
                                      and not exists (
                                          select 1
                                          from metadata.transform_log cur
                                          where cur.batch_id = bt.batch_id
                                            and cur.model_name = '{{ model_name }}'
                                            and cur.target_layer = '{{ target_layer }}'
                                            and cur.status = 'SUCCESS'
                                            and cur.source_loaded_at is not distinct from bt.source_loaded_at
                                      )
                                )
                                insert into metadata.transform_log (
                                    batch_id,
                                    model_name,
                                    source_layer,
                                    target_layer,
                                    source_loaded_at,
                                    status,
                                    started_at,
                                    finished_at,
                                    last_invocation_id,
                                    error_message
                                )
                                select
                                    cb.batch_id,
                                    '{{ model_name }}',
                                    '{{ source_layer }}',
                                    '{{ target_layer }}',
                                    cb.source_loaded_at,
                                    'FAILED',
                                    now(),
                                    now(),
                                    '{{ invocation_id }}'::uuid,
                                    '{{ safe_err }}'
                                from candidate_batches cb
                                on conflict (batch_id, model_name, target_layer) do update set
                                    status = 'FAILED',
                                    finished_at = now(),
                                    last_invocation_id = excluded.last_invocation_id,
                                    error_message = excluded.error_message;
                            {% endset %}
                            {% do run_query(fail_sql) %}
                        {% endfor %}
                    {% endif %}
                {% endif %}
            {% endfor %}
        {% endif %}
    {% endif %}
{% endmacro %}
