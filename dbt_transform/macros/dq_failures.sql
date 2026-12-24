{% macro dq_capture_failures(row, result_id) %}
    {# Only run compiled project SQL, never SQL loaded from metadata. #}
    {% set export = env_var('TMDB_DQ_EXPORT', '0') == '1' %}
    {% set source %}
        select to_jsonb(bad) as payload from ({{ row.failed_records_query }}) bad
        {% if row.rule_parameters.limit is not none %}
            limit {{ row.rule_parameters.limit | int }}
        {% endif %}
    {% endset %}
    {% if export %}
        {% do run_query('create schema if not exists dq_work') %}
        {% do run_query('create table dq_work.failed_' ~ result_id ~ ' as ' ~ source) %}
        {% set source = 'select payload from dq_work.failed_' ~ result_id %}
    {% endif %}
    {% set capture %}
        with sample as (select * from ({{ source }}) violations limit 100)
        insert into metadata.data_quality_failures (
            result_id, source_batch_id, record_key, column_name, invalid_value, expected_value, raw_data
        )
        select r.result_id, b.batch_id,
            case when r.test_type = 'unique' then jsonb_build_object(r.column_names[1], payload->'unique_field')
                 when r.test_type = 'unique_combination_of_columns' then payload
                 else (select jsonb_object_agg(key, value) from jsonb_each(payload)
                       where key in ('movie_id','person_id','tv_id','genre_id','movie_key','tv_key',
                                     'person_key','genre_key','date_key','snapshot_date_key','snapshot_date'))
            end,
            array_to_string(r.column_names, ', '),
            case when r.test_type = 'unique' then payload->'unique_field'
                 when r.test_type = 'unique_combination_of_columns' then payload
                 else payload -> (r.column_names[1]) end,
            case r.test_type
                when 'not_null' then 'NOT NULL'
                when 'accepted_range' then concat_ws(' AND ',
                    '>= ' || (r.rule_parameters->>'min_value'),
                    '<= ' || (r.rule_parameters->>'max_value'))
                when 'relationships' then (r.rule_parameters->>'to') || '.' || (r.rule_parameters->>'field')
                when 'unique' then 'UNIQUE'
                when 'unique_combination_of_columns' then 'UNIQUE'
                else r.test_name end,
            payload
        from sample
        join metadata.data_quality_results r on r.result_id = {{ result_id }}
        left join metadata.batch_log b
          on b.run_id = payload->>'batch_id'
         and b.entity_name = case r.model_name
             when 'stg_movies' then 'movies' when 'int_movies_latest' then 'movies'
             when 'stg_tv' then 'tv' when 'int_tv_latest' then 'tv'
             when 'stg_people' then 'people' when 'stg_movie_genres' then 'movie_genres'
         end
    {% endset %}
    {% do run_query(capture) %}
{% endmacro %}
