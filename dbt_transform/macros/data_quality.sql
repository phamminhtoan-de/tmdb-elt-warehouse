{# Keep identifying columns in failed rows. The count and predicate stay unchanged. #}
{% macro postgres__test_not_null(model, column_name) %}
    select * from {{ model }} where {{ column_name }} is null
{% endmacro %}

{% macro postgres__test_relationships(model, column_name, to, field) %}
    select child.* from (select * from {{ model }}) child
    where child.{{ column_name }} is not null
      and not exists (select 1 from (select * from {{ to }}) p where p.{{ field }} = child.{{ column_name }})
{% endmacro %}

{% macro dq_result(res) %}
    {% set node = res.node %}
    {% set model = graph.nodes.get(node.attached_node | default(none)) %}
    {% set cfg = node.config %}
    {% set meta = cfg.meta or {} %}
    {% set test = node.test_metadata | default(none) %}
    {% set kind = test.name if test else 'singular' %}
    {% set dimensions = {'not_null':'Completeness', 'unique':'Uniqueness',
        'unique_combination_of_columns':'Uniqueness', 'relationships':'Referential integrity',
        'accepted_range':'Validity'} %}
    {% set params = {'where': cfg.where, 'error_if': cfg.error_if, 'warn_if': cfg.warn_if,
                     'fail_calc': cfg.fail_calc, 'limit': cfg.limit} %}
    {% if test %}
        {% for key, value in test.kwargs.items() if key != 'model' %}
            {% do params.update({key: value}) %}
        {% endfor %}
    {% endif %}
    {% set columns = [node.column_name] if node.column_name | default(none) else params.get('combination_of_columns') %}
    {% set status = res.status | string | upper %}
    {% set severity = cfg.severity | upper %}
    {# dbt specifies the failure condition. Store the corresponding passing condition. #}
    {% set condition = cfg.warn_if if severity == 'WARN' or status == 'WARN' else cfg.error_if %}
    {% set match = modules.re.fullmatch(' *(>=|<=|!=|<>|=|>|<) *([0-9]+) *', condition) %}
    {% set inverse = {'>':'<=','>=':'<','<':'>=','<=':'>','!=':'=','<>':'=','=':'!='} %}
    {% set count = res.failures if status in ['PASS','WARN','FAIL'] else none %}
    {# dbt timing objects use naive UTC. PostgreSQL otherwise interprets them in the session zone. #}
    {% set started = res.timing[0].started_at if res.timing else run_started_at %}
    {% do return({
        'invocation_id': invocation_id,
        'airflow_run_id': env_var('AIRFLOW_CTX_DAG_RUN_ID', '') or none,
        'test_unique_id': node.unique_id,
        'model_name': model.name if model else none,
        'target_layer': model.schema if model else none,
        'rule_id': meta.get('rule_id', node.unique_id),
        'rule_version': meta.get('rule_version', '1') | string,
        'rule_parameters': params,
        'test_name': node.name,
        'test_type': kind,
        'dimension': meta.get('dimension', dimensions.get(kind)),
        'column_names': columns,
        'severity': severity,
        'status': status,
        'failure_count': count,
        'metric_name': 'failure_count',
        'actual_value': count,
        'comparison_operator': inverse[match.group(1)] if match else none,
        'threshold_value': match.group(2) if match else none,
        'metric_unit': 'groups' if dimensions.get(kind) == 'Uniqueness' else 'rows',
        'execution_time_s': res.execution_time,
        'failed_records_query': node.compiled_code | default(none),
        'error_message': res.message if status != 'PASS' else none,
        'executed_at': started.isoformat() ~ ('Z' if started.tzinfo is none else '')
    }) %}
{% endmacro %}

{% macro dq_count_rows(rows) %}
    {# Group filters per model so each table is scanned only once for all denominators. #}
    {% set groups = {} %}
    {% for row in rows if row.model_name and row.failure_count is not none %}
        {% set model = graph.nodes[graph.nodes[row.test_unique_id].attached_node] %}
        {% set filters = groups.setdefault(model.relation_name, {}) %}
        {% set predicate = row.rule_parameters.where or 'true' %}
        {% if row.test_type in ['unique','relationships'] %}
            {% set predicate = '(' ~ predicate ~ ') and ' ~ row.column_names[0] ~ ' is not null' %}
        {% endif %}
        {% do filters.setdefault(predicate, []).append(row) %}
    {% endfor %}
    {% for relation, filters in groups.items() %}
        {% set sql %}
            select {% for predicate in filters %}
                count(*) filter (where {{ predicate }}) as n{{ loop.index }}{{ ',' if not loop.last }}
            {% endfor %} from {{ relation }}
        {% endset %}
        {% set counts = run_query(sql).rows[0] %}
        {% for group in filters.values() %}
            {% set total = counts[loop.index0] | int %}
            {% for row in group %}
                {% do row.update({'evaluated_rows': total}) %}
            {% endfor %}
        {% endfor %}
    {% endfor %}
{% endmacro %}

{% macro log_data_quality_results(results) %}
    {% if not execute or not results %}{% do return('') %}{% endif %}
    {% set rows = [] %}
    {% for res in results if res.node.resource_type == 'test' %}
        {% do rows.append(dq_result(res)) %}
    {% endfor %}
    {% if not rows %}{% do return('') %}{% endif %}
    {% if run_query("select to_regclass('metadata.data_quality_results')").rows[0][0] is none %}
        {% do exceptions.warn('Initialize the warehouse before running data quality checks.') %}
        {% do return('') %}
    {% endif %}
    {% do dq_count_rows(rows) %}
    {% set save %}
        with saved as (
            insert into metadata.data_quality_results (
                invocation_id, airflow_run_id, test_unique_id, model_name, target_layer,
                rule_id, rule_version, rule_parameters, test_name, test_type, dimension,
                column_names, severity, status, evaluated_rows, failure_count, metric_name,
                actual_value, comparison_operator, threshold_value, metric_unit, execution_time_s,
                failed_records_query, error_message, executed_at
            )
            select invocation_id, airflow_run_id, test_unique_id, model_name, target_layer,
                rule_id, rule_version, rule_parameters, test_name, test_type, dimension,
                column_names, severity, status, evaluated_rows, failure_count, metric_name,
                actual_value, comparison_operator, threshold_value, metric_unit, execution_time_s,
                failed_records_query, error_message, executed_at
            from jsonb_populate_recordset(null::metadata.data_quality_results,
                '{{ tojson(rows) | replace("'", "''") }}'::jsonb)
            on conflict (invocation_id, test_unique_id) do nothing
            returning *
        ), links as (
            insert into metadata.data_quality_transforms (result_id, transform_id, source_loaded_at)
            select s.result_id, t.transform_id, t.source_loaded_at
            from saved s join metadata.transform_log t
              on t.last_invocation_id = s.invocation_id
             and t.model_name = s.model_name and t.target_layer = s.target_layer
             and t.status = 'SUCCESS'
        )
        select test_unique_id, result_id from saved where failure_count > 0
    {% endset %}
    {% set failed = run_query(save) %}
    {% for failure in failed.rows %}
        {% set row = rows | selectattr('test_unique_id', 'equalto', failure[0]) | first %}
        {% if row.failed_records_query %}
            {% do dq_capture_failures(row, failure[1] | int) %}
        {% endif %}
    {% endfor %}
{% endmacro %}
