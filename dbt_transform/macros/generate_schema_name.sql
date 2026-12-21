{% macro generate_schema_name(custom_schema_name, node) -%}
    {%- set default_schema = target.schema -%}
    {%- if custom_schema_name is none -%}
        {{ default_schema }}
    {%- else -%}
        {{ custom_schema_name | trim }}
    {%- endif -%}
{%- endmacro %}

{% macro prepare_silver_changes(entity, id, daily) %}
    {% set staging = ref('stg_' ~ entity) %}
    {% set ledger = this.incorporate(path={'identifier': this.identifier ~ '_batches'}) %}
    create table if not exists {{ ledger }} (batch_id text primary key);
    {% if not is_incremental() %}
        truncate {{ ledger }};
    {% endif %}
    create temporary table silver_new_batches on commit drop as
        select distinct s.batch_id from {{ staging }} s
        where not exists (select 1 from {{ ledger }} b where b.batch_id = s.batch_id);
    {% if is_incremental() %}
        create temporary table silver_changed_keys on commit drop as
            select distinct s.{{ id }}{% if daily %}, s.snapshot_date{% endif %}
            from {{ staging }} s
            join pg_temp.silver_new_batches b using (batch_id)
            {% if daily %}
                union
                select s.{{ id }}, s.snapshot_date
                from {{ staging }} s
                join {{ ref('int_' ~ entity ~ '_latest') }} a using ({{ id }})
                where not exists (select 1 from {{ this }} t where t.{{ id }} = s.{{ id }})
            {% endif %};
        delete from {{ this }} t using pg_temp.silver_changed_keys k
        where t.{{ id }} = k.{{ id }}
        {% if daily %}and t.snapshot_date = k.snapshot_date{% endif %};
        {% if daily %}
            delete from {{ this }} t where not exists (
                select 1 from {{ ref('int_' ~ entity ~ '_latest') }} a where a.{{ id }} = t.{{ id }}
            );
        {% endif %}
    {% endif %}
{% endmacro %}

{% macro finish_silver_changes() %}
    {% set ledger = this.incorporate(path={'identifier': this.identifier ~ '_batches'}) %}
    insert into {{ ledger }} (batch_id) select batch_id from pg_temp.silver_new_batches
{% endmacro %}
