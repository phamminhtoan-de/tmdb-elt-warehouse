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
    create table if not exists {{ ledger }} (batch_id text primary key, loaded_at timestamptz);
    alter table {{ ledger }} add column if not exists loaded_at timestamptz;
    {% if not is_incremental() %}
        truncate {{ ledger }};
    {% endif %}
    create temporary table silver_batches on commit drop as
        select batch_id, max(loaded_at) as loaded_at from {{ staging }} group by batch_id;
    {% if is_incremental() %}
        {# Recompute this model when a batch disappeared or was replaced.
           Removed tombstones leave no key in the current active rows. #}
        do $refresh$
        begin
            if exists (
                select batch_id, loaded_at from {{ ledger }}
                except
                select batch_id, loaded_at from pg_temp.silver_batches
            ) then
                truncate {{ this }}, {{ ledger }};
            end if;
        end $refresh$;
        create temporary table silver_changed_keys on commit drop as
            select distinct s.{{ id }}{% if daily %}, s.snapshot_date{% endif %}
            from {{ staging }} s
            where not exists (select 1 from {{ ledger }} b where b.batch_id = s.batch_id)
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
    insert into {{ ledger }} (batch_id, loaded_at)
    select batch_id, loaded_at from pg_temp.silver_batches
    on conflict (batch_id) do nothing
{% endmacro %}

{% macro remove_replaced_batches(entity) %}
    {% if is_incremental() %}
        {# COPY assigns the same loaded_at to every row in a batch transaction. #}
        delete from {{ this }} t using (
            select batch_id, loaded_at from {{ this }}
            except
            select batch_id, loaded_at from {{ source('bronze', entity) }}
        ) stale
        where t.batch_id = stale.batch_id and t.loaded_at = stale.loaded_at
    {% endif %}
{% endmacro %}

{% macro remove_stale_snapshots(entity, dimension, id, key) %}
    delete from {{ this }} t
    where not exists (
        select 1
        from {{ ref('int_' ~ entity ~ '_daily_dedup') }} s
        join {{ ref(dimension) }} d using ({{ id }})
        where d.{{ key }} = t.{{ key }}
          and to_char(s.snapshot_date, 'YYYYMMDD')::int = t.snapshot_date_key
    )
{% endmacro %}
