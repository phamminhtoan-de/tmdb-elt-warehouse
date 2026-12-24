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
    create temporary table silver_batches on commit drop as
        select
            '{{ entity }}:' || batch_id as full_batch_id,
            batch_id,
            max(loaded_at) as loaded_at,
            count(*)::bigint as input_records,
            count(*) filter (where coalesce(is_deleted, false))::bigint as rejected_records
        from {{ staging }}
        group by batch_id;
    {% if not is_incremental() %}
        do $reset$
        begin
            if to_regclass('metadata.transform_log') is not null then
                update metadata.transform_log
                set status = 'STALE'
                where model_name = '{{ this.identifier }}'
                  and target_layer = 'silver_int'
                  and status = 'SUCCESS';
            end if;
        end $reset$;
    {% endif %}
    {% if is_incremental() %}
        {# Recompute this model when a batch disappeared, was replaced, or was marked STALE.
           Removed tombstones leave no key in the current active rows. #}
        do $refresh$
        begin
            if to_regclass('metadata.transform_log') is not null then
                if exists (
                    select 1
                    from metadata.transform_log tl
                    where tl.model_name = '{{ this.identifier }}'
                      and tl.target_layer = 'silver_int'
                      and tl.status = 'STALE'
                ) or exists (
                    select tl.batch_id, tl.source_loaded_at
                    from metadata.transform_log tl
                    where tl.model_name = '{{ this.identifier }}'
                      and tl.target_layer = 'silver_int'
                      and tl.status = 'SUCCESS'
                    except
                    select sb.full_batch_id, sb.loaded_at
                    from pg_temp.silver_batches sb
                ) then
                    truncate {{ this }};
                    update metadata.transform_log
                    set status = 'STALE'
                    where model_name = '{{ this.identifier }}'
                      and target_layer = 'silver_int'
                      and status = 'SUCCESS';
                end if;
            else
                truncate {{ this }};
            end if;
        end $refresh$;
        create temporary table silver_changed_keys on commit drop as
            select distinct s.{{ id }}{% if daily %}, s.snapshot_date{% endif %}
            from {{ staging }} s
            where not exists (
                select 1
                from metadata.transform_log tl
                where tl.batch_id = '{{ entity }}:' || s.batch_id
                  and tl.model_name = '{{ this.identifier }}'
                  and tl.target_layer = 'silver_int'
                  and tl.status = 'SUCCESS'
                  and tl.source_loaded_at is not distinct from s.loaded_at
            )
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
    do $finish$
    begin
        if to_regclass('metadata.transform_log') is not null then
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
                sb.full_batch_id,
                '{{ this.identifier }}',
                'silver_stg',
                'silver_int',
                sb.loaded_at,
                sb.input_records,
                greatest(0, sb.input_records - sb.rejected_records),
                greatest(0, sb.input_records - sb.rejected_records),
                0,
                sb.rejected_records,
                'SUCCESS',
                now(),
                now(),
                '{{ invocation_id }}'::uuid,
                null
            from pg_temp.silver_batches sb
            inner join metadata.batch_log b
                on b.batch_id = sb.full_batch_id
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
                error_message = null
            where transform_log.status <> 'SUCCESS'
               or transform_log.source_loaded_at is distinct from excluded.source_loaded_at;
        end if;
    end $finish$;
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
