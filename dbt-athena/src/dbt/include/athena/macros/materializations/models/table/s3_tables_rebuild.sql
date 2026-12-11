{% macro s3_tables_recover(relation) -%}
  {%- set existing = load_relation(relation) -%}
  {%- set backup = load_relation(make_temp_relation(relation, '__bkp')) -%}
  {%- if existing is none and backup is not none -%}
    {%- set existing = relation.incorporate(type='table') -%}
    {%- do adapter.rename_s3_tables_relation(backup, existing) -%}
  {%- elif backup is not none -%}
    {%- do drop_relation(backup) -%}
  {%- endif -%}

  {#- A failed CTAS can leave a table that the relation listing skips. -#}
  {%- do drop_relation(make_temp_relation(relation, '__ha')) -%}
  {%- do drop_relation(make_temp_relation(relation, '__ha__tmp_not_partitioned')) -%}
  {{ return(existing) }}
{%- endmacro %}


{% macro s3_tables_rebuild(target_relation, compiled_code, force_batch=false) -%}
  {%- set staging_relation = make_temp_relation(target_relation, '__ha') -%}
  {%- set backup_relation = make_temp_relation(target_relation, '__bkp') -%}
  {%- set query_result = safe_create_table_as(False, staging_relation, compiled_code, 'sql', force_batch, rerun_if_exists=true) -%}

  {%- do adapter.swap_s3_tables_relation(staging_relation, target_relation, backup_relation) -%}
  {%- do drop_relation(backup_relation) -%}
  {{ return(query_result) }}
{%- endmacro %}
