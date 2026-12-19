{#
  Glob file bronze BMKG, mengikuti STORAGE_BACKEND (sama dengan ingestion):
  - local: {LOCAL_DATA_DIR}/bronze/bmkg/...  (relatif terhadap root repo, tempat dbt dijalankan)
  - r2:    r2://{R2_BUCKET}/bronze/bmkg/...   (kredensial dari secret di profiles.yml)
#}
{% macro bronze_bmkg_glob() -%}
    {%- set backend = env_var('STORAGE_BACKEND', 'local') | trim | lower -%}
    {%- if backend == 'r2' -%}
        r2://{{ env_var('R2_BUCKET') }}/bronze/bmkg/*/dt=*/*.json
    {%- else -%}
        {{ env_var('LOCAL_DATA_DIR', './data') }}/bronze/bmkg/*/dt=*/*.json
    {%- endif -%}
{%- endmacro %}

{# Batas bawah partisi dt untuk run incremental: hari ini (UTC) dikurangi lookback. #}
{% macro bronze_min_dt() -%}
    {#- run_started_at: waktu mulai run dbt, dalam UTC -#}
    {%- set lookback = modules.datetime.timedelta(days=var('bronze_lookback_days') | int) -%}
    {{- (run_started_at.date() - lookback).isoformat() -}}
{%- endmacro %}
