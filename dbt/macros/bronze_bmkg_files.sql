{#
  Sumber bronze BMKG, mengikuti STORAGE_BACKEND (sama dengan ingestion).
  Menghasilkan SELECT dengan kolom: source_file (key bronze), payload (json mentah).
  - local:      file JSON di {LOCAL_DATA_DIR}/bronze/bmkg/... (relatif terhadap root repo)
  - motherduck: tabel append-only raw.bmkg_files (diisi ingestion)
#}
{% macro bronze_bmkg_files() -%}
    {%- set backend = env_var('STORAGE_BACKEND', 'local') | trim | lower -%}
    {%- if backend == 'motherduck' -%}
        select source_file, cast(payload as json) as payload
        from {{ source('raw', 'bmkg_files') }}
    {%- else -%}
        select filename as source_file, json as payload
        from read_json_objects(
            '{{ env_var('LOCAL_DATA_DIR', './data') }}/bronze/bmkg/*/dt=*/*.json',
            filename = true,
            format = 'auto'
        )
    {%- endif -%}
{%- endmacro %}
