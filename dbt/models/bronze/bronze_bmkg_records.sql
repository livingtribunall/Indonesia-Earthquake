-- Staging tipis di atas file bronze BMKG: satu baris per record gempa per file.
-- Tidak ada casting/parsing di sini (itu tugas silver), hanya membaca JSON mentah
-- dan meratakan `Infogempa.gempa`, yang berupa object tunggal di feed latest dan
-- list di feed m5/felt.
--
-- Materialization: incremental (append), bukan view/full rebuild. Di prod file
-- bronze ada di R2 dan run tiap 15 menit; membaca SEMUA file tiap run akan
-- menghabiskan kuota baca gratis R2 dalam hitungan minggu. Run incremental hanya
-- membaca partisi dt beberapa hari terakhir (var bronze_lookback_days, dipangkas
-- lewat hive partitioning sehingga file lama tidak dibuka) dan melewati file
-- yang sudah dimuat. `dbt build --full-refresh` membaca ulang semuanya.
-- Bronze append-only, jadi file yang sudah dimuat tidak pernah berubah.

{{ config(incremental_strategy='append') }}

with files as (
    select
        filename as source_file,
        json as payload
    from read_json_objects(
        '{{ bronze_bmkg_glob() }}',
        filename = true,
        format = 'auto',
        hive_partitioning = true
    )
    {% if is_incremental() %}
    where dt >= '{{ bronze_min_dt() }}'
        and filename not in (select source_file from {{ this }})
    {% endif %}
),

tagged as (
    select
        source_file,
        -- feed & waktu ingest diambil dari path: bmkg/{feed}/dt=.../{feed}_{ts}.json
        regexp_extract(source_file, 'bmkg[/\\]([a-z0-9]+)[/\\]', 1) as feed,
        strptime(
            regexp_extract(source_file, '_([0-9]{8}T[0-9]{6}Z)\.json$', 1),
            '%Y%m%dT%H%M%SZ'
        ) as ingested_at,
        case json_type(payload, '$.Infogempa.gempa')
            when 'ARRAY' then json_extract(payload, '$.Infogempa.gempa')
            else json_array(json_extract(payload, '$.Infogempa.gempa'))
        end as records
    from files
),

exploded as (
    select
        source_file,
        feed,
        ingested_at,
        unnest(cast(records as json[])) as record
    from tagged
)

select
    source_file,
    feed,
    ingested_at,
    json_extract_string(record, '$.Tanggal') as date_wib_raw,
    json_extract_string(record, '$.Jam') as time_wib_raw,
    json_extract_string(record, '$.DateTime') as datetime_utc_raw,
    json_extract_string(record, '$.Coordinates') as coordinates_raw,
    json_extract_string(record, '$.Lintang') as latitude_raw,
    json_extract_string(record, '$.Bujur') as longitude_raw,
    json_extract_string(record, '$.Magnitude') as magnitude_raw,
    json_extract_string(record, '$.Kedalaman') as depth_raw,
    json_extract_string(record, '$.Wilayah') as region_raw,
    json_extract_string(record, '$.Potensi') as potential_raw,
    json_extract_string(record, '$.Dirasakan') as felt_raw,
    json_extract_string(record, '$.Shakemap') as shakemap_raw
from exploded
