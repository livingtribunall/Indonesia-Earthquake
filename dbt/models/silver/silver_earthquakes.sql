-- Satu baris per event gempa: parsed, typed, dedup lintas run & lintas feed.
--
-- Materialization: table (dibangun ulang penuh dari seluruh bronze tiap run).
-- Data kecil (ribuan baris), dan aturan dedup "nilai non-null terbaru per kolom
-- + daftar feed" jauh lebih sederhana dan pasti benar sebagai rebuild penuh
-- dibanding merge incremental. Evaluasi ulang kalau jumlah file bronze membuat
-- build lambat.
--
-- Record yang field kuncinya (waktu, koordinat, magnitudo) tidak bisa di-parse
-- dibuang di sini, karena bronze immutable: satu record rusak tidak boleh
-- membuat silver gagal selamanya.

with parsed as (
    select
        feed,
        ingested_at,
        timezone('UTC', try_cast(datetime_utc_raw as timestamptz)) as event_time_utc,
        try_cast(trim(split_part(coordinates_raw, ',', 1)) as double) as latitude,
        try_cast(trim(split_part(coordinates_raw, ',', 2)) as double) as longitude,
        try_cast(trim(magnitude_raw) as double) as magnitude,
        try_cast(regexp_extract(depth_raw, '([0-9]+(\.[0-9]+)?)', 1) as double) as depth_km,
        nullif(trim(region_raw), '') as region,
        nullif(trim(potential_raw), '') as potential,
        nullif(trim(felt_raw), '') as felt_description,
        -- MMI tertinggi dari teks bebas, mis. "III-IV Bima, II - III Dompu" -> 4
        list_max(list_transform(
            regexp_extract_all(felt_raw, '\b(XII|XI|IX|X|VIII|VII|VI|IV|V|III|II|I)\b'),
            lambda r: case r
                when 'I' then 1 when 'II' then 2 when 'III' then 3 when 'IV' then 4
                when 'V' then 5 when 'VI' then 6 when 'VII' then 7 when 'VIII' then 8
                when 'IX' then 9 when 'X' then 10 when 'XI' then 11 when 'XII' then 12
            end
        )) as felt_mmi_max,
        nullif(trim(shakemap_raw), '') as shakemap,
        -- prioritas saat ingested_at seri: format kalimat lengkap (latest/felt) lebih dulu
        case feed when 'latest' then 1 when 'felt' then 2 when 'm5' then 3 else 9 end
            as feed_priority
    from {{ ref('bronze_bmkg_records') }}
),

keyed as (
    select
        *,
        -- normalisasi sebelum hash supaya "3.00" dan "3.0" menghasilkan ID yang sama
        md5(
            strftime(event_time_utc, '%Y-%m-%dT%H:%M:%SZ')
            || '|' || printf('%.2f', latitude)
            || '|' || printf('%.2f', longitude)
            || '|' || printf('%.1f', magnitude)
        ) as event_id
    from parsed
    where event_time_utc is not null
        and latitude is not null
        and longitude is not null
        and magnitude is not null
),

deduped as (
    select
        event_id,
        -- kolom kunci identik untuk semua record dengan event_id yang sama
        any_value(event_time_utc) as event_time_utc,
        any_value(latitude) as latitude,
        any_value(longitude) as longitude,
        any_value(magnitude) as magnitude,
        -- kolom lain: nilai non-null dari record terbaru (lalu prioritas feed)
        first(depth_km order by ingested_at desc, feed_priority)
            filter (where depth_km is not null) as depth_km,
        first(region order by ingested_at desc, feed_priority)
            filter (where region is not null) as region,
        first(potential order by ingested_at desc, feed_priority)
            filter (where potential is not null) as potential,
        first(felt_description order by ingested_at desc, feed_priority)
            filter (where felt_description is not null) as felt_description,
        first(felt_mmi_max order by ingested_at desc, feed_priority)
            filter (where felt_description is not null) as felt_mmi_max,
        first(shakemap order by ingested_at desc, feed_priority)
            filter (where shakemap is not null) as shakemap,
        array_to_string(list_sort(list_distinct(list(feed))), ',') as feeds,
        min(ingested_at) as first_ingested_at,
        max(ingested_at) as last_ingested_at
    from keyed
    group by event_id
),

with_place_raw as (
    select
        *,
        -- Nama tempat acuan setelah "<jarak> km <arah>", untuk dua format Wilayah:
        --   felt/latest: "Pusat gempa berada di laut 201 km barat daya Seram Bagian Timur"
        --   m5:          "201 km BaratDaya SERAMBAGIANTIMUR-MALUKU"
        nullif(regexp_extract(
            region,
            '(?i)[0-9]+(?:\.[0-9]+)?\s*km\s+'
            || '(?:barat\s*daya|barat\s*laut|timur\s*laut|tenggara|utara|selatan|barat|timur)'
            || '\s+(.+)$',
            1
        ), '') as place_raw
    from deduped
),

with_place as (
    select
        *,
        -- format m5 (huruf besar semua): buang akhiran provinsi "-MALUKU";
        -- format kalimat: buang tambahan setelah koma ("Jantho, Aceh Besar" -> "Jantho")
        case
            when regexp_matches(place_raw, '[a-z]') then trim(split_part(place_raw, ',', 1))
            else trim(split_part(place_raw, '-', 1))
        end as region_place
    from with_place_raw
)

select
    event_id,
    event_time_utc,
    latitude,
    longitude,
    magnitude,
    depth_km,
    region,
    region_place,
    -- kunci grouping: huruf besar tanpa spasi/tanda baca, sehingga
    -- "Seram Bagian Timur" dan "SERAMBAGIANTIMUR" jadi satu
    nullif(regexp_replace(upper(region_place), '[^A-Z0-9]', '', 'g'), '') as region_key,
    potential,
    felt_description,
    felt_mmi_max,
    shakemap,
    feeds,
    first_ingested_at,
    last_ingested_at
from with_place
