-- Ringkasan gempa per wilayah (tempat acuan BMKG), dikelompokkan dengan region_key.
-- Materialization: table, dengan alasan yang sama seperti gold_daily_counts.

select
    coalesce(region_key, 'UNKNOWN') as region_key,
    -- label tampilan: utamakan nama berformat kalimat ("Seram Bagian Timur")
    -- dibanding format m5 ("SERAMBAGIANTIMUR"), lalu yang paling baru
    coalesce(
        first(region_place order by regexp_matches(region_place, '[a-z]') desc, event_time_utc desc)
            filter (where region_place is not null),
        'Tidak diketahui'
    ) as region_name,
    count(*) as event_count,
    count(*) filter (where magnitude >= 5.0) as m5_plus_count,
    count(*) filter (where felt_description is not null) as felt_count,
    max(magnitude) as max_magnitude,
    round(avg(magnitude), 2) as avg_magnitude,
    max(event_time_utc) as last_event_time_utc
from {{ ref('silver_earthquakes') }}
group by 1
