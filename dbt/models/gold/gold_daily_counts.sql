-- Jumlah gempa per hari (tanggal UTC).
-- Materialization: table. Agregat kecil dari silver yang juga dibangun ulang
-- penuh tiap run, jadi rebuild penuh paling sederhana dan selalu konsisten.

select
    cast(event_time_utc as date) as event_date_utc,
    count(*) as event_count,
    count(*) filter (where magnitude >= 5.0) as m5_plus_count,
    count(*) filter (where felt_description is not null) as felt_count,
    max(magnitude) as max_magnitude,
    round(avg(magnitude), 2) as avg_magnitude
from {{ ref('silver_earthquakes') }}
group by 1
