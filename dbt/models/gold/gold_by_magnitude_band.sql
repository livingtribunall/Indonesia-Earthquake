-- Jumlah gempa per rentang magnitudo.
-- Materialization: table, dengan alasan yang sama seperti gold_daily_counts.
-- Rentang selalu muncul semua (termasuk yang 0 event) supaya chart stabil.

with bands as (
    select * from (values
        (1, '< 3.0', null, 3.0),
        (2, '3.0 - 3.9', 3.0, 4.0),
        (3, '4.0 - 4.9', 4.0, 5.0),
        (4, '5.0 - 5.9', 5.0, 6.0),
        (5, '6.0 - 6.9', 6.0, 7.0),
        (6, '>= 7.0', 7.0, null)
    ) as t(band_order, magnitude_band, min_magnitude, max_magnitude_exclusive)
)

select
    b.band_order,
    b.magnitude_band,
    cast(b.min_magnitude as double) as min_magnitude,
    cast(b.max_magnitude_exclusive as double) as max_magnitude_exclusive,
    count(e.event_id) as event_count,
    count(e.event_id) filter (where e.felt_description is not null) as felt_count
from bands as b
left join {{ ref('silver_earthquakes') }} as e
    on (b.min_magnitude is null or e.magnitude >= b.min_magnitude)
    and (b.max_magnitude_exclusive is null or e.magnitude < b.max_magnitude_exclusive)
group by all
