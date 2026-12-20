-- Dijalankan otomatis oleh image clickhouse-server saat volume masih kosong
-- (/docker-entrypoint-initdb.d). Database `bmkg` dibuat lewat CLICKHOUSE_DB.

-- Satu baris per (event_id, feed). Producer mengirim ulang record yang sama tiap
-- putaran polling, jadi ReplacingMergeTree(ingested_at) membuang versi lama saat
-- merge di background dan menyisakan yang terbaru per event per feed.
-- Kunci tetap ikut `feed` karena tiap feed membawa kolom yang berbeda
-- (potential hanya di latest/m5, felt_description di latest/felt, shakemap di
-- latest); penggabungan per event_id dilakukan di view di bawah.
CREATE TABLE IF NOT EXISTS bmkg.earthquake_records
(
    event_id String,
    feed LowCardinality(String),
    ingested_at DateTime('UTC'),
    event_time_utc DateTime('UTC'),
    latitude Float64,
    longitude Float64,
    magnitude Float64,
    depth_km Nullable(Float64),
    region Nullable(String),
    potential Nullable(String),
    felt_description Nullable(String),
    felt_mmi_max Nullable(UInt8),
    shakemap Nullable(String),
    -- waktu baris masuk ClickHouse; inserted_at - ingested_at = latency producer -> ClickHouse
    inserted_at DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(ingested_at)
ORDER BY (event_id, feed);

-- Setara silver_earthquakes: satu baris per event_id, kolom non-null dari record
-- terbaru (seri -> prioritas latest > felt > m5). Agregasi ini juga membuat
-- hasilnya benar walau merge ReplacingMergeTree belum terjadi (duplikat belum dibuang).
CREATE VIEW IF NOT EXISTS bmkg.earthquakes AS
WITH ranked AS (
    SELECT
        *,
        (ingested_at, -multiIf(feed = 'latest', 1, feed = 'felt', 2, 3)) AS recency,
        -- flag terpisah: alias `felt_description` di SELECT luar menimpa nama kolom
        felt_description IS NOT NULL AS has_felt
    FROM bmkg.earthquake_records
)
SELECT
    event_id,
    any(event_time_utc) AS event_time_utc,
    any(latitude) AS latitude,
    any(longitude) AS longitude,
    any(magnitude) AS magnitude,
    argMaxIf(depth_km, recency, depth_km IS NOT NULL) AS depth_km,
    argMaxIf(region, recency, region IS NOT NULL) AS region,
    argMaxIf(potential, recency, potential IS NOT NULL) AS potential,
    argMaxIf(felt_description, recency, felt_description IS NOT NULL) AS felt_description,
    argMaxIf(felt_mmi_max, recency, has_felt) AS felt_mmi_max,
    argMaxIf(shakemap, recency, shakemap IS NOT NULL) AS shakemap,
    arrayStringConcat(arraySort(groupUniqArray(feed)), ',') AS feeds,
    min(ingested_at) AS first_ingested_at,
    max(ingested_at) AS last_ingested_at,
    min(inserted_at) AS first_inserted_at
FROM ranked
GROUP BY event_id;
