# CLAUDE.md — Indonesia Earthquake Data Platform

Proyek portfolio data engineering: pipeline data gempa Indonesia dari BMKG,
dimodelkan dengan pola medallion (bronze → silver → gold), ditampilkan di
dashboard publik, plus fitur text-to-SQL "Tanya data gempa".

**Constraint utama: semua infra harus GRATIS dan tanpa kartu kredit.**
Jangan pernah menyarankan atau menambahkan layanan berbayar / trial.

---

## Cara kerja yang saya mau

- Komunikasi pakai Bahasa Indonesia santai. Langsung ke inti, tanpa basa-basi.
- **Perubahan minimal & terarah.** Jangan rewrite file yang sudah jalan kalau
  yang diminta cuma bagian kecil.
- **Ikuti arsitektur yang sudah ada** (lihat bagian Arsitektur). Kalau menurutmu
  arsitekturnya perlu diubah, jelaskan alasannya dan TANYA dulu, jangan langsung ubah.
- **Jangan over-engineering.** Tidak perlu Kubernetes, Airflow, Spark, Terraform,
  microservice, dll. Data ini kecil (puluhan–ribuan baris per bulan).
- Jangan tambah dependency baru tanpa bilang dulu kenapa butuh.
- Kalau memberi kode, berikan **file utuh yang bisa langsung jalan**, bukan potongan.
- Kerjakan per fase (lihat Roadmap). Jangan loncat ke fase berikutnya sebelum
  fase sekarang selesai dan teruji.
- Setelah selesai satu task: jalankan lint + test yang relevan, lalu ringkas apa
  yang berubah dalam beberapa baris.

---

## Sumber data

### BMKG (sumber utama)

| Endpoint | Isi |
|---|---|
| `https://www.bmkg.go.id/publik/gempa` | 1 gempa terbaru (JSON) |
| `https://www.bmkg.go.id/publik/gempa/m5` | 15 gempa terbaru M ≥ 5.0 (JSON) |
| `https://www.bmkg.go.id/publik/gempa/dirasakan` | 15 gempa terbaru yang dirasakan (JSON) |
| `https://cdn.bmkg.go.id/{Shakemap}` | Gambar shakemap (nama file dari field `Shakemap`) |

Versi XML tersedia di `/publik/xml/gempa`, `/publik/xml/gempa/m5`, `/publik/xml/gempa/dirasakan`.
Pakai JSON.

### Struktur JSON (terverifikasi 2026-12-20, contoh di `tests/fixtures/`)

```
{"Infogempa": {"gempa": <isi>}}
```
- `latest`: `gempa` = **object tunggal**.
- `m5` dan `felt`: `gempa` = **list** (15 item).
- Casing key persis seperti di bawah (PascalCase; wrapper `Infogempa` dan `gempa`).
- **Semua nilai bertipe string**, tidak ada number/null/nested object.
  Parsing dan casting dilakukan di layer silver, BUKAN saat ingestion.

Field per feed (✓ = ada):

| Field | Contoh | latest | m5 | felt |
|---|---|---|---|---|
| `Tanggal` | `"19 Des 2026"` (bulan bahasa Indonesia) | ✓ | ✓ | ✓ |
| `Jam` | `"13:03:03 WIB"` | ✓ | ✓ | ✓ |
| `DateTime` | `"2026-12-19T06:03:03+00:00"` (UTC) | ✓ | ✓ | ✓ |
| `Coordinates` | `"-4.92,130.44"` (lat,lon; 2 desimal, nol di belakang tetap ada: `"3.00"`) | ✓ | ✓ | ✓ |
| `Lintang` / `Bujur` | `"4.92 LS"` / `"130.44 BT"` (tanpa tanda minus) | ✓ | ✓ | ✓ |
| `Magnitude` | `"5.9"` | ✓ | ✓ | ✓ |
| `Kedalaman` | `"15 km"` | ✓ | ✓ | ✓ |
| `Wilayah` | lihat catatan | ✓ | ✓ | ✓ |
| `Potensi` | `"Tidak berpotensi tsunami"` | ✓ | ✓ | – |
| `Dirasakan` | `"II-III Banda"` (teks bebas) | ✓ | – | ✓ |
| `Shakemap` | `"20261219130303.mmi.jpg"` | ✓ | – | – |

Catatan parsing:
- Field yang tidak ada di suatu feed → `null` di silver. Bronze model harus
  menormalkan object (latest) dan list (m5/felt) menjadi baris.
- Sumber koordinat: pakai `Coordinates` (sudah bertanda), bukan `Lintang`/`Bujur`.
- `Wilayah` **beda format antar-feed untuk event yang sama**, bahkan angkanya bisa beda:
  m5 `"102 km BaratLaut SABURAIJUA-NTT"` vs felt/latest
  `"Pusat gempa berada di laut 103 km barat laut Saburaijua"`.
- `Potensi` juga bisa beda untuk event yang sama (latest vs m5).
- `Dirasakan` adalah teks bebas dengan format tidak konsisten
  (`"II-III Parigi"`, `"II - III Padang Panjang"`, daftar dipisah koma). Simpan apa
  adanya sebagai `felt_description`; turunkan `felt_mmi_max` (integer, MMI Romawi
  tertinggi yang ditemukan) bila bisa di-parse, selain itu `null`.

**Aturan pemakaian:**
- Rate limit: 60 request/menit per IP. Kita cuma butuh 3 request per run.
- Wajib mencantumkan BMKG sebagai sumber data (di README dan footer dashboard),
  sesuai https://www.bmkg.go.id/ketentuan-penggunaan.

**Keterbatasan:** BMKG hanya memberi data terbaru (maks 15 per feed), tanpa
riwayat. Artinya dataset terbentuk dari akumulasi sejak pipeline pertama kali jalan.
Feed saling overlap antar-run dan antar-endpoint → **deduplikasi wajib**.

### Tidak ada event ID

BMKG tidak memberi ID unik. Buat `event_id` di silver sebagai hash dari
`DateTime` + `Coordinates` + `Magnitude` setelah normalisasi:
`DateTime` → timestamp UTC, latitude/longitude/magnitude → numeric, lalu
diformat ulang secara konsisten sebelum di-hash (supaya `"3.00"` dan `"3.0"`
tidak menghasilkan ID berbeda). **Jangan** ikutkan `Wilayah`, `Potensi`, atau
`Dirasakan` di hash karena teksnya beda antar-feed.

Kalau di data nyata ternyata ada revisi magnitudo untuk event yang sama,
diskusikan dulu dengan saya sebelum mengubah logika dedup.

**Aturan dedup (satu baris per `event_id`):**
- Kolom yang sama di semua feed (waktu, koordinat, magnitudo, kedalaman):
  identik, ambil dari mana saja.
- `region`: ambil dari record dengan `_ingested_at` paling baru; kalau seri,
  prioritas feed `latest` > `felt` > `m5` (format kalimat lengkap lebih dulu).
- `potential`, `felt_description`, `felt_mmi_max`, `shakemap`: ambil nilai
  non-null dari record paling baru (aturan prioritas sama), karena tiap field
  hanya ada di sebagian feed.
- Simpan juga daftar feed tempat event muncul (mis. `feeds`) untuk keperluan
  audit.

### Backfill historis (OPSIONAL, Fase 4+)

Untuk data historis bisa pakai USGS FDSN Event API (publik, gratis) dengan filter
bounding box Indonesia. Simpan sebagai sumber terpisah (`source = 'usgs'`), jangan
dicampur dengan BMKG di bronze. Jangan dikerjakan sebelum saya minta.

---

## Arsitektur

```
BMKG API ──(GitHub Actions cron ~15 menit)──> MotherDuck: raw.bmkg_files (bronze, JSON apa adanya)
                                                   │
                                       dbt-duckdb  ▼
                                    silver (parsed, typed, dedup)
                                                   │
                                                   ▼
                                    gold (agregat untuk dashboard, di MotherDuck)
                                                   │
                              ┌────────────────────┘
                              ▼
            Streamlit Community Cloud: dashboard + "Tanya data gempa" (text-to-SQL)
```

Mode lokal (Fase 4): `docker compose --profile streaming up`
→ Redpanda → consumer Python → ClickHouse → Grafana, dengan sumber BMKG yang sama.

### Stack

| Komponen | Pilihan | Catatan |
|---|---|---|
| Bahasa | Python 3.12 | |
| Package manager | `uv` | |
| HTTP | `httpx` | timeout + retry sederhana |
| Penyimpanan bronze | MotherDuck, tabel `raw.bmkg_files` | lokal: folder `data/`. Cloudflare R2 ditolak: butuh kartu kredit |
| Transformasi | `dbt-core` + `dbt-duckdb` | |
| Warehouse serving | MotherDuck | lokal: file `.duckdb` |
| Orkestrasi | GitHub Actions (cron) | bukan Airflow |
| Dashboard | Streamlit | |
| LLM (text-to-SQL) | free tier (Gemini / Groq) | provider bisa diganti via env |
| Lint | `ruff check` | tanpa `ruff format` (gaya 1 baris kosong antar def/class) |
| Test | `pytest` + dbt tests | |

---

## Struktur folder

```
indonesia-earthquake-data-platform/
├── CLAUDE.md
├── README.md
├── pyproject.toml
├── .env.example
├── .github/workflows/
│   ├── ingest.yml          # cron: ingest → dbt build
│   └── ci.yml              # PR: ruff + pytest + dbt build (lokal)
├── ingestion/
│   ├── __init__.py
│   ├── bmkg.py             # fetch 3 endpoint, tanpa transformasi
│   ├── storage.py          # tulis ke MotherDuck atau folder lokal (berdasarkan env)
│   └── main.py             # entrypoint: python -m ingestion.main
├── dbt/
│   ├── dbt_project.yml
│   ├── profiles.yml        # target: local (duckdb file) & prod (motherduck)
│   └── models/
│       ├── bronze/         # source + staging tipis dari bronze (file JSON / raw.bmkg_files)
│       ├── silver/         # parsed, typed, dedup → silver_earthquakes
│       └── gold/           # agregat per wilayah / magnitudo / waktu
├── app/
│   ├── streamlit_app.py
│   ├── pages/              # halaman "Tanya data gempa"
│   └── text_to_sql.py
├── streaming/              # Fase 4 saja
│   └── consumer.py
├── docker-compose.yml      # Fase 4 saja (profile: streaming)
├── tests/
│   ├── fixtures/           # contoh respons BMKG nyata
│   └── test_*.py
└── data/                   # output lokal, di-.gitignore
```

### Layout bronze

```
bronze/bmkg/{feed}/dt=YYYY-MM-DD/{feed}_{YYYYMMDDTHHMMSSZ}.json
```
`feed` ∈ `latest`, `m5`, `felt`. Simpan respons mentah apa adanya + metadata
`_ingested_at` (UTC) di nama file. Bronze bersifat append-only, jangan pernah
dimodifikasi atau dihapus.

Di prod (`STORAGE_BACKEND=motherduck`) bronze adalah tabel `raw.bmkg_files`
(`source_file` = key di atas, `payload` = teks JSON apa adanya), satu baris per
respons. Model dbt `bronze_bmkg_records` membaca file lokal atau tabel ini
tergantung `STORAGE_BACKEND`.

---

## Konvensi

- Gaya kode Python: **1 baris kosong** antar class/function/method (termasuk di
  level atas modul), bukan 2 seperti PEP 8. Karena itu `ruff format` tidak dipakai
  (formatter itu selalu memaksa 2 baris); cukup `ruff check`.
- Semua timestamp disimpan dalam **UTC**. Konversi ke WIB hanya di layer tampilan.
- Nama tabel/kolom dbt: `snake_case`, bahasa Inggris (`magnitude`, `depth_km`,
  `region`, `felt_description`, `felt_mmi_max`, `potential`, `shakemap`,
  `event_time_utc`, `latitude`, `longitude`).
- Konfigurasi lewat environment variable, tidak ada nilai hardcode. Daftar ada di
  `.env.example`. **Jangan pernah commit `.env` atau kredensial.**
- Ingestion harus idempotent dan tidak gagal total kalau satu endpoint error:
  log error-nya, lanjutkan endpoint lain, dan exit non-zero di akhir kalau ada yang gagal.
- Model silver/gold memakai materialization `incremental` atau `table`, pilih
  yang paling sederhana yang masih benar. Jelaskan pilihannya di komentar model.

### Environment variables

```
STORAGE_BACKEND=local            # local | motherduck
LOCAL_DATA_DIR=./data
DBT_TARGET=local                 # local | prod
MOTHERDUCK_TOKEN=
MOTHERDUCK_DATABASE=indonesia_earthquake
LLM_PROVIDER=gemini              # gemini | groq
LLM_API_KEY=
LLM_MODEL=                       # opsional; default gemini-flash-lite-latest / llama-3.3-70b-versatile
TELEGRAM_BOT_TOKEN=              # Fase 2
TELEGRAM_CHAT_ID=                # Fase 2
POLL_INTERVAL_SECONDS=           # Fase 4 (streaming lokal); default 60, minimal 30
CLICKHOUSE_USER=                 # Fase 4; default bmkg
CLICKHOUSE_PASSWORD=             # Fase 4; default bmkg
GRAFANA_ADMIN_PASSWORD=          # Fase 4; default admin
```

---

## Perintah

```bash
uv sync                                   # install dependency
uv run python -m ingestion.main           # ingest sekali (STORAGE_BACKEND=local)
uv run dbt build --project-dir dbt --profiles-dir dbt --target local
uv run streamlit run app/streamlit_app.py
uv run ruff check .                       # lint (JANGAN pakai `ruff format`, lihat Konvensi)
uv run pytest
```

---

## Roadmap

### Fase 1 — MVP pipeline (kerjakan ini dulu)
1. Scaffold `pyproject.toml`, `.gitignore`, `.env.example`, struktur folder.
2. Fetch ketiga endpoint BMKG, simpan sebagai fixture, laporkan struktur aslinya ke saya.
3. `ingestion/` → tulis ke bronze (lokal dulu, MotherDuck menyusul lewat `STORAGE_BACKEND`).
4. dbt: bronze source → `silver_earthquakes` (parse, cast, `event_id`, dedup).
5. dbt: gold minimal → `gold_daily_counts`, `gold_by_region`, `gold_by_magnitude_band`.
6. Test pytest untuk parser + dbt tests dasar (`unique` & `not_null` pada `event_id`).
7. Workflow `ingest.yml` (cron `*/15 * * * *` + `workflow_dispatch`) dan `ci.yml`.
8. Streamlit minimal (`app/streamlit_app.py`): peta titik gempa dari
   `silver_earthquakes` + tabel 20 gempa terakhir (waktu ditampilkan dalam WIB),
   footer "Sumber data: BMKG". Baca dari DuckDB lokal atau MotherDuck sesuai
   `DBT_TARGET`. Belum perlu filter, chart, atau text-to-SQL — itu Fase 3.

**Selesai jika:** `ingest → dbt build` jalan lokal tanpa error, workflow
GitHub Actions berhasil menulis ke MotherDuck, dan Streamlit minimal
tampil di lokal dengan data nyata.

### Fase 2 — Kualitas & alert
- dbt tests: rentang magnitudo (0–10), latitude (-15–10), longitude (90–145),
  `depth_km >= 0`, `accepted_values` untuk feed.
- Source freshness check.
- Notifikasi Telegram kalau workflow gagal atau ada gempa baru M ≥ 5.
- Keep-alive: scheduled workflow di repo publik bisa dinonaktifkan GitHub kalau
  repo tidak ada aktivitas selama ±60 hari. Tambahkan commit otomatis kecil
  (mis. update `status.json`) supaya tetap aktif.

### Fase 3 — Dashboard & text-to-SQL
- Kembangkan Streamlit minimal dari Fase 1 (jangan buat ulang dari nol):
  tambah tren harian, top wilayah, sebaran magnitudo, filter magnitudo/tanggal,
  dan detail event (termasuk gambar shakemap). Deploy ke Streamlit Community Cloud.
- Text-to-SQL:
  - Konteks prompt diambil dari `description` model & kolom di dbt (`schema.yml`),
    bukan ditulis ulang manual.
  - **Read-only:** koneksi read-only, hanya izinkan satu statement `SELECT`, tolak
    DDL/DML, paksa `LIMIT`.
  - SQL yang dihasilkan **tidak** ditampilkan ke user (diputuskan 2026-12-20).
  - Eval set: `app/eval/questions.yaml` (±20 pertanyaan + SQL yang benar),
    script untuk mengukur akurasi eksekusi.

### Fase 4 — Mode streaming lokal (opsional)
- `docker-compose.yml` dengan profile `streaming`: Redpanda, ClickHouse, Grafana.
- Producer polling BMKG → topic `bmkg.earthquakes.raw` → consumer → ClickHouse
  (`ReplacingMergeTree` berdasarkan `event_id`).
- README: bandingkan micro-batch serverless vs streaming (latency, biaya, kompleksitas).

---

## README (target akhir)

README harus memuat: diagram arsitektur, cara menjalankan lokal dengan satu
perintah, link demo, alasan memilih tiap tool beserta trade-off-nya, angka nyata
(jumlah event, latency ingest → dashboard, biaya = Rp0), keterbatasan data BMKG,
dan atribusi BMKG.

---

## Hal yang TIDAK boleh

- Menambahkan layanan berbayar, trial, atau yang butuh kartu kredit.
- Memakai data, kode, atau nama sistem dari kantor/klien saya.
- Mengubah atau menghapus data bronze.
- Commit secret, `.env`, file `.duckdb`, atau folder `data/`.
- Menjalankan request ke BMKG dalam loop/berulang di luar kebutuhan (hormati rate limit).
