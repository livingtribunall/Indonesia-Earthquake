# Indonesia Earthquake Data Platform

Pipeline data gempa Indonesia dari BMKG dengan pola medallion
(bronze → silver → gold), dashboard publik, dan fitur text-to-SQL
**"Tanya data gempa"**. Seluruh infrastrukturnya gratis, tanpa kartu kredit.

**Demo:** https://indonesia-earthquake-akemn7uyqvcvsvfpzpiqud.streamlit.app/

- Peta gempa, filter magnitudo/tanggal, tren harian, top wilayah, sebaran
  magnitudo, detail event + shakemap BMKG.
- Halaman **Tanya data gempa**: tanya dalam bahasa Indonesia ("5 gempa terbesar
  bulan ini"), AI membuat query SQL read-only, hasilnya tampil sebagai tabel.
- Notifikasi Telegram untuk gempa baru M ≥ 5 dan kalau pipeline gagal.

## Arsitektur

```mermaid
flowchart LR
    BMKG["BMKG API<br/>latest · m5 · felt"] -->|"GitHub Actions cron<br/>(tiap ~15–30 menit)"| RAW

    subgraph MD["MotherDuck (DuckDB cloud)"]
        RAW["bronze<br/>raw.bmkg_files<br/>JSON apa adanya, append-only"]
        SILVER["silver<br/>silver_earthquakes<br/>parse · cast · event_id · dedup"]
        GOLD["gold<br/>daily counts · by region · by magnitude"]
        RAW -->|dbt| SILVER -->|dbt| GOLD
    end

    SILVER --> APP["Streamlit Community Cloud<br/>dashboard + Tanya data gempa"]
    GOLD --> APP
    APP <-->|text-to-SQL| LLM["Gemini / Groq<br/>(free tier)"]
    SILVER -->|"gempa baru M ≥ 5"| TG["Telegram bot"]
```

Satu run `ingest` (GitHub Actions):

1. Ambil 3 feed BMKG (3 request) dan simpan respons mentah ke `raw.bmkg_files`.
   Kalau satu feed gagal, feed lain tetap disimpan.
2. `dbt build`: bronze → silver → gold, sekaligus menjalankan dbt tests.
3. Notifikasi Telegram untuk gempa M ≥ 5 yang belum pernah dikirim.
4. `dbt source freshness`: gagal kalau tidak ada data baru lebih dari 6 jam.
5. Kalau ada langkah yang gagal, job ditandai gagal dan notifikasi Telegram dikirim.

Workflow `keepalive` mingguan meng-commit `status.json` (ringkasan jumlah event & gempa terakhir) supaya
GitHub tidak menonaktifkan cron di repo yang sepi aktivitas.

### Model data

| Layer | Tabel | Isi |
|---|---|---|
| bronze | `raw.bmkg_files` (prod) / `data/bronze/...json` (lokal) | Respons JSON BMKG apa adanya, satu baris per request, tidak pernah diubah |
| bronze | `bronze_bmkg_records` (view) | JSON dipecah jadi satu baris per gempa per feed |
| silver | `silver_earthquakes` | Satu baris per gempa: tipe data benar, waktu UTC, `event_id`, dedup lintas feed dan lintas run |
| gold | `gold_daily_counts`, `gold_by_region`, `gold_by_magnitude_band` | Agregat siap pakai |

BMKG tidak memberi ID gempa, jadi `event_id` = md5 dari waktu UTC + koordinat +
magnitudo yang sudah dinormalisasi. Teks wilayah, potensi, dan "dirasakan" tidak
ikut di-hash karena formatnya beda antar-feed untuk gempa yang sama.

## Menjalankan lokal

Butuh Python 3.12 dan [uv](https://docs.astral.sh/uv/). Semua perintah dijalankan
dari root repo.

```bash
uv sync
cp .env.example .env     # default: STORAGE_BACKEND=local, DBT_TARGET=local

# satu perintah: ingest -> dbt build -> dashboard
uv run --env-file .env python -m ingestion.main && uv run --env-file .env dbt build --project-dir dbt --profiles-dir dbt --target local && uv run --env-file .env streamlit run app/streamlit_app.py
```

Mode lokal menyimpan bronze di `data/bronze/` dan warehouse di
`data/earthquakes.duckdb`. Untuk "Tanya data gempa", isi `LLM_API_KEY` di `.env`
(Gemini dari Google AI Studio, atau Groq dengan `LLM_PROVIDER=groq`).

Test dan lint:

```bash
uv run ruff check .
uv run pytest                                              # parser, ingestion, dbt pipeline, dashboard, text-to-SQL
uv run --env-file .env python app/eval/run_eval.py         # akurasi text-to-SQL (memanggil LLM)
```

### Konfigurasi prod

| Tempat | Variabel |
|---|---|
| GitHub Actions secrets | `MOTHERDUCK_TOKEN`, `TELEGRAM_BOT_TOKEN`, `TELEGRAM_CHAT_ID` |
| Streamlit Cloud secrets | `DBT_TARGET="prod"`, `MOTHERDUCK_DATABASE`, `MOTHERDUCK_TOKEN`, `LLM_PROVIDER`, `LLM_API_KEY` |

Daftar lengkap ada di [`.env.example`](.env.example).

## Pilihan tool dan trade-off

| Komponen | Pilihan | Kenapa | Trade-off |
|---|---|---|---|
| Orkestrasi | GitHub Actions cron | Gratis tanpa batas menit untuk repo publik, tidak perlu server | Cron tidak presisi: dijadwalkan tiap 15 menit, kenyataannya tiap ~23–60 menit (median 29). Tidak ada backfill/retry ala Airflow |
| Bronze + warehouse | MotherDuck | DuckDB di cloud, free tier tanpa kartu kredit; bronze dan warehouse di satu tempat | Bronze disimpan sebagai tabel, bukan file di object storage. Cloudflare R2 sempat dipilih tapi butuh kartu kredit |
| Transformasi | dbt-core + dbt-duckdb | SQL ter-versioning, test dan dokumentasi kolom di satu tempat; target lokal dan prod sama persis | Silver/gold dibangun ulang penuh tiap run. Murah untuk data sebesar ini, perlu `incremental` kalau datanya sudah jutaan baris |
| Engine lokal | DuckDB | Tanpa server; pipeline yang sama jalan di laptop dan di CI | Satu penulis dalam satu waktu (cukup untuk batch) |
| Dashboard | Streamlit Community Cloud | Python saja, deploy gratis langsung dari GitHub | App tidur kalau lama tidak dibuka; kontrol layout terbatas |
| Text-to-SQL | Gemini / Groq free tier lewat REST (`httpx`) | Gratis, provider bisa diganti lewat env, tanpa SDK tambahan | Kena rate limit free tier; jawaban bisa salah, jadi SQL divalidasi ketat |
| Alert | Bot Telegram | Gratis, cukup satu HTTP request | Hanya ke satu chat |

Pengaman text-to-SQL: hanya satu statement `SELECT`; hanya boleh membaca 4 tabel
silver/gold (dicek dari AST parser DuckDB, `read_csv`/scan file ditolak);
`LIMIT 200` dipaksa; koneksi lokal read-only tanpa akses file eksternal.
Konteks prompt diambil dari `description` di `schema.yml` dbt, jadi dokumentasi
model dan prompt LLM tidak pernah beda.

## Angka nyata

Per 20 Desember 2026 (pipeline mulai jalan 19 Desember 2026):

| Metrik | Nilai |
|---|---|
| Jumlah gempa unik di silver | 27 |
| Durasi satu run ingest → dbt build | ~50 detik (median 53 detik, maks 68 detik) |
| Jarak antar run cron | median 29 menit (dijadwalkan 15 menit) |
| Latency data BMKG → dashboard | biasanya ~30 menit, paling lama ~65 menit (jeda cron + 1 menit run + cache dashboard 5 menit) |
| Run ingest terjadwal yang sukses | 13 dari 13 |
| Akurasi text-to-SQL (21 pertanyaan, `gemini-flash-lite-latest`) | 18/21 = 86% execution accuracy |
| Test | 97 test pytest + dbt tests (unique, not null, rentang nilai, accepted values, freshness) |
| Biaya | **Rp0** |

## Mode streaming lokal (opsional)

Versi streaming dari pipeline yang sama, jalan di laptop dengan Docker:

```mermaid
flowchart LR
    BMKG["BMKG API"] -->|"producer Python<br/>polling tiap 60 detik"| RP["Redpanda<br/>topic bmkg.earthquakes.raw"]
    RP -->|"consumer Python<br/>parse + event_id"| CH["ClickHouse<br/>ReplacingMergeTree"]
    CH --> GF["Grafana"]
```

```bash
docker compose --profile streaming up -d --build
```

| URL | Isi |
|---|---|
| http://localhost:3000 | Grafana, dashboard "Gempa BMKG (streaming)" (login `admin`/`admin` untuk edit) |
| http://localhost:8080 | Redpanda Console, untuk melihat pesan di topic |
| http://localhost:8123 | ClickHouse HTTP (user/password default `bmkg`/`bmkg`) |

Matikan dengan `docker compose --profile streaming down` (tambah `-v` untuk
menghapus datanya juga).

- **Producer** ([streaming/producer.py](streaming/producer.py)) memakai fetch +
  retry yang sama dengan ingestion batch, lalu mengirim satu pesan per record
  gempa (mentah, tanpa parsing). Interval minimal 30 detik supaya tetap jauh di
  bawah rate limit BMKG.
- **Consumer** ([streaming/consumer.py](streaming/consumer.py)) mem-parse dengan
  logika yang sama dengan silver dbt. Kesamaan `event_id` dicek di test, dan
  saat dicoba ke data nyata 27 dari 27 event cocok dengan silver. Hasilnya di-insert
  per batch lewat HTTP ClickHouse. Offset di-commit setelah insert sukses
  (at-least-once).
- **ClickHouse**: `bmkg.earthquake_records` adalah `ReplacingMergeTree` dengan kunci
  `(event_id, feed)`, jadi record yang dikirim ulang tiap polling tidak membuat
  tabel terus membesar. View `bmkg.earthquakes` menggabungkan semua feed jadi
  satu baris per event dengan aturan yang sama seperti silver.

### Batch serverless vs streaming lokal

Diukur di data nyata yang sama (20 Desember 2026):

| | Batch (GitHub Actions + MotherDuck + dbt) | Streaming (Redpanda + ClickHouse) |
|---|---|---|
| Latency fetch BMKG → data siap di-query | ~1 menit per run, ditambah jeda cron ~30 menit (paling lama ~65 menit) | ~2 detik setelah polling; data paling lama ~1 menit (interval polling) |
| Biaya | Rp0, jalan sendiri di cloud | Rp0, tapi laptop harus terus menyala; untuk hosting 24/7 butuh VM (tidak gratis) |
| Resource | Tidak ada server | 6 container, ~750 MB RAM (ClickHouse ~400 MB) |
| Kompleksitas | 1 workflow, model dbt, test dbt | Broker, consumer group, offset, semantik at-least-once, dedup di engine |
| Dedup & transformasi | SQL dbt, rebuild penuh tiap run, mudah diuji | Parser Python + view ClickHouse, harus dijaga tetap sama dengan dbt |
| Riwayat | Bronze append-only, bisa diproses ulang kapan saja | Topic Redpanda (retensi terbatas) dan ClickHouse saja |

Kesimpulan: untuk data BMKG (paling banyak 31 record per polling, dan gempa baru
muncul beberapa kali sehari) batch tiap ~30 menit sudah cukup dan jauh lebih
murah dioperasikan. Streaming baru sepadan kalau latency menit-an benar-benar
penting, misalnya untuk alert, dan ada server yang selalu menyala.

## Keterbatasan data BMKG

- **Tidak ada riwayat.** API BMKG hanya memberi data terbaru: 1 gempa terbaru,
  15 gempa M ≥ 5, dan 15 gempa yang dirasakan. Dataset di sini terbentuk dari
  akumulasi sejak pipeline pertama kali jalan, jadi gempa kecil yang tidak
  dirasakan dan tidak masuk feed mana pun tidak tercatat.
- **Tidak ada ID gempa.** `event_id` dibuat sendiri. Kalau BMKG merevisi
  magnitudo atau koordinat, revisi itu akan terbaca sebagai gempa baru.
- **Format tidak konsisten antar-feed.** Teks wilayah untuk gempa yang sama bisa
  beda (bahkan jaraknya), dan kolom "dirasakan" berupa teks bebas.
  Pengelompokan wilayah memakai nama tempat acuan yang di-parse dari teks itu.
- Gempa yang hanya ada di feed M ≥ 5 tidak punya info "dirasakan"; shakemap hanya
  tersedia untuk gempa yang pernah jadi gempa terbaru.
- Semua waktu disimpan dalam UTC dan ditampilkan dalam WIB.

## Sumber data

Sumber data: [BMKG (Badan Meteorologi, Klimatologi, dan Geofisika)](https://www.bmkg.go.id/),
sesuai [ketentuan penggunaan](https://www.bmkg.go.id/ketentuan-penggunaan).
Pipeline ini hanya melakukan 3 request per run, jauh di bawah batas 60 request/menit.
