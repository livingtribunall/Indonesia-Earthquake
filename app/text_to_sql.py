"""Text-to-SQL "Tanya data gempa": pertanyaan bahasa alami -> satu SELECT DuckDB.

Alur: konteks skema (dari description di dbt schema.yml + tipe kolom dari database)
-> LLM (Gemini / Groq, free tier, dipanggil lewat httpx) -> validasi -> eksekusi.

Pengaman (berlapis):
1. Hanya satu statement, dan harus SELECT (dicek dengan parser DuckDB).
2. Hanya boleh membaca tabel silver/gold yang diizinkan (plus CTE); table function
   seperti read_csv/read_parquet dan scan file ('x.parquet') ditolak.
3. LIMIT dipaksa dengan membungkus query.
4. Koneksi lokal read-only tanpa akses file/network eksternal. Untuk MotherDuck,
   pakai read-scaling token (read-only) di deployment.
"""

import json
import os
import re
import time
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import duckdb
import httpx
import pandas as pd
import yaml

MODELS_DIR = Path(__file__).resolve().parent.parent / "dbt" / "models"
SCHEMA_FILES = [MODELS_DIR / "silver" / "schema.yml", MODELS_DIR / "gold" / "schema.yml"]
ALLOWED_TABLES = {
    "silver_earthquakes",
    "gold_daily_counts",
    "gold_by_region",
    "gold_by_magnitude_band",
}
MAX_ROWS = 200

# flash-lite: respons ~3 detik; gemini-flash-latest lebih lambat (20-60+ detik, model
# "thinking") untuk hasil yang di uji coba sama. Bisa diganti lewat env LLM_MODEL.
DEFAULT_MODELS = {
    "gemini": "gemini-flash-lite-latest",
    "groq": "llama-3.3-70b-versatile",
}

class UnsafeSQLError(ValueError):
    """SQL hasil LLM ditolak oleh validasi."""

@dataclass
class LLMConfig:
    provider: str
    api_key: str
    model: str

def llm_config() -> LLMConfig:
    provider = os.environ.get("LLM_PROVIDER", "gemini").strip().lower()
    if provider not in DEFAULT_MODELS:
        raise ValueError(f"LLM_PROVIDER tidak dikenal: {provider!r} (pilihan: gemini, groq)")
    api_key = os.environ.get("LLM_API_KEY", "").strip()
    if not api_key:
        raise ValueError("LLM_API_KEY belum di-set")
    model = os.environ.get("LLM_MODEL", "").strip() or DEFAULT_MODELS[provider]
    return LLMConfig(provider, api_key, model)

def database_path() -> str:
    target = os.environ.get("DBT_TARGET", "local").strip().lower()
    if target == "prod":
        return "md:" + os.environ.get("MOTHERDUCK_DATABASE", "indonesia_earthquake").strip()
    if target == "local":
        return str(Path(os.environ.get("LOCAL_DATA_DIR", "./data")) / "earthquakes.duckdb")
    raise ValueError(f"DBT_TARGET tidak dikenal: {target!r} (pilihan: local, prod)")

def connect(path: str) -> Any:
    if path.startswith("md:"):
        return duckdb.connect(path)
    if not Path(path).exists():
        raise FileNotFoundError(path)
    return duckdb.connect(path, read_only=True, config={"enable_external_access": False})

# --- konteks skema -------------------------------------------------------------

def load_dbt_docs(schema_files: list[Path] = SCHEMA_FILES) -> list[dict]:
    """Model + kolom + description dari schema.yml dbt (hanya tabel yang diizinkan)."""
    models = []
    for path in schema_files:
        doc = yaml.safe_load(path.read_text(encoding="utf-8"))
        for model in doc.get("models", []):
            if model["name"] in ALLOWED_TABLES:
                models.append(model)
    return models

def column_types(con: Any) -> dict[tuple[str, str], str]:
    names = ", ".join(f"'{t}'" for t in sorted(ALLOWED_TABLES))
    rows = con.execute(
        "select table_name, column_name, data_type from information_schema.columns "
        f"where table_name in ({names})"
    ).fetchall()
    return {(t, c): dtype for t, c, dtype in rows}

def _clean(text: str | None) -> str:
    return " ".join((text or "").split())

def schema_context(models: list[dict], types: dict[tuple[str, str], str]) -> str:
    lines = []
    for model in models:
        lines.append(f"Tabel {model['name']}: {_clean(model.get('description'))}")
        for col in model.get("columns", []):
            dtype = types.get((model["name"], col["name"]), "")
            lines.append(f"  - {col['name']} {dtype}: {_clean(col.get('description'))}".rstrip())
        lines.append("")
    return "\n".join(lines).strip()

def system_prompt(context: str, now: datetime) -> str:
    today_wib = (now.astimezone(UTC) + timedelta(hours=7)).strftime("%Y-%m-%d")
    return f"""Kamu menerjemahkan pertanyaan tentang data gempa Indonesia (sumber BMKG)
menjadi SATU query SQL DuckDB.

Aturan:
- Hanya satu statement SELECT (boleh WITH). Tanpa DDL/DML, tanpa komentar.
- Hanya pakai tabel dan kolom di bawah. Jangan membaca file atau fungsi tabel.
- Semua kolom waktu dalam UTC. Pengguna berada di Indonesia: tafsirkan tanggal/jam
  dalam WIB (UTC+7), mis. tanggal WIB = cast(event_time_utc + interval 7 hour as date).
  Hari ini (WIB) = {today_wib}.
- gold_daily_counts memakai tanggal UTC, jadi untuk pertanyaan per tanggal/hari
  hitung dari silver_earthquakes dengan tanggal WIB.
- Untuk pencarian nama wilayah pakai ilike pada region atau region_place.
- Beri alias kolom yang mudah dibaca. Urutkan hasil kalau relevan.
- Kalau pertanyaan tidak bisa dijawab dari data ini, balas persis: TIDAK_BISA
- Jawab HANYA dengan SQL di dalam blok ```sql ... ```.

Skema:
{context}"""

# --- LLM -------------------------------------------------------------------------

RETRY_STATUS = {429, 500, 502, 503, 504}

def _post(client: httpx.Client, url: str, retries: int = 2, **kwargs: Any) -> httpx.Response:
    """POST dengan retry sederhana; free tier kadang 503 (overload) / 429 sesaat."""
    for attempt in range(retries + 1):
        response = client.post(url, timeout=60.0, **kwargs)
        if response.status_code not in RETRY_STATUS or attempt == retries:
            break
        time.sleep(2 * (attempt + 1))
    response.raise_for_status()
    return response

def call_llm(client: httpx.Client, config: LLMConfig, system: str, question: str) -> str:
    if config.provider == "gemini":
        response = _post(
            client,
            "https://generativelanguage.googleapis.com/v1beta/models/"
            f"{config.model}:generateContent",
            headers={"x-goog-api-key": config.api_key},
            json={
                "systemInstruction": {"parts": [{"text": system}]},
                "contents": [{"role": "user", "parts": [{"text": question}]}],
                "generationConfig": {"temperature": 0},
            },
        )
        parts = response.json()["candidates"][0]["content"]["parts"]
        return "".join(p.get("text", "") for p in parts)
    response = _post(
        client,
        "https://api.groq.com/openai/v1/chat/completions",
        headers={"Authorization": f"Bearer {config.api_key}"},
        json={
            "model": config.model,
            "messages": [
                {"role": "system", "content": system},
                {"role": "user", "content": question},
            ],
            "temperature": 0,
        },
    )
    return response.json()["choices"][0]["message"]["content"]

def extract_sql(reply: str) -> str:
    """Ambil SQL dari balasan LLM (blok ```sql``` atau teks polos)."""
    if "TIDAK_BISA" in reply:
        raise UnsafeSQLError("Pertanyaan ini tidak bisa dijawab dari data gempa yang ada.")
    match = re.search(r"```(?:sql)?\s*(.*?)```", reply, flags=re.DOTALL | re.IGNORECASE)
    sql = (match.group(1) if match else reply).strip()
    return sql.rstrip(";").strip()

# --- validasi & eksekusi -----------------------------------------------------------

def _walk(node: Any, tables: set[str], ctes: set[str]) -> None:
    if isinstance(node, dict):
        kind = node.get("type")
        if kind == "TABLE_FUNCTION":
            raise UnsafeSQLError("Fungsi tabel (mis. read_csv) tidak diizinkan.")
        if kind == "BASE_TABLE":
            if node.get("catalog_name") or node.get("schema_name") not in ("", "main"):
                raise UnsafeSQLError(f"Tabel {node.get('table_name')!r} tidak diizinkan.")
            tables.add(node["table_name"])
        for entry in (node.get("cte_map") or {}).get("map", []):
            ctes.add(entry["key"])
        for value in node.values():
            _walk(value, tables, ctes)
    elif isinstance(node, list):
        for value in node:
            _walk(value, tables, ctes)

def validate_sql(sql: str) -> str:
    """Pastikan SQL satu SELECT yang hanya membaca tabel yang diizinkan."""
    try:
        statements = duckdb.extract_statements(sql)
    except duckdb.Error as exc:
        raise UnsafeSQLError(f"SQL tidak valid: {exc}") from exc
    if len(statements) != 1:
        raise UnsafeSQLError("Hanya boleh satu statement SQL.")
    if statements[0].type != duckdb.StatementType.SELECT:
        raise UnsafeSQLError("Hanya query SELECT yang diizinkan.")

    with duckdb.connect() as con:
        tree = json.loads(con.execute("select json_serialize_sql(?)", [sql]).fetchone()[0])
    if tree.get("error"):
        raise UnsafeSQLError(f"SQL tidak valid: {tree.get('error_message')}")
    tables: set[str] = set()
    ctes: set[str] = set()
    _walk(tree, tables, ctes)
    unknown = {t for t in tables if t.lower() not in ALLOWED_TABLES} - ctes
    if unknown:
        raise UnsafeSQLError(f"Tabel tidak diizinkan: {', '.join(sorted(unknown))}")
    return sql

def limited(sql: str, max_rows: int = MAX_ROWS) -> str:
    return f"select * from (\n{sql}\n) as q limit {max_rows}"

def run_query(con: Any, sql: str, max_rows: int = MAX_ROWS) -> pd.DataFrame:
    return con.execute(limited(validate_sql(sql), max_rows)).df()

def generate_sql(question: str, con: Any, client: httpx.Client, config: LLMConfig,
                 now: datetime | None = None) -> str:
    context = schema_context(load_dbt_docs(), column_types(con))
    reply = call_llm(client, config, system_prompt(context, now or datetime.now(UTC)), question)
    return extract_sql(reply)
