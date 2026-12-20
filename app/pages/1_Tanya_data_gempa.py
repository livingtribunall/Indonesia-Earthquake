"""Halaman "Tanya data gempa": pertanyaan bahasa alami -> SQL (LLM) -> tabel hasil.

SQL yang dihasilkan selalu ditampilkan ke user, juga kalau ditolak validasi.
Logika ada di app/text_to_sql.py.
"""

import httpx
import streamlit as st
import text_to_sql

EXAMPLES = [
    "5 gempa terbesar bulan ini",
    "Berapa jumlah gempa per hari dalam 7 hari terakhir?",
    "Wilayah mana yang paling sering gempa?",
    "Gempa apa saja yang dirasakan di Bima?",
]

def main() -> None:
    st.set_page_config(page_title="Tanya data gempa", layout="wide")
    st.title("Tanya data gempa")
    st.caption(
        "Tulis pertanyaan dalam bahasa Indonesia. AI membuat query SQL (read-only, "
        f"maks {text_to_sql.MAX_ROWS} baris) dari data gempa BMKG, lalu hasilnya ditampilkan."
    )

    try:
        config = text_to_sql.llm_config()
    except ValueError as exc:
        st.error(f"Text-to-SQL belum dikonfigurasi: {exc}.")
        st.stop()

    with st.form("ask"):
        question = st.text_input("Pertanyaan", placeholder=EXAMPLES[0])
        submitted = st.form_submit_button("Tanya")
    st.caption("Contoh: " + " · ".join(EXAMPLES))

    if submitted and question.strip():
        answer(question.strip(), config)

    st.divider()
    st.caption(
        "Sumber data: [BMKG](https://www.bmkg.go.id/) (Badan Meteorologi, Klimatologi, "
        "dan Geofisika). Jawaban dibuat AI dan bisa keliru, periksa SQL-nya."
    )

def answer(question: str, config: text_to_sql.LLMConfig) -> None:
    path = text_to_sql.database_path()
    try:
        con = text_to_sql.connect(path)
    except FileNotFoundError:
        st.error(f"Database {path} belum ada. Jalankan ingestion dan dbt build dulu.")
        return

    with con, httpx.Client() as client:
        try:
            with st.spinner("Membuat SQL..."):
                sql = text_to_sql.generate_sql(question, con, client, config)
        except text_to_sql.UnsafeSQLError as exc:
            st.warning(str(exc))
            return
        except httpx.HTTPError as exc:
            st.error(f"Gagal menghubungi LLM ({config.provider}): {exc}")
            return

        st.code(sql, language="sql")
        try:
            data = text_to_sql.run_query(con, sql)
        except text_to_sql.UnsafeSQLError as exc:
            st.error(f"SQL ditolak: {exc}")
            return
        except Exception as exc:  # error eksekusi DuckDB (kolom salah, dsb.)
            st.error(f"SQL gagal dijalankan: {exc}")
            return

    if data.empty:
        st.info("Query berhasil, tapi tidak ada data yang cocok.")
    else:
        st.dataframe(data, hide_index=True, width="stretch")
        st.caption(f"{len(data)} baris")

main()
