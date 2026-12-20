import json
import sys
from pathlib import Path

import duckdb
import httpx
import pytest
from streamlit.testing.v1 import AppTest

APP_DIR = Path(__file__).resolve().parent.parent / "app"
sys.path.insert(0, str(APP_DIR))

import text_to_sql  # noqa: E402

PAGE = str(APP_DIR / "pages" / "1_Tanya_data_gempa.py")
GEMINI = text_to_sql.LLMConfig("gemini", "KEY", "gemini-test")
GROQ = text_to_sql.LLMConfig("groq", "KEY", "llama-test")

def make_db(path: Path) -> None:
    with duckdb.connect(str(path)) as con:
        con.execute(
            """
            create table silver_earthquakes as
            select
                'ev' || i as event_id,
                timestamp '2026-12-01 00:00:00' + to_hours(i) as event_time_utc,
                4.0 + i / 10 as magnitude,
                'Contoh' as region_place
            from range(300) t(i)
            """
        )
        con.execute("create table secret_table as select 1 as x")

@pytest.mark.parametrize(
    "sql",
    [
        "select count(*) from silver_earthquakes",
        "with big as (select * from silver_earthquakes where magnitude >= 5) "
        "select * from big join gold_by_region using (region_key)",
        "SELECT * FROM main.Gold_Daily_Counts",
    ],
)
def test_validate_accepts_selects_on_allowed_tables(sql):
    assert text_to_sql.validate_sql(sql) == sql

@pytest.mark.parametrize(
    ("sql", "message"),
    [
        ("delete from silver_earthquakes", "SELECT"),
        ("drop table silver_earthquakes", "SELECT"),
        ("select 1; select 2", "satu statement"),
        ("select * from read_csv('secret.csv')", "Fungsi tabel"),
        ("select * from 'data/earthquakes.duckdb'", "tidak diizinkan"),
        ("select * from secret_table", "tidak diizinkan"),
        ("select * from raw.bmkg_files", "tidak diizinkan"),
        ("select * from information_schema.tables", "tidak diizinkan"),
        ("attach 'x.duckdb'", "SELECT"),
        ("select * from silver_earthquakes where", "tidak valid"),
    ],
)
def test_validate_rejects_unsafe_sql(sql, message):
    with pytest.raises(text_to_sql.UnsafeSQLError, match=message):
        text_to_sql.validate_sql(sql)

def test_run_query_forces_limit(tmp_path):
    make_db(tmp_path / "earthquakes.duckdb")
    with text_to_sql.connect(str(tmp_path / "earthquakes.duckdb")) as con:
        assert len(text_to_sql.run_query(con, "select * from silver_earthquakes")) == 200
        assert len(text_to_sql.run_query(con, "select * from silver_earthquakes", 10)) == 10

def test_local_connection_is_read_only(tmp_path):
    make_db(tmp_path / "earthquakes.duckdb")
    with text_to_sql.connect(str(tmp_path / "earthquakes.duckdb")) as con:
        with pytest.raises(duckdb.Error):
            con.execute("delete from silver_earthquakes")
        with pytest.raises(duckdb.Error):
            con.execute("select * from read_csv('pyproject.toml')")

@pytest.mark.parametrize(
    ("reply", "expected"),
    [
        ("```sql\nselect 1;\n```", "select 1"),
        ("Berikut query:\n```SQL\nselect 2\n```\nSemoga membantu", "select 2"),
        ("select 3;", "select 3"),
    ],
)
def test_extract_sql(reply, expected):
    assert text_to_sql.extract_sql(reply) == expected

def test_extract_sql_cannot_answer():
    with pytest.raises(text_to_sql.UnsafeSQLError, match="tidak bisa dijawab"):
        text_to_sql.extract_sql("TIDAK_BISA")

def test_schema_context_comes_from_dbt_docs():
    models = text_to_sql.load_dbt_docs()
    assert {m["name"] for m in models} == text_to_sql.ALLOWED_TABLES
    context = text_to_sql.schema_context(models, {("silver_earthquakes", "magnitude"): "DOUBLE"})
    assert "Tabel silver_earthquakes: Satu baris per gempa" in context
    assert "- magnitude DOUBLE: Magnitudo gempa." in context
    assert "Tabel gold_by_region" in context
    # tabel bronze/raw tidak ikut ditawarkan ke LLM
    assert "bronze" not in context and "bmkg_files" not in context

def mock_client(handler) -> httpx.Client:
    return httpx.Client(transport=httpx.MockTransport(handler))

def test_call_llm_gemini():
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/v1beta/models/gemini-test:generateContent"
        assert request.headers["x-goog-api-key"] == "KEY"
        body = json.loads(request.content)
        assert body["systemInstruction"]["parts"][0]["text"] == "SYS"
        assert body["contents"][0]["parts"][0]["text"] == "Q"
        return httpx.Response(
            200, json={"candidates": [{"content": {"parts": [{"text": "```sql\nselect 1\n```"}]}}]}
        )

    assert "select 1" in text_to_sql.call_llm(mock_client(handler), GEMINI, "SYS", "Q")

def test_call_llm_groq():
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.host == "api.groq.com"
        assert request.headers["authorization"] == "Bearer KEY"
        body = json.loads(request.content)
        assert body["model"] == "llama-test"
        assert [m["role"] for m in body["messages"]] == ["system", "user"]
        return httpx.Response(200, json={"choices": [{"message": {"content": "select 1"}}]})

    assert text_to_sql.call_llm(mock_client(handler), GROQ, "SYS", "Q") == "select 1"

def test_call_llm_retries_transient_errors(monkeypatch):
    monkeypatch.setattr(text_to_sql.time, "sleep", lambda _: None)
    statuses = iter([503, 200])

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(next(statuses), json={"choices": [{"message": {"content": "ok"}}]})

    assert text_to_sql.call_llm(mock_client(handler), GROQ, "SYS", "Q") == "ok"

def test_llm_config_requires_key(monkeypatch):
    monkeypatch.setenv("LLM_PROVIDER", "groq")
    monkeypatch.delenv("LLM_API_KEY", raising=False)
    with pytest.raises(ValueError, match="LLM_API_KEY"):
        text_to_sql.llm_config()
    monkeypatch.setenv("LLM_API_KEY", "x")
    monkeypatch.delenv("LLM_MODEL", raising=False)
    assert text_to_sql.llm_config().model == text_to_sql.DEFAULT_MODELS["groq"]

def run_page(monkeypatch, tmp_path, reply: str) -> AppTest:
    make_db(tmp_path / "earthquakes.duckdb")
    monkeypatch.setenv("DBT_TARGET", "local")
    monkeypatch.setenv("LOCAL_DATA_DIR", tmp_path.as_posix())
    monkeypatch.setenv("LLM_PROVIDER", "gemini")
    monkeypatch.setenv("LLM_API_KEY", "KEY")
    monkeypatch.setattr(text_to_sql, "call_llm", lambda *args: reply)
    at = AppTest.from_file(PAGE, default_timeout=30)
    at.run()
    at.text_input[0].input("gempa terbesar")
    at.button[0].click().run()
    assert not at.exception, at.exception
    return at

def test_page_shows_sql_and_result(monkeypatch, tmp_path):
    sql = "select event_id, magnitude from silver_earthquakes order by magnitude desc limit 3"
    at = run_page(monkeypatch, tmp_path, f"```sql\n{sql}\n```")
    assert at.code[0].value == sql
    assert list(at.dataframe[0].value["event_id"]) == ["ev299", "ev298", "ev297"]
    assert any("BMKG" in c.value for c in at.caption)

def test_page_shows_rejected_sql(monkeypatch, tmp_path):
    at = run_page(monkeypatch, tmp_path, "```sql\nselect * from secret_table\n```")
    assert at.code[0].value == "select * from secret_table"
    assert "ditolak" in at.error[0].value
    assert not at.dataframe

def test_page_without_llm_key_shows_error(monkeypatch):
    monkeypatch.delenv("LLM_API_KEY", raising=False)
    at = AppTest.from_file(PAGE, default_timeout=30)
    at.run()
    assert not at.exception, at.exception
    assert "belum dikonfigurasi" in at.error[0].value

def test_eval_results_match():
    sys.path.insert(0, str(APP_DIR / "eval"))
    import pandas as pd
    import run_eval

    gold = pd.DataFrame({"m": [5.0, 6.8]})
    # nama kolom, kolom tambahan, dan urutan diabaikan (kecuali ordered)
    pred = pd.DataFrame({"wilayah": ["a", "b"], "magnitudo": [6.8, 5.0]})
    assert run_eval.results_match(gold, pred)
    assert not run_eval.results_match(gold, pred, ordered=True)
    assert not run_eval.results_match(gold, pred.head(1))
    assert not run_eval.results_match(gold, pd.DataFrame({"x": [5.0, 6.9]}))
    # float dibulatkan 2 desimal
    assert run_eval.results_match(pd.DataFrame({"a": [9.3333]}), pd.DataFrame({"b": [9.333]}))

def test_eval_questions_gold_sql_runs(tmp_path):
    sys.path.insert(0, str(APP_DIR / "eval"))
    import run_eval

    questions = run_eval.load_questions()
    assert len(questions) >= 20
    for item in questions:
        sqls = item["sql"] if isinstance(item["sql"], list) else [item["sql"]]
        for sql in sqls:
            text_to_sql.validate_sql(sql.replace("{today_wib}", "2026-12-20"))
