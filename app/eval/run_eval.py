"""Ukur execution accuracy text-to-SQL terhadap app/eval/questions.yaml.

    uv run --env-file .env python app/eval/run_eval.py [--sleep 4] [--today 2026-12-20]

Untuk tiap pertanyaan: LLM membuat SQL -> dijalankan -> hasilnya dibandingkan dengan
hasil SQL gold (atau salah satu alternatifnya) di database yang sama (DBT_TARGET).
Jawaban dianggap benar kalau jumlah barisnya sama dan setiap kolom gold punya
pasangan kolom di hasil LLM dengan nilai yang sama (nama kolom dan kolom tambahan
diabaikan; angka dibulatkan 2 desimal). Urutan baris hanya dinilai kalau
pertanyaan diberi `ordered: true`.
"""

import argparse
import sys
import time
from datetime import UTC, date, datetime, timedelta
from datetime import time as dtime
from pathlib import Path
from typing import Any

import httpx
import pandas as pd
import yaml

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import text_to_sql  # noqa: E402

QUESTIONS_FILE = Path(__file__).resolve().parent / "questions.yaml"

def load_questions(path: Path = QUESTIONS_FILE) -> list[dict]:
    return yaml.safe_load(path.read_text(encoding="utf-8"))

def _normalize(value: Any) -> Any:
    if value is None or (not isinstance(value, (list, tuple)) and pd.isna(value)):
        return None
    if isinstance(value, float):
        return round(value, 2)
    if hasattr(value, "item"):  # numpy scalar
        return _normalize(value.item())
    if isinstance(value, (datetime, date, pd.Timestamp)):
        return str(pd.Timestamp(value))
    return value

def _column(df: pd.DataFrame, i: int, ordered: bool) -> list:
    values = [_normalize(v) for v in df.iloc[:, i].tolist()]
    return values if ordered else sorted(values, key=lambda v: (v is None, str(v)))

def results_match(gold: pd.DataFrame, pred: pd.DataFrame, ordered: bool = False) -> bool:
    if len(gold) != len(pred):
        return False
    pred_columns = [_column(pred, i, ordered) for i in range(pred.shape[1])]
    for i in range(gold.shape[1]):
        wanted = _column(gold, i, ordered)
        if wanted not in pred_columns:
            return False
        pred_columns.remove(wanted)  # satu kolom LLM hanya boleh dipakai sekali
    return True

def evaluate(questions: list[dict], con: Any, client: httpx.Client,
             config: text_to_sql.LLMConfig, now: datetime, sleep: float = 0.0) -> list[dict]:
    today_wib = (now.astimezone(UTC) + timedelta(hours=7)).date().isoformat()
    results = []
    for i, item in enumerate(questions):
        if i and sleep:
            time.sleep(sleep)  # hormati rate limit free tier
        gold_sqls = item["sql"] if isinstance(item["sql"], list) else [item["sql"]]
        golds = [con.execute(q.replace("{today_wib}", today_wib)).df() for q in gold_sqls]
        result = {"question": item["question"], "sql": None, "ok": False, "error": None}
        try:
            result["sql"] = text_to_sql.generate_sql(item["question"], con, client, config, now)
            pred = text_to_sql.run_query(con, result["sql"])
            ordered = item.get("ordered", False)
            result["ok"] = any(results_match(gold, pred, ordered) for gold in golds)
        except Exception as exc:  # dicatat sebagai salah, eval tetap lanjut
            result["error"] = f"{type(exc).__name__}: {exc}"
        results.append(result)
    return results

def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--sleep", type=float, default=4.0, help="jeda antar pertanyaan (detik)")
    parser.add_argument("--today", type=date.fromisoformat, help="tanggal hari ini (WIB)")
    args = parser.parse_args(argv)

    config = text_to_sql.llm_config()
    now = datetime.now(UTC)
    if args.today:
        # tengah hari WIB pada tanggal itu
        now = datetime.combine(args.today, dtime(5, 0), tzinfo=UTC)

    questions = load_questions()
    with text_to_sql.connect(text_to_sql.database_path()) as con, httpx.Client() as client:
        results = evaluate(questions, con, client, config, now, args.sleep)

    for r in results:
        print(f"[{'OK ' if r['ok'] else 'X  '}] {r['question']}")
        if not r["ok"]:
            print("      SQL:", " ".join((r["sql"] or "-").split()))
            if r["error"]:
                print("      error:", r["error"])
    correct = sum(r["ok"] for r in results)
    print(f"\nExecution accuracy ({config.provider}/{config.model}): "
          f"{correct}/{len(results)} = {correct / len(results):.0%}")
    return 0

if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
