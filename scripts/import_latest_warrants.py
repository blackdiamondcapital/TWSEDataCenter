#!/usr/bin/env python3
"""匯入最新權證日成交：上市 MI_INDEX + 上櫃 OpenAPI。

對齊 server.py /api/warrants/import-latest 行為，供 GitHub Actions 直連 Neon 執行，
不需呼叫 Vercel HTTP 端點。

環境變數：NEON_DATABASE_URL 或 DATABASE_URL
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, unquote, urlparse

import psycopg2
from psycopg2.extras import execute_values

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))

from backfill_warrants_range import fetch_mi_index, http_get_with_retries, upsert_day  # noqa: E402

TPEX_OPENAPI = "https://www.tpex.org.tw/openapi/v1/tpex_warrant_daily_quts"


def _load_dotenv() -> None:
    env_path = ROOT / ".env"
    if not env_path.exists():
        return
    for line in env_path.read_text(encoding="utf-8", errors="ignore").splitlines():
        s = line.strip()
        if not s or s.startswith("#") or "=" not in s:
            continue
        key, val = s.split("=", 1)
        key = key.strip()
        val = val.strip().strip('"').strip("'")
        if key and key not in os.environ:
            os.environ[key] = val


def _db_url() -> str:
    for key in ("NEON_DATABASE_URL", "DATABASE_URL", "POSTGRES_URL"):
        v = (os.environ.get(key) or "").strip()
        if v:
            return v
    return ""


def _connect():
    url = _db_url()
    if not url:
        raise RuntimeError("缺少 NEON_DATABASE_URL / DATABASE_URL")
    parsed = urlparse(url)
    qs = parse_qs(parsed.query or "")
    sslmode = (qs.get("sslmode") or ["require"])[0]
    return psycopg2.connect(
        host=parsed.hostname,
        port=parsed.port or 5432,
        dbname=(parsed.path or "/").lstrip("/") or None,
        user=unquote(parsed.username or ""),
        password=unquote(parsed.password or ""),
        sslmode=sslmode,
    )


def _parse_roc_date_text(text: Any) -> date | None:
    if not text:
        return None
    s = str(text).strip().replace("/", "").replace("-", "")
    if not s.isdigit():
        return None
    try:
        if len(s) == 7:
            return date(int(s[:3]) + 1911, int(s[3:5]), int(s[5:7]))
        if len(s) == 8:
            return date(int(s[:4]), int(s[4:6]), int(s[6:8]))
    except Exception:
        return None
    return None


def _to_decimal_or_none(val: Any) -> float | None:
    if val is None:
        return None
    s = str(val).replace(",", "").strip()
    if not s or s in ("--", "-", "---"):
        return None
    try:
        return float(s)
    except Exception:
        return None


def _to_int_or_none(val: Any) -> int | None:
    num = _to_decimal_or_none(val)
    if num is None:
        return None
    try:
        return int(num)
    except Exception:
        return None


def find_latest_mi_index(max_back_days: int = 10) -> tuple[date, dict[str, dict]]:
    today = date.today()
    errors: list[str] = []
    for i in range(max_back_days + 1):
        d = today - timedelta(days=i)
        if d.weekday() >= 5:
            continue
        try:
            quotes = fetch_mi_index(d)
        except Exception as exc:
            errors.append(f"{d}: {exc}")
            print(f"::warning::MI_INDEX skip {d}: {exc}", flush=True)
            continue
        if quotes:
            return d, quotes
    detail = "; ".join(errors[-5:]) if errors else "no attempts"
    raise RuntimeError(f"近 {max_back_days} 日找不到有資料的 MI_INDEX（{detail}）")


def fetch_tpex_openapi() -> list[dict]:
    resp = http_get_with_retries(TPEX_OPENAPI)
    if resp.status_code != 200:
        raise RuntimeError(f"TPEX openapi HTTP {resp.status_code}")
    data = resp.json()
    if not isinstance(data, list):
        raise RuntimeError("TPEX openapi 回傳非陣列")
    return data


def import_tpex_rows(cursor, data: list[dict]) -> tuple[int, str | None]:
    if not data:
        return 0, None
    first = _parse_roc_date_text(data[0].get("Date"))
    trade_date_str = first.strftime("%Y-%m-%d") if first else None
    sql = """
        INSERT INTO tpex_warrant_daily_quotes (
            trade_date, warrant_code, warrant_name, open_price, high_price, low_price,
            close_price, price_change, trade_volume, transaction_count, trade_value,
            underlying_code, underlying_name, underlying_close_price,
            underlying_price_change, raw_trade_date_text, updated_at
        ) VALUES %s
        ON CONFLICT (trade_date, warrant_code) DO UPDATE SET
            warrant_name = EXCLUDED.warrant_name,
            open_price = EXCLUDED.open_price,
            high_price = EXCLUDED.high_price,
            low_price = EXCLUDED.low_price,
            close_price = EXCLUDED.close_price,
            price_change = EXCLUDED.price_change,
            trade_volume = EXCLUDED.trade_volume,
            transaction_count = EXCLUDED.transaction_count,
            trade_value = EXCLUDED.trade_value,
            underlying_code = EXCLUDED.underlying_code,
            underlying_name = EXCLUDED.underlying_name,
            underlying_close_price = EXCLUDED.underlying_close_price,
            underlying_price_change = EXCLUDED.underlying_price_change,
            raw_trade_date_text = EXCLUDED.raw_trade_date_text,
            updated_at = NOW()
    """
    rows = []
    for item in data:
        trade_date = _parse_roc_date_text(item.get("Date"))
        code = str(item.get("Code") or "").strip()
        if trade_date is None or not code:
            continue
        rows.append(
            (
                trade_date,
                code,
                str(item.get("Name") or "").strip() or None,
                _to_decimal_or_none(item.get("Open")),
                _to_decimal_or_none(item.get("High")),
                _to_decimal_or_none(item.get("Low")),
                _to_decimal_or_none(item.get("Close")),
                _to_decimal_or_none(item.get("Change")),
                _to_int_or_none(item.get("TradeVol.")),
                _to_int_or_none(item.get("No.OfTransactions")),
                _to_decimal_or_none(item.get("TradeValue")),
                str(item.get("UnderlyingStockCode") or "").strip() or None,
                str(item.get("UnderlyingStock") or "").strip() or None,
                _to_decimal_or_none(item.get("UnderlyingStockClosePrice")),
                _to_decimal_or_none(item.get("UnderlyingStock PriceChange")),
                item.get("Date"),
            )
        )
    if not rows:
        return 0, trade_date_str
    execute_values(
        cursor,
        sql,
        rows,
        template="(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,NOW())",
        page_size=1000,
    )
    return len(rows), trade_date_str


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Import latest TWSE+TPEX warrant daily trades")
    parser.add_argument("--date", default="", help="指定上市交易日 YYYY-MM-DD（預設自動找最新）")
    parser.add_argument("--max-back-days", type=int, default=10, help="往回搜尋 MI_INDEX 天數")
    parser.add_argument("--json", action="store_true", help="輸出 JSON 摘要到 stdout")
    args = parser.parse_args(argv)

    _load_dotenv()
    conn = _connect()
    summary: dict[str, Any] = {
        "success": False,
        "source": "MI_INDEX+TPEX",
        "tradeDate": None,
        "importedCount": 0,
        "tpexImportedCount": 0,
        "tpexTradeDate": None,
    }

    try:
        if args.date:
            trade_date = datetime.strptime(args.date, "%Y-%m-%d").date()
            quotes = fetch_mi_index(trade_date)
            if not quotes:
                raise RuntimeError(f"MI_INDEX 無資料：{trade_date}")
        else:
            trade_date, quotes = find_latest_mi_index(args.max_back_days)

        twse_count = upsert_day(conn, trade_date, quotes)
        summary["tradeDate"] = trade_date.strftime("%Y-%m-%d")
        summary["importedCount"] = twse_count
        print(
            f"[{datetime.now().isoformat(timespec='seconds')}] "
            f"TWSE MI_INDEX {trade_date} upserted {twse_count}",
            flush=True,
        )

        tpex_error = None
        try:
            tpex_data = fetch_tpex_openapi()
            with conn.cursor() as cur:
                tpex_count, tpex_date = import_tpex_rows(cur, tpex_data)
            conn.commit()
            summary["tpexImportedCount"] = tpex_count
            summary["tpexTradeDate"] = tpex_date
            print(
                f"[{datetime.now().isoformat(timespec='seconds')}] "
                f"TPEX openapi {tpex_date} upserted {tpex_count}",
                flush=True,
            )
        except Exception as exc:
            tpex_error = str(exc)
            try:
                conn.rollback()
            except Exception:
                pass
            # 重新確認上市資料已 commit（upsert_day 已 commit）
            print(f"::warning::TPEX import failed: {tpex_error}", flush=True)

        summary["success"] = True
        summary["message"] = (
            f"上市 MI_INDEX {twse_count} 筆（{summary['tradeDate']}）；"
            + (
                f"上櫃 {summary['tpexImportedCount']} 筆（{summary['tpexTradeDate']}）"
                if summary["tpexTradeDate"]
                else f"上櫃失敗：{tpex_error}"
            )
        )
        print(summary["message"], flush=True)
        if args.json:
            print(json.dumps(summary, ensure_ascii=False))
        # 寫入 GITHUB_OUTPUT（若在 Actions）
        gh_out = os.environ.get("GITHUB_OUTPUT")
        if gh_out:
            with open(gh_out, "a", encoding="utf-8") as f:
                f.write(f"trade_date={summary['tradeDate'] or ''}\n")
                f.write(f"imported_count={summary['importedCount']}\n")
                f.write(f"tpex_trade_date={summary['tpexTradeDate'] or ''}\n")
                f.write(f"tpex_imported_count={summary['tpexImportedCount']}\n")
        return 0 if twse_count > 0 else 1
    except Exception as exc:
        print(f"::error::import latest warrants failed: {exc}", flush=True)
        summary["error"] = str(exc)
        if args.json:
            print(json.dumps(summary, ensure_ascii=False))
        return 1
    finally:
        conn.close()


if __name__ == "__main__":
    sys.exit(main())
