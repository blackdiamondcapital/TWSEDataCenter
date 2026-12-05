"""Vercel 獨立函式：權證日／週／月報酬排行。

正式 Flask 若未掛上 /api/warrants/returns，此檔仍可由 /api/warrants/returns 提供資料。
"""
from http.server import BaseHTTPRequestHandler
from datetime import date, datetime
from decimal import Decimal
from urllib.parse import parse_qs, urlparse
import json
import os

import psycopg2
from psycopg2.extras import RealDictCursor

LAG = {
    'daily': 1, 'day': 1, 'd': 1,
    'weekly': 5, 'week': 5, 'w': 5,
    'monthly': 21, 'month': 21, 'm': 21,
}
LOOKBACK = {1: 21, 5: 45, 21: 80}

NAME_EQ_M = (
    "regexp_replace(COALESCE(m.warrant_name, ''), '\\s+', '', 'g') "
    "= regexp_replace(COALESCE(t.warrant_name, ''), '\\s+', '', 'g') "
    "AND BTRIM(COALESCE(t.warrant_name, '')) <> ''"
)
NAME_EQ_MX = (
    "regexp_replace(COALESCE(mx.warrant_name, ''), '\\s+', '', 'g') "
    "= regexp_replace(COALESCE(t.warrant_name, ''), '\\s+', '', 'g') "
    "AND BTRIM(COALESCE(t.warrant_name, '')) <> ''"
)


def _num(v):
    if v is None:
        return None
    try:
        return float(v)
    except Exception:
        return None


def _date(v):
    if v is None:
        return None
    if isinstance(v, datetime):
        return v.date().isoformat()
    if isinstance(v, date):
        return v.isoformat()
    return str(v)[:10]


def _int(v):
    n = _num(v)
    if n is None:
        return None
    try:
        return int(round(n))
    except Exception:
        return None


def _json_default(o):
    if isinstance(o, (date, datetime)):
        return _date(o)
    if isinstance(o, Decimal):
        return float(o)
    return str(o)


def _pick(query, body, *keys, default=''):
    for k in keys:
        if isinstance(body, dict) and body.get(k) not in (None, ''):
            return body.get(k)
        vals = query.get(k)
        if vals and vals[0] not in (None, ''):
            return vals[0]
    return default


def _db_url():
    return (
        os.environ.get('DATABASE_URL')
        or os.environ.get('NEON_DATABASE_URL')
        or os.environ.get('POSTGRES_URL')
        or ''
    )


def _query_returns(cur, date_str, lag, market, wtype, desc, limit):
    lookback = LOOKBACK.get(lag, 45)
    start_sql = f"%s::date - {int(lookback)}"
    tw_cte = f"""
        SELECT t.trade_date, t.warrant_code, t.warrant_name,
               t.turnover, t.volume, t.close_price,
               LAG(t.close_price, {int(lag)}) OVER (
                   PARTITION BY t.warrant_code ORDER BY t.trade_date
               ) AS prev_close,
               'TWSE'::text AS market
        FROM tw_warrant_trade t
        WHERE t.trade_date BETWEEN {start_sql} AND %s::date
    """
    tpex_cte = f"""
        SELECT t.trade_date, t.warrant_code, t.warrant_name,
               t.trade_value AS turnover, t.trade_volume AS volume, t.close_price,
               LAG(t.close_price, {int(lag)}) OVER (
                   PARTITION BY t.warrant_code ORDER BY t.trade_date
               ) AS prev_close,
               'TPEX'::text AS market
        FROM tpex_warrant_daily_quotes t
        WHERE t.trade_date BETWEEN {start_sql} AND %s::date
    """
    tw_join = f'LEFT JOIN tw_warrant_master m ON m.warrant_code = t.warrant_code AND {NAME_EQ_M}'
    tpex_join = f'LEFT JOIN tpex_warrant_master m ON m.warrant_code = t.warrant_code AND {NAME_EQ_M}'
    xjoin_tpex = f'LEFT JOIN tpex_warrant_master mx ON mx.warrant_code = t.warrant_code AND {NAME_EQ_MX}'
    xjoin_tw = f'LEFT JOIN tw_warrant_master mx ON mx.warrant_code = t.warrant_code AND {NAME_EQ_MX}'
    type_where = 'AND COALESCE(m.warrant_type, mx.warrant_type) = %s' if wtype else ''
    direction = 'DESC' if desc else 'ASC'
    select_sql = f"""
        SELECT
            t.trade_date, t.warrant_code, t.warrant_name, t.turnover, t.volume,
            t.close_price, t.prev_close, t.market,
            (t.close_price - t.prev_close) AS price_change,
            CASE
                WHEN t.prev_close IS NULL OR t.prev_close = 0 THEN NULL
                ELSE ((t.close_price - t.prev_close) / t.prev_close) * 100
            END AS change_pct,
            COALESCE(m.underlying_code, mx.underlying_code) AS underlying_code,
            COALESCE(m.underlying_name, mx.underlying_name) AS underlying_name,
            COALESCE(m.warrant_type, mx.warrant_type) AS warrant_type,
            COALESCE(m.expiry_date, mx.expiry_date) AS expiry_date,
            (COALESCE(m.expiry_date, mx.expiry_date) - CURRENT_DATE) AS days_to_expiry
        FROM picked t
        {{join_m}}
        {{join_x}}
        WHERE t.trade_date = %s::date
          AND t.prev_close IS NOT NULL
          AND t.close_price IS NOT NULL
          {type_where}
        ORDER BY change_pct {direction} NULLS LAST, t.turnover DESC NULLS LAST, t.warrant_code ASC
        LIMIT %s
    """

    def run():
        if market == 'tpex':
            params = [date_str, date_str, date_str]
            if wtype:
                params.append(wtype)
            params.append(limit)
            cur.execute(
                f"WITH picked AS ({tpex_cte}) {select_sql.format(join_m=tpex_join, join_x=xjoin_tw)}",
                params,
            )
        elif market in {'both', 'all'}:
            params = [date_str, date_str, date_str, date_str, date_str]
            if wtype:
                params.append(wtype)
            params.append(limit)
            cur.execute(
                f"""
                WITH picked AS (
                    SELECT * FROM ({tw_cte}) tw
                    UNION ALL
                    SELECT * FROM ({tpex_cte}) otc
                )
                {select_sql.format(join_m=tw_join, join_x=xjoin_tpex)}
                """,
                params,
            )
        else:
            params = [date_str, date_str, date_str]
            if wtype:
                params.append(wtype)
            params.append(limit)
            cur.execute(
                f"WITH picked AS ({tw_cte}) {select_sql.format(join_m=tw_join, join_x=xjoin_tpex)}",
                params,
            )
        return cur.fetchall() or []

    return run()


def _latest_date(cur, market):
    if market == 'tpex':
        cur.execute('SELECT MAX(trade_date) AS d FROM tpex_warrant_daily_quotes')
    elif market in {'both', 'all'}:
        cur.execute(
            """
            SELECT MAX(trade_date) AS d FROM (
                SELECT trade_date FROM tw_warrant_trade
                UNION ALL
                SELECT trade_date FROM tpex_warrant_daily_quotes
            ) t
            """
        )
    else:
        cur.execute('SELECT MAX(trade_date) AS d FROM tw_warrant_trade')
    row = cur.fetchone() or {}
    return _date(row.get('d'))


def handle(query, body):
    period_raw = str(_pick(query, body, 'period', default='daily') or 'daily').strip().lower()
    lag = LAG.get(period_raw)
    if not lag:
        return 400, {'success': False, 'error': 'period 僅支援 daily / weekly / monthly'}
    market = str(_pick(query, body, 'market', default='both') or 'both').strip().lower()
    raw = str(_pick(query, body, 'wtype', 'warrantType', 'warrant_type', default='') or '').strip().lower()
    if raw in ('認購', 'call', 'c'):
        wtype = '認購'
    elif raw in ('認售', 'put', 'p'):
        wtype = '認售'
    else:
        wtype = ''
    ranking_type = str(_pick(query, body, 'rankingType', 'ranking_type', default='gainers') or 'gainers').strip().lower()
    desc = ranking_type not in ('losers', 'down', '跌幅')
    try:
        limit = int(_pick(query, body, 'limit', default=100) or 100)
    except Exception:
        limit = 100
    limit = max(1, min(200, limit))
    date_str = str(_pick(query, body, 'date', default='') or '').strip() or None
    period_key = 'weekly' if lag == 5 else ('monthly' if lag == 21 else 'daily')

    db_url = _db_url()
    if not db_url:
        return 500, {'success': False, 'error': 'NEON_DATABASE_URL not configured'}

    conn = psycopg2.connect(db_url)
    try:
        cur = conn.cursor(cursor_factory=RealDictCursor)
        if not date_str:
            date_str = _latest_date(cur, market)
        if not date_str:
            return 200, {
                'success': True,
                'date': None,
                'period': period_key,
                'market': market,
                'type': wtype or None,
                'rankingType': 'losers' if not desc else 'gainers',
                'rows': [],
            }
        rows_raw = _query_returns(cur, date_str, lag, market, wtype, desc, limit)
        if not rows_raw:
            fallback = _latest_date(cur, market)
            if fallback and fallback != date_str:
                date_str = fallback
                rows_raw = _query_returns(cur, date_str, lag, market, wtype, desc, limit)

        rows = []
        for row in rows_raw:
            row_type = row.get('warrant_type')
            if wtype and row_type and row_type != wtype:
                continue
            close_price = _num(row.get('close_price'))
            prev_close = _num(row.get('prev_close'))
            price_change = _num(row.get('price_change'))
            change_pct = _num(row.get('change_pct'))
            if price_change is None and close_price is not None and prev_close is not None:
                price_change = close_price - prev_close
            if change_pct is None and price_change is not None and prev_close:
                change_pct = (price_change / prev_close) * 100
            expiry_date = _date(row.get('expiry_date'))
            days_to_expiry = _int(row.get('days_to_expiry'))
            rows.append({
                'rank': len(rows) + 1,
                'market': row.get('market'),
                'trade_date': _date(row.get('trade_date')),
                'warrant_code': row.get('warrant_code'),
                'warrant_name': row.get('warrant_name'),
                'warrant_type': row_type,
                'turnover': _num(row.get('turnover')),
                'volume': _int(row.get('volume')),
                'close_price': close_price,
                'price_change': price_change,
                'change_pct': change_pct,
                'underlying_code': row.get('underlying_code'),
                'underlying_name': row.get('underlying_name'),
                'expiry_date': expiry_date,
                'days_to_expiry': days_to_expiry,
            })
        return 200, {
            'success': True,
            'date': date_str,
            'period': period_key,
            'lag': lag,
            'market': market,
            'type': wtype or None,
            'kind': 'put' if wtype == '認售' else ('call' if wtype == '認購' else 'all'),
            'rankingType': 'losers' if not desc else 'gainers',
            'rows': rows,
        }
    finally:
        conn.close()


class handler(BaseHTTPRequestHandler):
    def _cors(self, status=200):
        self.send_response(status)
        self.send_header('Content-Type', 'application/json; charset=utf-8')
        self.send_header('Access-Control-Allow-Origin', '*')
        self.send_header('Access-Control-Allow-Methods', 'GET, POST, OPTIONS')
        self.send_header('Access-Control-Allow-Headers', 'Content-Type, Cache-Control, Pragma')
        self.send_header('Cache-Control', 'no-store, no-cache, must-revalidate')
        self.end_headers()

    def do_OPTIONS(self):
        self._cors(204)

    def _read_body(self):
        try:
            length = int(self.headers.get('Content-Length') or 0)
        except Exception:
            length = 0
        if length <= 0:
            return {}
        raw = self.rfile.read(length)
        try:
            return json.loads(raw.decode('utf-8') or '{}')
        except Exception:
            return {}

    def _run(self, body):
        query = parse_qs(urlparse(self.path).query)
        try:
            status, payload = handle(query, body)
        except Exception as exc:
            status, payload = 500, {'success': False, 'error': str(exc)}
        self._cors(status)
        self.wfile.write(json.dumps(payload, ensure_ascii=False, default=_json_default).encode('utf-8'))

    def do_GET(self):
        self._run({})

    def do_POST(self):
        self._run(self._read_body())
