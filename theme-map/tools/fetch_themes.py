#!/usr/bin/env python3
"""Fetch live Korean + US stock quotes from Naver Finance polling APIs and
build data/themes.json for the stock theme-map app.

The app itself must NOT call the Naver APIs directly (CORS blocks browser
calls). This script runs server-side (GitHub Action / local run) and writes
a static JSON snapshot the app reads instead.

- Korean market: polling.finance.naver.com/api/realtime/domestic/stock/<codes>
- US market:     polling.finance.naver.com/api/realtime/worldstock/stock/<codes>
  US codes are Reuters codes. Naver's mapping is inconsistent, so each
  ticker below stores the exact form verified to return data (".O" for
  NASDAQ-style, bare for NYSE-style). Verified 2026-12-12: ORCL, WBD, SNOW
  return no data under any form and were replaced (ADBE, FOXA, OKTA).
  PARA.O resolves to the WRONG company (파라볼릭 테크놀로지스), never use it.

Usage: python3 tools/fetch_themes.py
Output: data/themes.json (relative to the repo root, i.e. parent of tools/)
"""

import json
import sys
import urllib.request
from datetime import datetime, timezone, timedelta
from pathlib import Path

DOMESTIC_URL = "https://polling.finance.naver.com/api/realtime/domestic/stock/{}"
WORLD_URL = "https://polling.finance.naver.com/api/realtime/worldstock/stock/{}"
BATCH_SIZE = 20
ROOT = Path(__file__).resolve().parent.parent
OUT_PATH = ROOT / "data" / "themes.json"

# theme id, name, [stock codes] — each stock belongs to exactly one theme.
KR_THEMES = [
    ("semiconductor", "반도체", ["005930", "000660", "042700", "403870", "058470", "240810", "000990", "036930"]),
    ("battery", "2차전지", ["373220", "006400", "051910", "003670", "247540", "086520", "096770", "001570"]),
    ("bio", "바이오", ["207940", "068270", "326030", "128940", "000100", "185750", "196170", "141080"]),
    ("ai", "AI·소프트웨어", ["035420", "035720", "259960", "036570", "030520", "402030", "377480"]),
    # NOTE: 012510 더존비즈온 removed — delisted Feb 2026 (EQT tender offer, going private).
    ("defense", "방산·항공우주", ["012450", "079550", "047810", "064350", "272210", "103140"]),
    ("shipbuilding", "조선", ["329180", "042660", "010140", "097230"]),
    # NOTE: 010620 HD현대미포 removed — trading suspended since Nov 2025, absorbed into HD현대중공업 by merger.
    ("auto", "자동차", ["005380", "000270", "012330", "204320", "018880", "011210"]),
    ("entertainment", "엔터·미디어", ["352820", "035900", "041510", "122870", "035760", "253450"]),
    ("game", "게임", ["251270", "263750", "293490", "112040", "225570"]),
    ("cosmetics", "화장품", ["090430", "051900", "192820", "161890", "257720", "278470"]),
    ("finance", "금융", ["105560", "055550", "086790", "316140", "032830", "138040", "323410"]),
    ("robot", "로봇", ["277810", "454910", "108490", "388720", "348340"]),
]

# US themes: (theme id, name, [(ticker, verified Reuters code), ...])
# Verified 2026-12-12. ORCL/WBD/SNOW return no data under any form (dropped,
# replaced by ADBE/FOXA/OKTA). PARA.O is the WRONG company — never use it.
US_THEMES = [
    ("us-semiconductor", "반도체", [("NVDA", "NVDA.O"), ("AMD", "AMD.O"), ("AVGO", "AVGO.O"), ("TSM", "TSM"), ("MU", "MU.O"), ("ASML", "ASML.O"), ("AMAT", "AMAT.O"), ("LRCX", "LRCX.O")]),
    ("us-ai", "AI·빅테크", [("MSFT", "MSFT.O"), ("AAPL", "AAPL.O"), ("GOOGL", "GOOGL.O"), ("META", "META.O"), ("AMZN", "AMZN.O"), ("PLTR", "PLTR.O"), ("ADBE", "ADBE.O"), ("CRM", "CRM")]),
    ("us-ev", "전기차·모빌리티", [("TSLA", "TSLA.O"), ("RIVN", "RIVN.O"), ("LCID", "LCID.O"), ("GM", "GM.O"), ("F", "F"), ("LI", "LI.O"), ("NIO", "NIO")]),
    ("us-health", "헬스케어·바이오", [("LLY", "LLY"), ("UNH", "UNH"), ("JNJ", "JNJ"), ("PFE", "PFE"), ("AMGN", "AMGN.O"), ("MRNA", "MRNA.O"), ("REGN", "REGN.O"), ("VRTX", "VRTX.O")]),
    ("us-finance", "금융", [("JPM", "JPM"), ("BAC", "BAC"), ("WFC", "WFC"), ("GS", "GS"), ("MS", "MS"), ("V", "V"), ("MA", "MA")]),
    ("us-energy", "에너지", [("XOM", "XOM"), ("CVX", "CVX"), ("COP", "COP"), ("SLB", "SLB"), ("EOG", "EOG"), ("MPC", "MPC")]),
    ("us-consumer", "소비재·유통", [("WMT", "WMT.O"), ("COST", "COST.O"), ("HD", "HD"), ("NKE", "NKE"), ("SBUX", "SBUX.O"), ("MCD", "MCD")]),
    ("us-media", "통신·미디어", [("NFLX", "NFLX.O"), ("DIS", "DIS"), ("T", "T"), ("VZ", "VZ"), ("CMCSA", "CMCSA.O"), ("FOXA", "FOXA.O")]),
    ("us-industrial", "산업·방산", [("RTX", "RTX"), ("LMT", "LMT"), ("BA", "BA"), ("CAT", "CAT"), ("GE", "GE"), ("HON", "HON.O")]),
    ("us-cloud", "클라우드·보안", [("CRWD", "CRWD.O"), ("PANW", "PANW.O"), ("NET", "NET"), ("ZS", "ZS.O"), ("OKTA", "OKTA.O"), ("DDOG", "DDOG.O")]),
]


def parse_int(value):
    """'179,500' / '-7,400' -> int. Returns None on failure."""
    if value is None:
        return None
    try:
        return int(str(value).replace(",", "").strip())
    except ValueError:
        return None


def parse_float(value):
    if value is None:
        return None
    try:
        return float(str(value).replace(",", "").strip())
    except ValueError:
        return None


def fetch_batch(url_template, codes):
    url = url_template.format(",".join(codes))
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
    with urllib.request.urlopen(req, timeout=20) as resp:
        payload = json.loads(resp.read().decode("utf-8"))
    return payload.get("datas", [])


def fetch_all(url_template, codes, label):
    """Fetch in batches; returns {key: item} keyed by itemCode/reutersCode."""
    by_key = {}
    for i in range(0, len(codes), BATCH_SIZE):
        batch = codes[i:i + BATCH_SIZE]
        try:
            datas = fetch_batch(url_template, batch)
        except Exception as exc:  # noqa: BLE001 - report and continue with other batches
            print(f"[{label}] batch failed: {exc}", file=sys.stderr)
            continue
        for item in datas:
            key = item.get("itemCode") or item.get("reutersCode")
            if key:
                by_key[key] = item
    return by_key


def stage_for(change):
    if change < 0:
        return "하락"
    if change < 1:
        return "상승"
    if change < 3:
        return "주도"
    return "과열"


def build_market(label, theme_defs, by_key, key_of, parse_stock):
    """theme_defs: [(id, name, [keys])]. Returns (market_dict, kept, missing)."""
    statuses = []
    traded_dates = []
    for item in by_key.values():
        if item.get("marketStatus"):
            statuses.append(item["marketStatus"])
        if item.get("localTradedAt"):
            traded_dates.append(item["localTradedAt"][:10])

    market_status = "OPEN" if "OPEN" in statuses else "CLOSE"
    trade_date = max(traded_dates) if traded_dates else None

    themes_out = []
    kept = 0
    missing = []
    for theme_id, theme_name, keys in theme_defs:
        stocks = []
        total_cap = 0
        total_cap_usd = 0
        weighted = 0.0
        for key in keys:
            item = by_key.get(key_of(key))
            if item is None:
                missing.append(key)
                continue
            stock = parse_stock(key, item)
            if stock is None:
                print(f"[{label}] WARNING: incomplete data for {key}, dropped", file=sys.stderr)
                missing.append(key)
                continue
            stocks.append(stock)
            total_cap += stock["mktCap"]
            total_cap_usd += stock.get("mktCapUsd") or 0
            weighted += stock["mktCap"] * stock["changeRate"]
        if not stocks:
            print(f"[{label}] WARNING: theme {theme_name} has no stocks, dropped", file=sys.stderr)
            continue
        stocks.sort(key=lambda s: s["mktCap"], reverse=True)
        change = round(weighted / total_cap, 2) + 0.0  # +0.0 normalizes -0.0 to 0.0
        theme = {
            "id": theme_id,
            "name": theme_name,
            "change": change,
            "mktCap": total_cap,
            "stage": stage_for(change),
            "stocks": stocks,
        }
        if total_cap_usd:
            theme["mktCapUsd"] = total_cap_usd
        themes_out.append(theme)
        kept += len(stocks)

    themes_out.sort(key=lambda t: t["mktCap"], reverse=True)
    return {
        "marketStatus": market_status,
        "tradeDate": trade_date,
        "themes": themes_out,
    }, kept, missing


def parse_kr_stock(code, item):
    price = parse_int(item.get("closePrice"))
    change = parse_int(item.get("compareToPreviousClosePrice"))
    rate = parse_float(item.get("fluctuationsRatio"))
    cap = parse_int(item.get("marketValueFullRaw"))
    if price is None or rate is None or cap is None:
        return None
    return {
        "code": code,
        "name": item.get("stockName") or code,
        "price": price,
        "change": change if change is not None else 0,
        "changeRate": rate,
        "mktCap": cap,
    }


def parse_us_stock(ticker_and_code, item):
    ticker, _code = ticker_and_code
    price = parse_float(item.get("closePrice"))
    change = parse_float(item.get("compareToPreviousClosePrice"))
    rate = parse_float(item.get("fluctuationsRatio"))
    cap_krw = parse_int(item.get("marketValueKrwRaw"))
    cap_usd = parse_int(item.get("marketValueFullRaw"))
    if price is None or rate is None or cap_krw is None:
        return None
    return {
        "code": ticker,
        "name": item.get("stockName") or ticker,
        "price": price,
        "change": change if change is not None else 0.0,
        "changeRate": rate,
        "mktCap": cap_krw,
        "mktCapUsd": cap_usd if cap_usd is not None else 0,
    }


def main():
    kst = timezone(timedelta(hours=9))
    updated_at = datetime.now(kst).isoformat(timespec="seconds")

    # ---- Korean market ----
    kr_codes = [c for _, _, codes in KR_THEMES for c in codes]
    print(f"[KR] Fetching {len(kr_codes)} codes...", file=sys.stderr)
    kr_by_key = fetch_all(DOMESTIC_URL, kr_codes, "KR")
    kr_market, kr_kept, kr_missing = build_market(
        "KR", KR_THEMES, kr_by_key, lambda c: c, parse_kr_stock)
    kr_market["timezone"] = "Asia/Seoul"
    kr_market["currency"] = "KRW"
    kr_market["asOf"] = (f"{kr_market['tradeDate']} 장중" if kr_market["marketStatus"] == "OPEN"
                         else f"{kr_market['tradeDate']} 장 마감") if kr_market.get("tradeDate") else "데이터 없음"
    del kr_market["tradeDate"]

    # ---- US market ----
    us_pairs = [p for _, _, pairs in US_THEMES for p in pairs]
    us_codes = [code for _, code in us_pairs]
    print(f"[US] Fetching {len(us_codes)} codes...", file=sys.stderr)
    us_by_key = fetch_all(WORLD_URL, us_codes, "US")
    us_defs = [(tid, tname, pairs) for tid, tname, pairs in US_THEMES]
    us_market, us_kept, us_missing = build_market(
        "US", us_defs, us_by_key, lambda p: p[1], parse_us_stock)
    us_market["timezone"] = "America/New_York"
    us_market["currency"] = "USD"
    us_market["asOf"] = (f"{us_market['tradeDate']} 장중 (미 동부시간)" if us_market["marketStatus"] == "OPEN"
                         else f"{us_market['tradeDate']} 장 마감 (미 동부시간)") if us_market.get("tradeDate") else "데이터 없음"
    del us_market["tradeDate"]

    out = {
        "updatedAt": updated_at,
        "markets": {"KR": kr_market, "US": us_market},
        "source": "네이버 금융",
    }
    OUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    OUT_PATH.write_text(json.dumps(out, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"Wrote {OUT_PATH}: KR {len(kr_market['themes'])} themes/{kr_kept} stocks "
          f"({kr_market['marketStatus']}, {kr_market['asOf']}); "
          f"US {len(us_market['themes'])} themes/{us_kept} stocks "
          f"({us_market['marketStatus']}, {us_market['asOf']}); updatedAt={updated_at}")
    for label, missing in (("KR", kr_missing), ("US", us_missing)):
        if missing:
            print(f"[{label}] Missing codes (dropped): {', '.join(str(m) for m in missing)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
