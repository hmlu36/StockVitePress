"""
stock_chip_history.py - 站內個股籌碼與成交明細資料產生器 (上市, 證交所)

每檔產出一份 public/chip_history/<純代號>.csv (與 chart_history 同一批股票):
    date, volume_lots, trades, avg_lots, amount_yi,
    foreign_lots, trust_lots, dealer_lots, inst_total_lots,
    margin_chg, margin_bal, short_chg, short_bal, short_margin_ratio

資料來源 (證交所, 逐日全市場一次取回):
    MI_INDEX  每日成交資訊 -> 張數、筆數、成交金額
    T86       三大法人買賣超 -> 外資、投信、自營、合計 (股數換算為張)
    MI_MARGN  融資融券彙總 -> 融資/融券增減與餘額 (張)
    券資比 = 融券餘額 / 融資餘額 * 100

上櫃 (TPEx) 個股尚未支援, 不會產生 CSV, 前端會顯示無資料提示。
"""

import argparse
import csv
import glob
import os
import time

import requests

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PUBLIC_DIR = os.path.join(BASE_DIR, "public")
CHART_DIR = os.path.join(PUBLIC_DIR, "chart_history")
OUT_DIR = os.path.join(PUBLIC_DIR, "chip_history")
HEADERS = {"User-Agent": "Mozilla/5.0", "Referer": "https://www.twse.com.tw/"}

OUT_COLUMNS = [
    "date", "volume_lots", "trades", "avg_lots", "amount_yi",
    "foreign_lots", "trust_lots", "dealer_lots", "inst_total_lots",
    "margin_chg", "margin_bal", "short_chg", "short_bal", "short_margin_ratio",
]


def to_num(v):
    s = str(v or "").replace(",", "").strip()
    if s in ("", "--", "-"):
        return None
    try:
        return float(s)
    except ValueError:
        return None


def fetch_json(url, sleep_sec, retries=3):
    last = None
    for i in range(retries):
        try:
            r = requests.get(url, headers=HEADERS, timeout=30)
            r.raise_for_status()
            js = r.json()
            time.sleep(sleep_sec)
            return js if js.get("stat") == "OK" else None
        except Exception as e:
            last = e
            time.sleep(2 * (i + 1))
    print(f"  [warn] request failed: {url} ({last})")
    return None


def pick_table(js, must_fields):
    """在 tables (或頂層) 中找出含指定欄位的表格。"""
    if not js:
        return None
    for t in js.get("tables") or [js]:
        fields = t.get("fields") or []
        if all(m in fields for m in must_fields) and t.get("data"):
            return t
    return None


def fetch_day(ymd, sleep_sec):
    """回傳 {code: dict}，單日無資料 (休市) 則回傳 None。"""
    day = {}

    js = fetch_json(
        f"https://www.twse.com.tw/rwd/zh/afterTrading/MI_INDEX?date={ymd}&type=ALLBUT0999&response=json",
        sleep_sec,
    )
    t = pick_table(js, ["證券代號", "成交股數", "成交筆數", "成交金額"])
    if not t:
        return None
    f = t["fields"]
    i_code, i_vol, i_trd, i_amt = (f.index(x) for x in ["證券代號", "成交股數", "成交筆數", "成交金額"])
    for row in t["data"]:
        code = row[i_code].strip()
        day[code] = {
            "volume_lots": to_num(row[i_vol]),
            "trades": to_num(row[i_trd]),
            "amount": to_num(row[i_amt]),
        }

    js = fetch_json(
        f"https://www.twse.com.tw/rwd/zh/fund/T86?date={ymd}&selectType=ALLBUT0999&response=json",
        sleep_sec,
    )
    t = pick_table(js, ["證券代號", "三大法人買賣超股數"])
    if t:
        f = t["fields"]
        i_code = f.index("證券代號")
        i_for = f.index("外陸資買賣超股數(不含外資自營商)")
        i_fdl = f.index("外資自營商買賣超股數")
        i_trust = f.index("投信買賣超股數")
        i_dealer = f.index("自營商買賣超股數")
        i_total = f.index("三大法人買賣超股數")
        for row in t["data"]:
            code = row[i_code].strip()
            d = day.setdefault(code, {})
            fv = to_num(row[i_for]) or 0
            fd = to_num(row[i_fdl]) or 0
            d["foreign_lots"] = (fv + fd) / 1000
            d["trust_lots"] = (to_num(row[i_trust]) or 0) / 1000
            d["dealer_lots"] = (to_num(row[i_dealer]) or 0) / 1000
            d["inst_total_lots"] = (to_num(row[i_total]) or 0) / 1000

    js = fetch_json(
        f"https://www.twse.com.tw/rwd/zh/marginTrading/MI_MARGN?date={ymd}&selectType=STOCK&response=json",
        sleep_sec,
    )
    t = pick_table(js, ["代號", "前日餘額", "今日餘額"])
    if t:
        f = t["fields"]
        i_code = f.index("代號")
        prev_idx = [i for i, x in enumerate(f) if x == "前日餘額"]
        today_idx = [i for i, x in enumerate(f) if x == "今日餘額"]
        i_mprev, i_mtoday = prev_idx[0], today_idx[0]
        i_sprev, i_stoday = prev_idx[1], today_idx[1]
        for row in t["data"]:
            code = row[i_code].strip()
            d = day.setdefault(code, {})
            d["margin_prev"] = to_num(row[i_mprev])
            d["margin_bal"] = to_num(row[i_mtoday])
            d["short_prev"] = to_num(row[i_sprev])
            d["short_bal"] = to_num(row[i_stoday])

    return day


def build_row(ymd, d):
    vol = d.get("volume_lots")
    trd = d.get("trades")
    amt = d.get("amount")
    vol_lots = vol / 1000 if vol is not None else None
    avg = (vol_lots / trd) if (vol_lots is not None and trd) else None
    mb, mp = d.get("margin_bal"), d.get("margin_prev")
    sb, sp = d.get("short_bal"), d.get("short_prev")
    ratio = (sb / mb * 100) if (sb is not None and mb) else None
    fmt = lambda v, n=0: "" if v is None else f"{v:.{n}f}"
    return [
        ymd,
        fmt(round(vol_lots) if vol_lots is not None else None),
        fmt(trd),
        fmt(avg, 2),
        fmt(amt / 1e8 if amt is not None else None, 2),
        fmt(round(d["foreign_lots"]) if "foreign_lots" in d else None),
        fmt(round(d["trust_lots"]) if "trust_lots" in d else None),
        fmt(round(d["dealer_lots"]) if "dealer_lots" in d else None),
        fmt(round(d["inst_total_lots"]) if "inst_total_lots" in d else None),
        fmt(mb - mp if mb is not None and mp is not None else None),
        fmt(mb),
        fmt(sb - sp if sb is not None and sp is not None else None),
        fmt(sb),
        fmt(ratio, 2),
    ]


def trading_dates(days):
    dates = set()
    for path in glob.glob(os.path.join(CHART_DIR, "*.csv")):
        with open(path, encoding="utf-8-sig", newline="") as fh:
            for row in csv.DictReader(fh):
                if row.get("date"):
                    dates.add(row["date"].strip())
    ordered = sorted(dates)
    return ordered[-days:] if days else ordered


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--days", type=int, default=250, help="近 N 個交易日 (預設 250 ≈ 1 年)")
    parser.add_argument("--codes", default="", help="僅產生指定純代號 (逗號分隔), 空 = chart_history 全部")
    parser.add_argument("--sleep", type=float, default=0.3, help="每次請求間隔秒數")
    args = parser.parse_args()

    universe = {os.path.splitext(os.path.basename(p))[0] for p in glob.glob(os.path.join(CHART_DIR, "*.csv"))}
    if args.codes:
        universe = {c.strip() for c in args.codes.split(",") if c.strip()}
    print(f"[universe] 共 {len(universe)} 檔, 近 {args.days} 個交易日")

    dates = trading_dates(args.days)
    if not dates:
        raise SystemExit("找不到 chart_history 日期, 請先執行 stock_chart_history.py")

    rows_by_code = {c: [] for c in universe}
    for n, iso in enumerate(dates, 1):
        ymd = iso.replace("-", "")
        day = fetch_day(ymd, args.sleep)
        if day is None:
            print(f"  [{n}/{len(dates)}] {iso} 無資料, 略過")
            continue
        for code in universe:
            d = day.get(code)
            if d:
                rows_by_code[code].append(build_row(iso, d))
        print(f"  [{n}/{len(dates)}] {iso} ok")

    os.makedirs(OUT_DIR, exist_ok=True)
    done, empty = [], []
    for code in sorted(universe):
        rows = rows_by_code[code]
        if not rows:
            empty.append(code)
            continue
        with open(os.path.join(OUT_DIR, f"{code}.csv"), "w", encoding="utf-8-sig", newline="") as fh:
            w = csv.writer(fh)
            w.writerow(OUT_COLUMNS)
            w.writerows(rows)
        done.append(code)

    print(f"\n[summary] 產出 {len(done)} 檔; 無資料 (上櫃/下市等) {len(empty)} 檔")

    # 同步更新 public/chip_history_summary.json（個股籌碼評分用摘要）
    try:
        from stock_chip_summary import build_summary
        build_summary()
    except Exception as e:
        print(f"[warn] chip summary 產生失敗: {e}")


if __name__ == "__main__":
    main()
