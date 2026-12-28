"""
stock_chip_summary.py - 將 public/chip_history/*.csv 彙整為 public/chip_history_summary.json
供 Stock_GVI_Detail 頁面的「籌碼面評分」使用（三大法人買賣超、融資融券近 5/20 日摘要）。

用法:
    python python/stock_chip_summary.py
"""

import csv
import glob
import json
import os
from datetime import datetime

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PUBLIC_DIR = os.path.join(BASE_DIR, "public")
CHIP_DIR = os.path.join(PUBLIC_DIR, "chip_history")
OUT_PATH = os.path.join(PUBLIC_DIR, "chip_history_summary.json")


def to_num(v):
    s = str(v if v is not None else "").replace(",", "").strip()
    if s in ("", "--", "-"):
        return None
    try:
        return float(s)
    except ValueError:
        return None


def sum_tail(rows, key, n):
    vals = [r[key] for r in rows[-n:] if r.get(key) is not None]
    return sum(vals) if vals else None


def latest(rows, key):
    for r in reversed(rows):
        if r.get(key) is not None:
            return r[key]
    return None


def summarize_csv(path):
    rows = []
    with open(path, encoding="utf-8-sig", newline="") as fh:
        for r in csv.DictReader(fh):
            row = {"date": (r.get("date") or "").strip()}
            for k in (
                "volume_lots", "trades", "amount_yi",
                "foreign_lots", "trust_lots", "dealer_lots", "inst_total_lots",
                "margin_chg", "margin_bal", "short_chg", "short_bal", "short_margin_ratio",
            ):
                row[k] = to_num(r.get(k))
            if row["date"]:
                rows.append(row)
    if not rows:
        return None
    rows.sort(key=lambda x: x["date"])

    vol5 = sum_tail(rows, "volume_lots", 5)
    vol20 = sum_tail(rows, "volume_lots", 20)
    inst5 = sum_tail(rows, "inst_total_lots", 5)
    inst20 = sum_tail(rows, "inst_total_lots", 20)

    margin_bal = latest(rows, "margin_bal")
    if len(rows) >= 6 and rows[-6]["margin_bal"] is not None and margin_bal is not None:
        margin_prev = rows[-6]["margin_bal"]
    elif rows[0]["margin_bal"] is not None and margin_bal is not None:
        margin_prev = rows[0]["margin_bal"]
    else:
        margin_prev = None
    margin5 = (margin_bal - margin_prev) if (margin_bal is not None and margin_prev is not None) else None
    margin5_pct = (margin5 / margin_prev * 100) if (margin5 is not None and margin_prev) else None

    short_bal = latest(rows, "short_bal")
    short_ratio = latest(rows, "short_margin_ratio")
    if short_ratio is None and short_bal is not None and margin_bal:
        short_ratio = short_bal / margin_bal * 100

    r2 = lambda v: None if v is None else round(v, 2)
    return {
        "date": rows[-1]["date"],
        "rows": len(rows),
        "vol5": r2(vol5),
        "vol20": r2(vol20),
        "inst5": r2(inst5),
        "inst20": r2(inst20),
        "inst5Ratio": r2((inst5 / vol5 * 100) if (inst5 is not None and vol5) else None),
        "inst20Ratio": r2((inst20 / vol20 * 100) if (inst20 is not None and vol20) else None),
        "foreign5": r2(sum_tail(rows, "foreign_lots", 5)),
        "trust5": r2(sum_tail(rows, "trust_lots", 5)),
        "dealer5": r2(sum_tail(rows, "dealer_lots", 5)),
        "marginBal": r2(margin_bal),
        "margin5": r2(margin5),
        "margin5Pct": r2(margin5_pct),
        "shortBal": r2(short_bal),
        "shortRatio": r2(short_ratio),
    }


def build_summary(out_path=OUT_PATH):
    stocks = {}
    for path in sorted(glob.glob(os.path.join(CHIP_DIR, "*.csv"))):
        code = os.path.splitext(os.path.basename(path))[0]
        try:
            s = summarize_csv(path)
        except Exception as e:
            print(f"[warn] {code}: {e}")
            continue
        if s:
            stocks[code] = s
    payload = {
        "updatedAt": datetime.now().strftime("%Y-%m-%d %H:%M"),
        "count": len(stocks),
        "stocks": stocks,
    }
    with open(out_path, "w", encoding="utf-8") as fh:
        json.dump(payload, fh, ensure_ascii=False, indent=2)
    print(f"[summary] 寫出 {out_path}（{len(stocks)} 檔）")
    return payload


if __name__ == "__main__":
    build_summary()
