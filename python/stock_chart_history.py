"""
stock_chart_history.py - 站內個股 K 線 + 本益比河流圖資料產生器

Universe: 本站表格實際出現的個股 (basic_stock_info / Stock_GVI_ThreeFactor /
Stock_Backtest_Signals / Stock_Backtest_Performance 四份 public CSV 的證券代號聯集)。
每檔產出一份 public/chart_history/<純代號>.csv:
    date,open,high,low,close,volume,eps_ttm   (近 3 年日 K, auto_adjust 還原權息)

eps_ttm 為近 4 季 EPS 合計 (河流圖用, 本站估算非 GoodInfo 原圖), 依序嘗試:
  1. yfinance get_earnings_dates 的 Reported EPS (公告日對齊, 僅採近一年內有公布者)
  2. quarterly_financials 的 Basic/Diluted EPS (季底 + 60 天視為可得)
  3. quarterly_financials 淨利 / sharesOutstanding 推算的季度 EPS
皆無資料時 eps_ttm 留空, 前端河流圖分頁會顯示無資料訊息並導向 GoodInfo 原圖。
"""

import argparse
import csv
import os
import sys
from datetime import datetime, timedelta

import numpy as np
import pandas as pd
import yfinance as yf

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PUBLIC_DIR = os.path.join(BASE_DIR, "public")
OUT_DIR = os.path.join(PUBLIC_DIR, "chart_history")
SOURCE_CSVS = [
    "basic_stock_info.csv",
    "Stock_GVI_ThreeFactor.csv",
    "Stock_Backtest_Signals.csv",
    "Stock_Backtest_Performance.csv",
]


def collect_universe():
    """pure code -> preferred yfinance symbol (有後綴者保留, 純代號預設 .TW)"""
    universe = {}
    for name in SOURCE_CSVS:
        path = os.path.join(PUBLIC_DIR, name)
        if not os.path.exists(path):
            continue
        with open(path, encoding="utf-8-sig", newline="") as fh:
            for row in csv.DictReader(fh):
                raw = (row.get("證券代號") or "").strip()
                if not raw:
                    continue
                pure = raw.split(".")[0].strip()
                if not pure:
                    continue
                if "." in raw and pure not in universe:
                    universe[pure] = raw
                elif pure not in universe:
                    universe[pure] = f"{pure}.TW"
    return universe


def download_prices(symbols):
    """批次下載, 回傳 {symbol: DataFrame[Open,High,Low,Close,Volume]}"""
    result = {}
    if not symbols:
        return result
    try:
        data = yf.download(symbols, period="3y", group_by="ticker", threads=True,
                           auto_adjust=True, progress=False)
    except Exception as e:
        print(f"[警告] 批次下載失敗: {e}")
        data = pd.DataFrame()
    for sym in symbols:
        df = pd.DataFrame()
        try:
            if isinstance(data.columns, pd.MultiIndex):
                if sym in data.columns.levels[0]:
                    df = data[sym].dropna(subset=["Close"]).copy()
            elif not data.empty:
                df = data.dropna(subset=["Close"]).copy()
        except Exception:
            df = pd.DataFrame()
        result[sym] = df
    return result


def _download_one(symbol):
    """單檔下載近 3 年日 K, 統一回傳 [Open,High,Low,Close,Volume] 欄位。"""
    df = yf.download(symbol, period="3y", auto_adjust=True, progress=False)
    if df is None or df.empty:
        return pd.DataFrame()
    if isinstance(df.columns, pd.MultiIndex):
        # 單檔下載在部分版本為 (Price, Ticker) 多層欄位
        try:
            df = df.xs(symbol, level=1, axis=1)
        except Exception:
            return pd.DataFrame()
    return df


def fallback_download(symbol):
    """批次下載無資料時改試另一市場後綴 (.TW <-> .TWO), 例如純代號預設 .TW 失敗的櫃買股。"""
    pure = symbol.split(".")[0]
    alt = f"{pure}.TWO" if symbol.endswith(".TW") else f"{pure}.TW"
    try:
        df = _download_one(alt)
    except Exception:
        return symbol, pd.DataFrame()
    return alt, df


def eps_series_from_earnings_dates(ticker):
    """(available_date, quarterly EPS) 清單; 僅採最新一筆距今 370 天內且 >=4 季者。"""
    try:
        ed = ticker.get_earnings_dates(limit=100)
    except Exception:
        try:
            ed = ticker.get_earnings_dates()
        except Exception:
            return []
    if ed is None or ed.empty or "Reported EPS" not in ed.columns:
        return []
    s = pd.to_numeric(ed["Reported EPS"], errors="coerce").dropna()
    if len(s) < 4:
        return []
    out = []
    for ts, val in s.items():
        d = ts.date() if hasattr(ts, "date") else pd.Timestamp(ts).date()
        out.append((d, float(val)))
    out.sort(key=lambda x: x[0])
    if (datetime.now().date() - out[-1][0]).days > 370:
        return []
    return out


def eps_series_from_financials(ticker, quarterly=True):
    """(available_date, EPS) 清單: 先找 Basic/Diluted EPS 列, 找不到再以淨利/股數推算。"""
    try:
        fin = ticker.quarterly_financials if quarterly else ticker.financials
    except Exception:
        return []
    if fin is None or fin.empty:
        return []
    lag = timedelta(days=60 if quarterly else 120)

    for row_name in ("Basic EPS", "Diluted EPS"):
        if row_name in fin.index:
            s = pd.to_numeric(fin.loc[row_name], errors="coerce").dropna()
            if len(s) >= (4 if quarterly else 1):
                return sorted(
                    ((pd.Timestamp(ts).date() + lag, float(v)) for ts, v in s.items()),
                    key=lambda x: x[0],
                )

    # 以淨利 / 在外股數推算季度 EPS (yfinance 部分版本 financials 無 EPS 列時的備援)
    ni_row = next((r for r in ("Net Income Common Stockholders", "Net Income") if r in fin.index), None)
    if ni_row is None:
        return []
    try:
        shares = (ticker.info or {}).get("sharesOutstanding")
    except Exception:
        shares = None
    if not shares:
        return []
    s = pd.to_numeric(fin.loc[ni_row], errors="coerce").dropna()
    if len(s) < (4 if quarterly else 1):
        return []
    return sorted(
        ((pd.Timestamp(ts).date() + lag, float(v) / float(shares)) for ts, v in s.items()),
        key=lambda x: x[0],
    )


def get_eps_series(symbol):
    """回傳 (series, source): series = [(available_date, quarterly_eps)], source 為文字標籤。"""
    ticker = yf.Ticker(symbol)
    s = eps_series_from_earnings_dates(ticker)
    if s:
        return s, "earnings_dates"
    s = eps_series_from_financials(ticker, quarterly=True)
    if s:
        return s, "quarterly_financials"
    s = eps_series_from_financials(ticker, quarterly=False)
    if s:
        # 年 EPS: 包裝成單季值 = 年 EPS / 4 不正確; 以 key 標記 annual 由呼叫端整段使用
        return s, "annual_financials"
    return [], ""


def compute_eps_ttm(dates, eps_series, source):
    """每個交易日對應的 TTM EPS: 季資料取近 4 季合計 (須滿 4 季); 年資料直接用該年 EPS。"""
    if not eps_series:
        return [None] * len(dates)
    if source == "annual_financials":
        out = []
        for d in dates:
            vals = [v for (ad, v) in eps_series if ad <= d]
            out.append(vals[-1] if vals else None)
        return out
    out = []
    avail = [(ad, v) for ad, v in eps_series]
    for d in dates:
        vals = [v for (ad, v) in avail if ad <= d]
        out.append(sum(vals[-4:]) if len(vals) >= 4 else None)
    return out


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--codes", default="", help="僅產生指定純代號 (逗號分隔), 空 = 全部聯集")
    args = parser.parse_args()

    universe = collect_universe()
    if args.codes:
        wanted = {c.strip() for c in args.codes.split(",") if c.strip()}
        universe = {k: v for k, v in universe.items() if k in wanted}
        # 不在聯集內的指定代號: 以 .TW 為預設 symbol
        for c in wanted:
            universe.setdefault(c, f"{c}.TW")
    print(f"[universe] 共 {len(universe)} 檔")

    symbols = list(universe.values())
    print(f"[download] 批次下載近 3 年日 K ({len(symbols)} 檔)...")
    prices = download_prices(symbols)

    os.makedirs(OUT_DIR, exist_ok=True)
    done, no_price, no_eps = [], [], []
    for pure, sym in sorted(universe.items()):
        df = prices.get(sym, pd.DataFrame())
        used_sym = sym
        if df is None or df.empty:
            used_sym, df = fallback_download(sym)
            if df is None or df.empty:
                # 批次失敗時再試單檔原 symbol
                try:
                    df = _download_one(sym)
                    if df is not None and not df.empty:
                        used_sym = sym
                except Exception:
                    df = pd.DataFrame()
        if df is None or df.empty or "Close" not in df.columns:
            no_price.append(pure)
            print(f"  [skip] {pure} ({used_sym}) 無價格資料")
            continue

        df = df.dropna(subset=["Close"])
        dates = [idx.date() if hasattr(idx, "date") else pd.Timestamp(idx).date() for idx in df.index]
        eps_series, source = get_eps_series(used_sym)
        eps_ttm = compute_eps_ttm(dates, eps_series, source)
        if not eps_series:
            no_eps.append(pure)

        out_path = os.path.join(OUT_DIR, f"{pure}.csv")
        with open(out_path, "w", encoding="utf-8-sig", newline="") as fh:
            w = csv.writer(fh)
            w.writerow(["date", "open", "high", "low", "close", "volume", "eps_ttm"])
            for i, d in enumerate(dates):
                def num(col):
                    v = df.iloc[i][col] if col in df.columns else np.nan
                    return "" if pd.isna(v) else f"{float(v):.2f}"
                vol = df.iloc[i]["Volume"] if "Volume" in df.columns else np.nan
                vol_s = "" if pd.isna(vol) else str(int(float(vol)))
                eps_s = "" if eps_ttm[i] is None else f"{eps_ttm[i]:.4f}"
                w.writerow([d.isoformat(), num("Open"), num("High"), num("Low"), num("Close"), vol_s, eps_s])
        done.append(pure)
        print(f"  [done] {pure} ({used_sym}) {len(dates)} rows eps={source or 'none'}")

    print(f"\n[summary] 產出 {len(done)} 檔; 無價格 {len(no_price)}: {no_price}")
    print(f"[summary] 無 EPS 資料 {len(no_eps)}: {no_eps}")


if __name__ == "__main__":
    main()
