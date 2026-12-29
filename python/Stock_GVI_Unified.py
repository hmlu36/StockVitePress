"""
Stock_GVI_Unified.py - 全方位 GVI 估值 × TDCC 主力籌碼 × 波段量化回測 整合分析引擎
整合原 Stock_GVI_ThreeFactor.py 與 Stock_GVI_Backtest.py 之核心演算法。
只進行一次 TDCC 與 yfinance 批次下載，大幅縮短執行時間與降低限流風險，並統一產出所有報表。
"""

import os
import sys
import io
import json
import datetime
from concurrent.futures import ThreadPoolExecutor, as_completed
import warnings
import ssl
import urllib.request
import numpy as np
import pandas as pd
import yfinance as yf
import twstock

# 確保 Windows Console 支援 UTF-8 輸出
if sys.stdout and hasattr(sys.stdout, 'reconfigure'):
    sys.stdout.reconfigure(encoding='utf-8')
if sys.stderr and hasattr(sys.stderr, 'reconfigure'):
    sys.stderr.reconfigure(encoding='utf-8')

warnings.filterwarnings('ignore')

# -------------------------------------------------------------
# 1. 基礎工具與資料讀取
# -------------------------------------------------------------

def get_stock_list(filename="stock_list.txt"):
    """讀取股票代號清單"""
    current_dir = os.path.dirname(os.path.abspath(__file__))
    file_path = os.path.join(current_dir, filename)

    if not os.path.exists(file_path):
        print(f"[警告] 找不到檔案: {file_path}")
        return []

    stock_ids = []
    try:
        if file_path.endswith('.csv'):
            df = pd.read_csv(file_path, header=None, dtype=str)
            stock_ids = df.iloc[:, 0].dropna().astype(str).str.strip().tolist()
        elif file_path.endswith('.txt'):
            with open(file_path, 'r', encoding='utf-8') as f:
                for line in f:
                    line = line.split('#')[0].strip()
                    if not line:
                        continue
                    parts = line.split(',')
                    for part in parts:
                        clean_part = part.strip().strip("'").strip('"').strip()
                        if clean_part:
                            stock_ids.append(clean_part)

        print(f"[讀取] 成功讀取 {len(stock_ids)} 檔股票代號清單。")
        return stock_ids
    except Exception as e:
        print(f"[錯誤] 讀取股票清單異常: {e}")
        return []

def load_reference_data():
    """讀取彙整清單 CSV 作為輔助參考資料"""
    try:
        current_dir = os.path.dirname(os.path.abspath(__file__))
        csv_path = os.path.join(os.path.dirname(current_dir), 'public', '彙整清單_整理版.csv')

        if not os.path.exists(csv_path):
            return pd.DataFrame()

        df = pd.read_csv(csv_path, dtype={'證券代號': str})
        df.columns = [c.strip() for c in df.columns]
        df['StockID'] = df['證券代號'].astype(str).str.strip()
        return df.set_index('StockID')
    except Exception as e:
        print(f"[提示] 讀取彙整清單失敗: {e}")
        return pd.DataFrame()

def get_tw_name(symbol):
    code = symbol.split('.')[0]
    try:
        return twstock.codes[code].name
    except Exception:
        return symbol

def parse_float(value, default=np.nan):
    if pd.isna(value):
        return default
    if isinstance(value, (int, float)):
        return float(value)
    try:
        s = str(value).replace(',', '').replace('%', '').strip()
        if '/' in s:
            s = s.split('/')[0].strip()
        return float(s)
    except Exception:
        return default

# -------------------------------------------------------------
# 2. TDCC 集保主力大戶數據
# -------------------------------------------------------------

def fetch_tdcc_shareholder_distribution():
    """從 TDCC 取得每週全市場股東持股分級資料"""
    url = "https://smart.tdcc.com.tw/opendata/getOD.ashx?id=1-5"
    print("正在連線 TDCC 集保資料庫下載最新股東持股分級資料...")

    try:
        context = ssl._create_unverified_context()
        req = urllib.request.Request(url, headers={'User-Agent': 'Mozilla/5.0'})
        with urllib.request.urlopen(req, context=context, timeout=20) as response:
            df = pd.read_csv(response)

        df.columns = [c.strip() for c in df.columns]
        date_col = [c for c in df.columns if '日期' in c][0]
        code_col = [c for c in df.columns if '代號' in c or '證券' in c][0]
        level_col = [c for c in df.columns if '分級' in c][0]
        person_col = [c for c in df.columns if '人數' in c][0]
        ratio_col = [c for c in df.columns if '比例' in c or '比率' in c][0]

        df[code_col] = df[code_col].astype(str).str.strip()
        df = df[df[code_col].str.match(r'^\d{4}$')]
        df[level_col] = pd.to_numeric(df[level_col], errors='coerce')
        df[person_col] = pd.to_numeric(df[person_col], errors='coerce').fillna(0)
        df[ratio_col] = pd.to_numeric(df[ratio_col], errors='coerce').fillna(0)

        data_date = str(df[date_col].iloc[0])
        print(f"[TDCC] 集保資料下載成功！結算日期: {data_date}，涵蓋個股數: {df[code_col].nunique()}")

        records = []
        for stock_id, g in df.groupby(code_col):
            # 排除分級 16/17 等合計列
            g_valid = g[(g[level_col] >= 1) & (g[level_col] <= 15)]
            total_holders = g_valid[person_col].sum() if not g_valid.empty else g[person_col].sum()

            level_15 = g[g[level_col] == 15]
            pct_over_1000 = level_15[ratio_col].sum() if not level_15.empty else 0.0
            holders_over_1000 = int(level_15[person_col].sum()) if not level_15.empty else 0

            # 400張以上大戶: 分級 12~15
            level_400plus = g[(g[level_col] >= 12) & (g[level_col] <= 15)]
            pct_over_400 = level_400plus[ratio_col].sum() if not level_400plus.empty else 0.0

            # 100~1000張中實戶: 分級 10~14
            level_mid = g[(g[level_col] >= 10) & (g[level_col] <= 14)]
            pct_100_1000 = level_mid[ratio_col].sum() if not level_mid.empty else 0.0

            # 散戶: 分級 1~9
            level_retail = g[(g[level_col] >= 1) & (g[level_col] <= 9)]
            pct_under_100 = level_retail[ratio_col].sum() if not level_retail.empty else 0.0
            retail_holders = int(level_retail[person_col].sum()) if not level_retail.empty else 0

            if pct_over_1000 >= 60 or pct_over_400 >= 70:
                concentration_tier = "極高 (主力掌控)"
            elif pct_over_1000 >= 45 or pct_over_400 >= 55:
                concentration_tier = "良好 (籌碼集中)"
            elif pct_over_1000 >= 30:
                concentration_tier = "普通 (結構均衡)"
            else:
                concentration_tier = "偏低 (散戶為主)"

            records.append({
                'StockID': stock_id,
                '集保日期': data_date,
                '總股東人數': int(total_holders),
                '千張大戶比例(%)': round(float(pct_over_1000), 2),
                '千張大戶人數': holders_over_1000,
                '400張大戶比例(%)': round(float(pct_over_400), 2),
                '100-1000張比例(%)': round(float(pct_100_1000), 2),
                '100張以下散戶比例(%)': round(float(pct_under_100), 2),
                '散戶人數': retail_holders,
                '籌碼集中等級': concentration_tier
            })

        return pd.DataFrame(records).set_index('StockID')
    except Exception as e:
        print(f"[錯誤] TDCC 集保資料抓取失敗: {e}")
        return pd.DataFrame()

def fetch_mops_company_info():
    """從 TWSE MOPS OpenData 抓取上市/上櫃公司基本資料（全名、實收資本額、成立日、上市日）"""
    urls = [
        ("上市", "https://mopsfin.twse.com.tw/opendata/t187ap03_L.csv"),
        ("上櫃", "https://mopsfin.twse.com.tw/opendata/t187ap03_O.csv"),
    ]
    info_map = {}
    context = ssl._create_unverified_context()
    for market, url in urls:
        try:
            req = urllib.request.Request(url, headers={'User-Agent': 'Mozilla/5.0'})
            with urllib.request.urlopen(req, context=context, timeout=15) as resp:
                df = pd.read_csv(resp, dtype=str)
            df.columns = [c.strip() for c in df.columns]
            code_col = next((c for c in df.columns if '公司代號' in c), None)
            name_col = next((c for c in df.columns if '公司名稱' in c), None)
            cap_col = next((c for c in df.columns if '實收資本額' in c), None)
            est_col = next((c for c in df.columns if '成立日期' in c), None)
            list_col = next((c for c in df.columns if '上市日期' in c or '上櫃日期' in c), None)
            if not code_col:
                continue
            for _, row in df.iterrows():
                code = str(row[code_col]).strip()
                if not code:
                    continue
                cap_val = parse_float(row[cap_col]) if cap_col else np.nan
                info_map[code] = {
                    'companyName': str(row[name_col]).strip() if name_col and pd.notna(row[name_col]) else '',
                    'capital': int(cap_val) if pd.notna(cap_val) else None,
                    'foundedDate': str(row[est_col]).strip() if est_col and pd.notna(row[est_col]) else '',
                    'listedDate': str(row[list_col]).strip() if list_col and pd.notna(row[list_col]) else '',
                    'market': market,
                }
        except Exception as e:
            print(f"[提示] 取得 MOPS {market} 公司基本資料失敗（略過）: {e}")
    if info_map:
        print(f"[MOPS] 成功取得 {len(info_map)} 檔公司基本資料。")
    return info_map

def _fetch_single_norway_tdcc(sid, max_weeks=9):
    """從神秘金字塔 (norway.twsthr.info) 抓取單一個股近 max_weeks 週官方集保分級歷史"""
    url = f"https://norway.twsthr.info/StockHolders.aspx?stock={sid}"
    context = ssl._create_unverified_context()
    req = urllib.request.Request(url, headers={
        'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36'
    })
    with urllib.request.urlopen(req, context=context, timeout=15) as resp:
        html = resp.read().decode('utf-8', errors='ignore')

    tables = pd.read_html(io.StringIO(html))
    t_holders = None
    t_levels = None

    for t in tables:
        if t.shape[0] < 3 or t.shape[1] < 10:
            continue
        hdr = [str(x).strip() for x in t.iloc[0].tolist()]
        if '資料日期' in hdr and any('1000張人數' in h for h in hdr):
            t_holders = t
        elif '資料日期' in hdr and any('小於 1張' in h for h in hdr) and any('1000張' in h for h in hdr):
            t_levels = t

    if t_levels is None:
        return []

    # 解析千張大戶人數 (date -> holders) — 排除 '800~1000張人數'，精準取 '>1000張人數'
    holders_map = {}
    if t_holders is not None:
        hdr_h = [str(x).strip() for x in t_holders.iloc[0].tolist()]
        idx_dt = hdr_h.index('資料日期')
        idx_cnt = next(
            (i for i, h in enumerate(hdr_h) if '>1000張人數' in h.replace(' ', '') or ('1000張人數' in h and '800' not in h and '~' not in h)),
            None
        )
        if idx_cnt is not None:
            for _, row in t_holders.iloc[1:].iterrows():
                dt = str(row.iloc[idx_dt]).strip()
                if dt.isdigit() and len(dt) == 8:
                    val = parse_float(row.iloc[idx_cnt], 0.0)
                    holders_map[dt] = int(val) if pd.notna(val) else 0

    hdr_l = [str(x).strip() for x in t_levels.iloc[0].tolist()]
    idx_dt = hdr_l.index('資料日期')
    under100_keys = ['小於 1張', '1 ~5', '5 ~10', '10 ~15', '15 ~20', '20 ~30', '30 ~40', '40 ~50', '50 ~100']
    mid_keys = ['100 ~200', '200 ~400', '400 ~600', '600 ~800', '800 ~1000']
    u100_idxs = [i for i, h in enumerate(hdr_l) if h in under100_keys]
    mid_idxs = [i for i, h in enumerate(hdr_l) if h in mid_keys]
    o1000_idx = next((i for i, h in enumerate(hdr_l) if '1000張' in h), None)

    rows = []
    for _, row in t_levels.iloc[1:].iterrows():
        dt = str(row.iloc[idx_dt]).strip()
        if not (dt.isdigit() and len(dt) == 8):
            continue
        pct_u100 = round(sum(parse_float(row.iloc[i], 0.0) for i in u100_idxs), 2)
        pct_mid = round(sum(parse_float(row.iloc[i], 0.0) for i in mid_idxs), 2)
        pct_1000 = round(parse_float(row.iloc[o1000_idx], 0.0), 2) if o1000_idx is not None else round(max(0.0, 100.0 - pct_u100 - pct_mid), 2)
        rows.append({
            'StockID': sid,
            '集保日期': dt,
            '100張以下散戶比例(%)': pct_u100,
            '100-1000張比例(%)': pct_mid,
            '千張大戶比例(%)': pct_1000,
            '千張大戶人數': holders_map.get(dt, 0),
        })
        if len(rows) >= max_weeks:
            break
    return rows

def backfill_tdcc_from_norway(stock_ids, hist_df, min_weeks=8):
    """
    若 Data/tdcc_history.csv 中標的累積未滿 min_weeks 週，自動從神秘金字塔 (norway.twsthr.info)
    補齊近 2 個月（9 週）官方集保歷史分級。失敗或離線時自動略過，不影響主流程。
    """
    if not stock_ids:
        return hist_df

    counts = hist_df.groupby('StockID')['集保日期'].nunique().to_dict() if not hist_df.empty else {}
    need_ids = [str(s).split('.')[0].strip() for s in stock_ids if counts.get(str(s).split('.')[0].strip(), 0) < min_weeks]
    if not need_ids:
        return hist_df

    print(f"[TDCC] 偵測到 {len(need_ids)} 檔尚未滿 {min_weeks} 週歷史，正在從神秘金字塔補齊近 2 個月集保紀錄...")
    new_rows = []
    ok_stocks = 0

    with ThreadPoolExecutor(max_workers=6) as ex:
        fut_map = {ex.submit(_fetch_single_norway_tdcc, sid, 9): sid for sid in need_ids}
        for fut in as_completed(fut_map):
            try:
                rows = fut.result()
                if rows:
                    new_rows.extend(rows)
                    ok_stocks += 1
            except Exception:
                pass

    if new_rows:
        print(f"[TDCC] 成功補齊 {ok_stocks}/{len(need_ids)} 檔（共 {len(new_rows)} 筆）近 2 個月集保歷史！")
        hist_df = pd.concat([hist_df, pd.DataFrame(new_rows)], ignore_index=True)
    else:
        print("[TDCC] 本次無法連線神秘金字塔（略過歷史回補，後續每週排程會自動累積）。")
    return hist_df

def update_and_load_tdcc_history(tdcc_df, data_dir, stock_ids=None):
    """將最新一週 TDCC 資料累積寫入 Data/tdcc_history.csv（保留近 10 週 / 約 2 個月），並回傳趨勢摘要"""
    hist_path = os.path.join(data_dir, 'tdcc_history.csv')
    os.makedirs(data_dir, exist_ok=True)
    hist_df = pd.DataFrame()

    if os.path.exists(hist_path):
        try:
            hist_df = pd.read_csv(hist_path, dtype={'StockID': str, '集保日期': str})
        except Exception:
            hist_df = pd.DataFrame()

    if tdcc_df is not None and not tdcc_df.empty:
        new_part = tdcc_df.reset_index()[[
            'StockID', '集保日期', '100張以下散戶比例(%)',
            '100-1000張比例(%)', '千張大戶比例(%)', '千張大戶人數'
        ]].copy()
        new_part['StockID'] = new_part['StockID'].astype(str).str.strip()
        new_part['集保日期'] = new_part['集保日期'].astype(str).str.strip()
        hist_df = pd.concat([hist_df, new_part], ignore_index=True)

    # 若尚未滿 8 週，自動嘗試從神秘金字塔補齊近 2 個月歷史
    if stock_ids:
        hist_df = backfill_tdcc_from_norway(stock_ids, hist_df, min_weeks=8)

    if not hist_df.empty:
        hist_df['StockID'] = hist_df['StockID'].astype(str).str.replace(r'\.0$', '', regex=True).str.strip()
        hist_df['集保日期'] = hist_df['集保日期'].astype(str).str.replace(r'\.0$', '', regex=True).str.replace('-', '', regex=False).str.strip()
        hist_df = hist_df[hist_df['集保日期'].str.match(r'^\d{8}$', na=False)]
        hist_df = hist_df.drop_duplicates(subset=['StockID', '集保日期'], keep='last')
        # 保留最近 10 週日期（完整涵蓋近 2 個月 8~9 週）
        recent_dates = sorted(hist_df['集保日期'].dropna().unique())[-10:]
        hist_df = hist_df[hist_df['集保日期'].isin(recent_dates)]
        try:
            hist_df.to_csv(hist_path, index=False, encoding='utf-8-sig')
        except Exception:
            pass

    history_map = {}
    if not hist_df.empty:
        hist_df = hist_df.sort_values(by='集保日期', ascending=True)
        for sid, g in hist_df.groupby('StockID'):
            recent = g.tail(9)  # 約近 2 個月（8~9 週），由舊到新排列利於繪圖
            dates = recent['集保日期'].tolist()
            u100 = [round(float(x), 2) for x in recent['100張以下散戶比例(%)'].fillna(0)]
            m100 = [round(float(x), 2) for x in recent['100-1000張比例(%)'].fillna(0)]
            o1000 = [round(float(x), 2) for x in recent['千張大戶比例(%)'].fillna(0)]
            h1000 = [int(x) for x in recent['千張大戶人數'].fillna(0)]
            history_map[str(sid)] = {
                'dates': dates,
                'under100': u100,
                'mid100_1000': m100,
                'over1000': o1000,
                'holders1000': h1000,
                'deltaOver1000': round(o1000[-1] - o1000[0], 2) if len(o1000) >= 2 else None,
                'deltaUnder100': round(u100[-1] - u100[0], 2) if len(u100) >= 2 else None,
                'deltaHolders1000': int(h1000[-1] - h1000[0]) if len(h1000) >= 2 else None,
            }
    return history_map

def fetch_mops_monthly_revenue():
    """從 TWSE MOPS OpenData 抓取全市場最新一個月上市/上櫃月營收"""
    urls = [
        ("上市", "https://mopsfin.twse.com.tw/opendata/t187ap05_L.csv"),
        ("上櫃", "https://mopsfin.twse.com.tw/opendata/t187ap05_O.csv"),
    ]
    rows = []
    cum_yoy_map = {}
    context = ssl._create_unverified_context()

    for market, url in urls:
        try:
            req = urllib.request.Request(url, headers={'User-Agent': 'Mozilla/5.0'})
            with urllib.request.urlopen(req, context=context, timeout=15) as resp:
                df = pd.read_csv(resp, dtype=str)
            df.columns = [c.strip().lstrip('\ufeff') for c in df.columns]
            ym_col = next((c for c in df.columns if '資料年月' in c), None)
            code_col = next((c for c in df.columns if '公司代號' in c), None)
            rev_col = next((c for c in df.columns if '當月營收' in c), None)
            cum_yoy_col = next((c for c in df.columns if '前期比較增減' in c), None)
            if not (ym_col and code_col and rev_col):
                continue

            for _, r in df.iterrows():
                code = str(r[code_col]).strip()
                ym_raw = str(r[ym_col]).strip()
                if not code or not ym_raw.isdigit() or len(ym_raw) < 4:
                    continue
                # 民國年月 (如 11511) 轉西元 YYYY-MM
                roc_y = int(ym_raw[:-2])
                mon = int(ym_raw[-2:])
                ym_iso = f"{roc_y + 1911:04d}-{mon:02d}"
                rev_k = parse_float(r[rev_col])
                if pd.isna(rev_k):
                    continue
                rows.append({
                    'StockID': code,
                    'YM': ym_iso,
                    'RevenueK': round(float(rev_k), 2),  # 單位：千元
                })
                if cum_yoy_col:
                    cy = parse_float(r[cum_yoy_col])
                    if pd.notna(cy):
                        cum_yoy_map[code] = round(float(cy), 2)
        except Exception as e:
            print(f"[提示] 抓取 MOPS {market} 月營收失敗（略過）: {e}")

    if rows:
        print(f"[MOPS] 成功取得全市場最新月營收 {len(rows)} 筆（{rows[0]['YM']}）。")
    return pd.DataFrame(rows), cum_yoy_map

def _fetch_single_finmind_revenue(sid, start_date):
    """從 FinMind 免費 API 抓取單一個股近 2 年月營收歷史"""
    url = f"https://api.finmindtrade.com/api/v4/data?dataset=TaiwanStockMonthRevenue&data_id={sid}&start_date={start_date}"
    context = ssl._create_unverified_context()
    req = urllib.request.Request(url, headers={'User-Agent': 'Mozilla/5.0'})
    with urllib.request.urlopen(req, context=context, timeout=12) as resp:
        payload = json.loads(resp.read().decode('utf-8'))
    out = []
    for item in (payload.get('data') or []):
        yr = item.get('revenue_year')
        mo = item.get('revenue_month')
        rev = item.get('revenue')
        if yr and mo and rev is not None:
            out.append({
                'StockID': sid,
                'YM': f"{int(yr):04d}-{int(mo):02d}",
                'RevenueK': round(float(rev) / 1000.0, 2),  # FinMind 單位為元，轉千元與 MOPS 一致
            })
    return out

def update_and_load_monthly_revenue(mops_rev_df, cum_yoy_map, data_dir, stock_ids=None):
    """
    累積近 26 個月月營收至 Data/monthly_revenue_history.csv，
    不足 13 個月的標的自動從 FinMind 補齊，並計算近 12 個月 MoM% / YoY% / 連增月數。
    """
    hist_path = os.path.join(data_dir, 'monthly_revenue_history.csv')
    os.makedirs(data_dir, exist_ok=True)
    hist_df = pd.DataFrame()

    if os.path.exists(hist_path):
        try:
            hist_df = pd.read_csv(hist_path, dtype={'StockID': str, 'YM': str})
        except Exception:
            hist_df = pd.DataFrame()

    if mops_rev_df is not None and not mops_rev_df.empty:
        hist_df = pd.concat([hist_df, mops_rev_df], ignore_index=True)

    # 檢查哪些標的尚未滿 13 個月歷史（需 24 個月才能算出近 12 個月完整 YoY）
    if stock_ids:
        counts = hist_df.groupby('StockID')['YM'].nunique().to_dict() if not hist_df.empty else {}
        need_ids = [str(s).split('.')[0].strip() for s in stock_ids if counts.get(str(s).split('.')[0].strip(), 0) < 13]
        if need_ids:
            start_date = (datetime.date.today() - datetime.timedelta(days=800)).strftime('%Y-%m-%d')
            print(f"[月營收] 偵測到 {len(need_ids)} 檔尚未滿 13 個月歷史，正在從 FinMind 補齊近 2 年月營收...")
            new_rows = []
            ok_cnt = 0
            with ThreadPoolExecutor(max_workers=8) as ex:
                fut_map = {ex.submit(_fetch_single_finmind_revenue, sid, start_date): sid for sid in need_ids}
                for fut in as_completed(fut_map):
                    try:
                        r_list = fut.result()
                        if r_list:
                            new_rows.extend(r_list)
                            ok_cnt += 1
                    except Exception:
                        pass
            if new_rows:
                print(f"[月營收] 成功補齊 {ok_cnt}/{len(need_ids)} 檔（共 {len(new_rows)} 筆）歷史月營收！")
                hist_df = pd.concat([hist_df, pd.DataFrame(new_rows)], ignore_index=True)

    if not hist_df.empty:
        hist_df['StockID'] = hist_df['StockID'].astype(str).str.replace(r'\.0$', '', regex=True).str.strip()
        hist_df['YM'] = hist_df['YM'].astype(str).str.strip()
        hist_df['RevenueK'] = pd.to_numeric(hist_df['RevenueK'], errors='coerce')
        hist_df = hist_df.dropna(subset=['RevenueK'])
        hist_df = hist_df.drop_duplicates(subset=['StockID', 'YM'], keep='last')
        recent_yms = sorted(hist_df['YM'].unique())[-26:]
        hist_df = hist_df[hist_df['YM'].isin(recent_yms)]
        try:
            hist_df.to_csv(hist_path, index=False, encoding='utf-8-sig')
        except Exception:
            pass

    rev_map = {}
    if not hist_df.empty:
        hist_df = hist_df.sort_values(by='YM', ascending=True)
        for sid, g in hist_df.groupby('StockID'):
            by_ym = dict(zip(g['YM'], g['RevenueK']))
            yms_sorted = sorted(by_ym.keys())
            recent_12 = yms_sorted[-12:]
            months = []
            for ym in recent_12:
                y, m = map(int, ym.split('-'))
                prev_m_ym = f"{y - 1:04d}-12" if m == 1 else f"{y:04d}-{m - 1:02d}"
                prev_y_ym = f"{y - 1:04d}-{m:02d}"
                cur_k = by_ym[ym]
                pm_k = by_ym.get(prev_m_ym)
                py_k = by_ym.get(prev_y_ym)
                mom = round(((cur_k - pm_k) / pm_k) * 100.0, 2) if (pm_k and pm_k > 0) else None
                yoy = round(((cur_k - py_k) / py_k) * 100.0, 2) if (py_k and py_k > 0) else None
                months.append({
                    'ym': ym,
                    'revBillion': round(cur_k / 100000.0, 2),  # 千元 -> 億元
                    'momPct': mom,
                    'yoyPct': yoy,
                })

            if not months:
                continue
            latest = months[-1]
            # 計算連續幾個月年增正成長
            streak = 0
            for item in reversed(months):
                if item['yoyPct'] is not None and item['yoyPct'] > 0:
                    streak += 1
                else:
                    break
            max_12m = max(x['revBillion'] for x in months)
            is_high_12m = (len(months) >= 6 and latest['revBillion'] >= max_12m)

            rev_map[str(sid)] = {
                'latestMonth': latest['ym'],
                'latestRevBillion': latest['revBillion'],
                'momPct': latest['momPct'],
                'yoyPct': latest['yoyPct'],
                'cumYoyPct': cum_yoy_map.get(str(sid)) if cum_yoy_map else None,
                'streakYoYUp': streak,
                'isRecordHigh12m': is_high_12m,
                'months': months,
            }
    return rev_map

def calculate_ma_summary(df_p):
    """計算收盤價與成交張數的 1MA / 5MA / 20MA / 60MA 與均線多空排列狀態"""
    empty = {
        'price': {'ma1': None, 'ma5': None, 'ma20': None, 'ma60': None, 'trend': 'neutral'},
        'volumeLots': {'ma1': None, 'ma5': None, 'ma20': None, 'ma60': None},
    }
    if df_p is None or df_p.empty:
        return empty
    try:
        closes = pd.to_numeric(df_p['Close'], errors='coerce').dropna()
        vols = pd.to_numeric(df_p['Volume'], errors='coerce').dropna() / 1000.0  # 轉成張數
        if closes.empty:
            return empty

        p1 = round(float(closes.iloc[-1]), 2)
        p5 = round(float(closes.tail(5).mean()), 2) if len(closes) >= 5 else p1
        p20 = round(float(closes.tail(20).mean()), 2) if len(closes) >= 20 else p5
        p60 = round(float(closes.tail(60).mean()), 2) if len(closes) >= 60 else p20

        if p1 > p5 and p5 > p20:
            trend = 'up'
        elif p1 < p5 and p5 < p20:
            trend = 'down'
        else:
            trend = 'neutral'

        v1 = round(float(vols.iloc[-1]), 1) if not vols.empty else None
        v5 = round(float(vols.tail(5).mean()), 1) if len(vols) >= 5 else v1
        v20 = round(float(vols.tail(20).mean()), 1) if len(vols) >= 20 else v5
        v60 = round(float(vols.tail(60).mean()), 1) if len(vols) >= 60 else v20

        return {
            'price': {'ma1': p1, 'ma5': p5, 'ma20': p20, 'ma60': p60, 'trend': trend},
            'volumeLots': {'ma1': v1, 'ma5': v5, 'ma20': v20, 'ma60': v60},
        }
    except Exception:
        return empty

def calculate_pe_bands(ticker, df_p, info, close):
    """計算本益比 6 級距（倍數與對應價格），供前端繪製本益比估價尺"""
    try:
        eps = info.get('trailingEps', np.nan)
        if pd.isna(eps) or not eps or eps <= 0:
            return {'eps': None, 'currentPe': None, 'bands': []}

        min_pe, max_pe = None, None
        try:
            fin = ticker.financials
            if not fin.empty and 'Basic EPS' in fin.index and df_p is not None and not df_p.empty:
                eps_series = pd.to_numeric(fin.loc['Basic EPS'], errors='coerce').dropna()
                df_idx = pd.to_datetime(df_p.index)
                pe_lows, pe_highs = [], []
                for dt, yr_eps in eps_series.items():
                    if yr_eps and yr_eps > 0:
                        yr_p = df_p.loc[df_idx.year == dt.year]['Close'].dropna()
                        if not yr_p.empty:
                            pe_lows.append(float(yr_p.min()) / float(yr_eps))
                            pe_highs.append(float(yr_p.max()) / float(yr_eps))
                if pe_lows and pe_highs:
                    min_pe = max(3.0, min(pe_lows))
                    max_pe = min(60.0, max(pe_highs))
        except Exception:
            pass

        # 若無歷史財報 EPS，以近 1 年股價 / trailingEps 估算上下緣
        if min_pe is None or max_pe is None or max_pe <= min_pe:
            if df_p is not None and not df_p.empty:
                recent = df_p['Close'].tail(250).dropna()
                if not recent.empty:
                    min_pe = max(3.0, float(recent.min()) / float(eps))
                    max_pe = min(60.0, float(recent.max()) / float(eps))

        if min_pe is None or max_pe is None or max_pe <= min_pe:
            cur_pe = float(close) / float(eps) if (close and not pd.isna(close)) else 12.0
            min_pe = max(5.0, round(cur_pe * 0.65, 1))
            max_pe = round(cur_pe * 1.45, 1)

        step = (max_pe - min_pe) / 5.0
        bands = []
        for i in range(6):
            mult = round(min_pe + step * i, 1)
            price = round(mult * float(eps), 2)
            bands.append({'level': i + 1, 'multiple': mult, 'price': price})

        current_pe = round(float(close) / float(eps), 2) if (close and not pd.isna(close)) else None
        return {'eps': round(float(eps), 2), 'currentPe': current_pe, 'bands': bands}
    except Exception:
        return {'eps': None, 'currentPe': None, 'bands': []}

def calculate_dynamic_exit(df_p, fair_price=None, trail_pct=0.10):
    """
    估值分層 × 週收盤最高價移動停利 × 60 週線長線防守：
    1. 日線轉週線 (W-FRI)
    2. 計算近 52 週最高週收盤價與移動警戒價 (WeeklyHigh * (1 - trail_pct))
    3. 計算 60 週移動平均線 (60WMA)
    4. 依現價 vs 合理估價 (fair_price) 判定低估區(不賣) / 溢價區(啟動移動停利) / 跌破 60 週線(分批出場)
    """
    empty = {
        'fairPrice': fair_price,
        'premiumPct': None,
        'weeklyClose': None,
        'weeklyHigh52w': None,
        'trailStopPrice': None,
        'drawdownFromHighPct': None,
        'wma60': None,
        'wma60Weeks': 0,
        'biasWma60Pct': None,
        'zone': 'unknown',
        'statusLabel': '資料不足',
        'actionAdvice': '尚無足夠週線資料',
    }
    if df_p is None or df_p.empty or len(df_p) < 20:
        return empty
    try:
        df = df_p.copy()
        df.index = pd.to_datetime(df.index)
        closes = pd.to_numeric(df['Close'], errors='coerce').dropna()
        if closes.empty:
            return empty

        weekly = closes.resample('W-FRI').last().dropna()
        if len(weekly) < 5:
            return empty

        curr_w = float(weekly.iloc[-1])
        high_52w = float(weekly.tail(52).max())
        trail_stop = round(high_52w * (1.0 - trail_pct), 2)
        dd_from_high = ((curr_w - high_52w) / high_52w * 100.0) if high_52w > 0 else 0.0

        wma_win = min(60, len(weekly))
        wma60 = float(weekly.tail(wma_win).mean())
        bias_wma60 = ((curr_w - wma60) / wma60 * 100.0) if wma60 > 0 else 0.0

        premium_pct = None
        if fair_price and fair_price > 0:
            premium_pct = ((curr_w - fair_price) / fair_price) * 100.0

        is_undervalued = (premium_pct is not None and premium_pct <= 0)
        is_below_wma60 = curr_w < wma60
        is_trail_triggered = curr_w <= trail_stop

        if is_undervalued:
            zone = 'undervalued'
            status_label = '🟢 低估續抱區'
            action_advice = '仍在合理估價以下，不啟動移動停利（免被短線洗出），可安心續抱或逢低佈局。'
        elif is_below_wma60:
            zone = 'below_wma60'
            status_label = '🔴 跌破 60 週線'
            action_advice = '長線趨勢轉弱且高於合理價，建議依 60 週線紀律分批減碼或出場鎖利。'
        elif is_trail_triggered:
            zone = 'trail_triggered'
            status_label = f'🟠 觸發 -{int(trail_pct * 100)}% 警戒'
            action_advice = f'溢價區自高點回落已破警戒價 {trail_stop}，建議先減碼 1/4（25%），剩餘以 60 週線續抱。'
        else:
            zone = 'tracking_safe'
            status_label = '🟡 溢價動態追蹤中'
            action_advice = f'高於合理價但尚未跌破警戒價 {trail_stop}，可繼續陪好公司走，隨創高上調警戒價。'

        return {
            'fairPrice': round(float(fair_price), 2) if fair_price else None,
            'premiumPct': round(float(premium_pct), 2) if premium_pct is not None else None,
            'weeklyClose': round(curr_w, 2),
            'weeklyHigh52w': round(high_52w, 2),
            'trailStopPrice': trail_stop,
            'drawdownFromHighPct': round(dd_from_high, 2),
            'wma60': round(wma60, 2),
            'wma60Weeks': wma_win,
            'biasWma60Pct': round(bias_wma60, 2),
            'zone': zone,
            'statusLabel': status_label,
            'actionAdvice': action_advice,
        }
    except Exception:
        return empty

def run_dynamic_exit_backtest(df_p, fair_price=None, trail_pct=0.10):
    """
    動態出場策略 3 年週線回測：
    - 進場：站上 20 週線或處於低估區且週收盤轉強
    - 分批減碼：
      1. 若仍在低估區 (Close <= fair_price)，不啟動移動停利
      2. 若高於合理價且自持倉最高週收盤回落達 trail_pct (-10%)，先減碼 1/4 (25%)
      3. 若週收盤跌破 60 週線 (60WMA)，出清剩餘持股
    """
    res = {'cagr': 0.0, 'cumReturn': 0.0, 'mdd': 0.0, 'partialExits': 0, 'fullExits': 0}
    if df_p is None or df_p.empty or len(df_p) < 60:
        return res
    try:
        df = df_p.copy()
        df.index = pd.to_datetime(df.index)
        closes = pd.to_numeric(df['Close'], errors='coerce').dropna()
        weekly = closes.resample('W-FRI').last().dropna()
        if len(weekly) < 30:
            return res

        wma20 = weekly.rolling(20).mean()
        wma60 = weekly.rolling(min(60, max(25, len(weekly) // 2))).mean()

        cash = 1.0
        shares = 0.0
        peak_close = 0.0
        trimmed = False
        equity = [1.0]
        partial_exits = 0
        full_exits = 0

        start_idx = 20
        for i in range(start_idx, len(weekly)):
            c = float(weekly.iloc[i])
            m20 = float(wma20.iloc[i]) if pd.notna(wma20.iloc[i]) else c
            m60 = float(wma60.iloc[i]) if pd.notna(wma60.iloc[i]) else m20

            if shares == 0:
                if c >= m20 and c >= m60:
                    shares = cash / c
                    cash = 0.0
                    peak_close = c
                    trimmed = False
            else:
                if c > peak_close:
                    peak_close = c
                is_overvalued = (fair_price is None) or (c > fair_price)
                if c < m60:
                    cash += shares * c
                    shares = 0.0
                    full_exits += 1
                elif is_overvalued and (not trimmed) and c <= peak_close * (1.0 - trail_pct):
                    sell_shares = shares * 0.25
                    cash += sell_shares * c
                    shares -= sell_shares
                    trimmed = True
                    partial_exits += 1

            equity.append(cash + shares * c)

        final_eq = equity[-1]
        cum_ret = (final_eq - 1.0) * 100.0
        years = max((len(weekly) - start_idx) / 52.0, 0.5)
        cagr = ((final_eq ** (1.0 / years)) - 1.0) * 100.0 if final_eq > 0 else -100.0
        eq_s = pd.Series(equity)
        dd = (eq_s - eq_s.cummax()) / eq_s.cummax()
        mdd = abs(float(dd.min())) * 100.0

        return {
            'cagr': round(cagr, 2),
            'cumReturn': round(cum_ret, 2),
            'mdd': round(mdd, 2),
            'partialExits': partial_exits,
            'fullExits': full_exits,
        }
    except Exception:
        return res

def calculate_three_rates_trend(ticker):
    """
    從 yfinance 季報 (quarterly_financials) 計算近 4~5 季的「毛利率 / 營益率 / 淨利率」走勢，
    並判定是否達成「基本面回升：三率三升」（季增 QoQ 或年增 YoY）。
    """
    empty = {
        'isThreeUpQoQ': False,
        'isThreeUpYoY': False,
        'isThreeUp': False,
        'statusLabel': '資料不足',
        'qoqDelta': {'gross': None, 'op': None, 'net': None},
        'yoyDelta': {'gross': None, 'op': None, 'net': None},
        'quarters': [],
    }
    try:
        qf = ticker.quarterly_financials
        if qf is None or qf.empty:
            return empty

        rev_key = next((k for k in ['Total Revenue', 'Operating Revenue'] if k in qf.index), None)
        if not rev_key:
            return empty

        # 依日期由新到舊排序欄位
        cols = sorted(qf.columns, reverse=True)
        records = []
        for col in cols[:5]:
            rev = parse_float(qf.loc[rev_key, col])
            if pd.isna(rev) or rev <= 0:
                continue
            gp = parse_float(qf.loc['Gross Profit', col]) if 'Gross Profit' in qf.index else np.nan
            op = parse_float(qf.loc['Operating Income', col]) if 'Operating Income' in qf.index else np.nan
            ni = parse_float(qf.loc['Net Income', col]) if 'Net Income' in qf.index else np.nan
            pt = parse_float(qf.loc['Pretax Income', col]) if 'Pretax Income' in qf.index else np.nan

            gm = round((gp / rev) * 100.0, 2) if pd.notna(gp) else None
            om = round((op / rev) * 100.0, 2) if pd.notna(op) else None
            nm = round((ni / rev) * 100.0, 2) if pd.notna(ni) else None
            pm = round((pt / rev) * 100.0, 2) if pd.notna(pt) else None
            nom = round(pm - om, 2) if pm is not None and om is not None else None

            if hasattr(col, 'year'):
                q_num = (col.month - 1) // 3 + 1
                q_label = f"{col.year}Q{q_num}"
            else:
                q_label = str(col)[:10]

            records.append({
                'quarter': q_label,
                'grossMargin': gm,
                'opMargin': om,
                'netMargin': nm,
                'pretaxMargin': pm,
                'nonOpMargin': nom,
            })

        if len(records) < 2:
            return empty

        cur = records[0]
        prev = records[1]

        def diff(a, b):
            if a is None or b is None:
                return None
            return round(a - b, 2)

        qoq = {
            'gross': diff(cur['grossMargin'], prev['grossMargin']),
            'op': diff(cur['opMargin'], prev['opMargin']),
            'net': diff(cur['netMargin'], prev['netMargin']),
        }
        is_qoq_up = all(v is not None and v > 0 for v in qoq.values())

        yoy = {'gross': None, 'op': None, 'net': None}
        is_yoy_up = False
        if len(records) >= 5:
            prev_y = records[4]
            yoy = {
                'gross': diff(cur['grossMargin'], prev_y['grossMargin']),
                'op': diff(cur['opMargin'], prev_y['opMargin']),
                'net': diff(cur['netMargin'], prev_y['netMargin']),
            }
            is_yoy_up = all(v is not None and v > 0 for v in yoy.values())

        is_three_up = is_qoq_up or is_yoy_up
        if is_qoq_up and is_yoy_up:
            status = '🚀 三率三升 (季增+年增)'
        elif is_qoq_up:
            status = '🚀 三率三升 (季增 QoQ)'
        elif is_yoy_up:
            status = '🚀 三率三升 (年增 YoY)'
        else:
            up_cnt = sum(1 for v in qoq.values() if v is not None and v > 0)
            if up_cnt == 2:
                status = '📈 三率二升 (季增)'
            elif up_cnt == 1:
                status = '➖ 三率一升 (季增)'
            else:
                status = '📉 三率走弱 (季減)'

        return {
            'isThreeUpQoQ': is_qoq_up,
            'isThreeUpYoY': is_yoy_up,
            'isThreeUp': is_three_up,
            'statusLabel': status,
            'qoqDelta': qoq,
            'yoyDelta': yoy,
            'quarters': records[:4],
        }
    except Exception:
        return empty

def get_dividend_history_5y(ticker):
    """從 yfinance 取得近 5 年年度現金股利"""
    try:
        divs = ticker.dividends
        if divs is None or divs.empty:
            return []
        divs_df = divs.reset_index()
        divs_df.columns = ['Date', 'Cash']
        divs_df['Year'] = pd.to_datetime(divs_df['Date']).dt.year
        by_year = divs_df.groupby('Year')['Cash'].sum().sort_index(ascending=False).head(5)
        return [
            {'year': int(yr), 'cash': round(float(val), 2), 'stock': 0.0}
            for yr, val in by_year.items()
        ]
    except Exception:
        return []

def classify_cyclical_or_avoid(stock_id, name='', sector='', industry=''):
    """
    判定是否屬於台股「四大慘業（DRAM/面板/太陽能/LED）」或「景氣循環股（鋼鐵/塑化/水泥/航運/營建/造紙/紡織/能源等）」
    回傳: (is_excluded: bool, reason: str)
    """
    sid = str(stock_id).split('.')[0].strip()
    name_s = str(name or '')
    sec_s = str(sector or '').lower()
    ind_s = str(industry or '').lower()

    # 1. 台股四大慘業代表代號與關鍵字
    dram_codes = {'2344', '2408', '2337', '3006', '6770', '3260', '4967', '5289', '8271'}
    panel_codes = {'2409', '3481', '6116', '8215', '3049', '6176'}
    solar_codes = {'3576', '6443', '6244', '3691', '6477', '4934', '2406'}
    led_codes = {'3714', '2393', '3437', '2426', '2340', '3031', '6168'}

    if sid in dram_codes or any(k in name_s for k in ['華邦電', '南亞科', '旺宏', '晶豪科', '力積電']):
        return True, '四大慘業(DRAM)'
    if sid in panel_codes or any(k in name_s for k in ['友達', '群創', '彩晶']):
        return True, '四大慘業(面板)'
    if sid in solar_codes or 'solar' in ind_s or any(k in name_s for k in ['聯合再生', '元晶', '茂迪', '安集']):
        return True, '四大慘業(太陽能)'
    if sid in led_codes or any(k in name_s for k in ['富采', '億光', '榮創']):
        return True, '四大慘業(LED)'

    # 2. 景氣循環股（航運、鋼鐵、塑化、水泥、能源、營建、造紙、原物料）
    shipping_codes = {'2603', '2609', '2615', '2605', '2606', '2610', '2618', '2637', '5608'}
    if sid in shipping_codes or any(k in ind_s for k in ['marine shipping', 'airlines', 'shipping']):
        return True, '景氣循環(航運)'

    if 'steel' in ind_s or any(k in name_s for k in ['中鋼', '中鴻', '大成鋼', '東和鋼', '豐興', '美亞', '運錩']):
        return True, '景氣循環(鋼鐵)'

    if sec_s == 'energy' or any(k in ind_s for k in ['oil & gas', 'coal', 'refining']):
        return True, '景氣循環(能源/石化)'

    if sec_s == 'basic materials' or any(k in ind_s for k in ['chemical', 'building materials', 'copper', 'aluminum', 'paper', 'lumber']):
        return True, '景氣循環(原物料/塑化/水泥)'

    if sec_s == 'real estate' or any(k in ind_s for k in ['engineering & construction', 'real estate', 'residential construction', 'homebuilding']):
        return True, '景氣循環(營建/地產)'

    if any(k in ind_s for k in ['textile', 'apparel manufacturing']):
        return True, '景氣循環(紡織)'

    return False, ''

def compute_buy_priority(decision, timing_advice, is_excluded, l1='Fail', l2='Fail', l3='Fail', four_levels='未達標'):
    """
    計算選股優先序（數字越小越優先）：
    1: 四關卡全過 (L1+L2+L3 Pass, 優良) + 強烈買進 (便宜)
    2: 四關卡全過 (L1+L2+L3 Pass, 優良) + 持有/買進 (合理)
    3: 四關卡全過 (L1+L2+L3 Pass, 優良) + 分批獲利 (昂貴，基本面極佳待拉回)
    4: 一般非排除產業（未全過四關卡，再依 GVI 排序）
    5: 賣出 (貴且差)
    9: 四大慘業 / 景氣循環股
    """
    if is_excluded:
        return 9
    dec = str(decision or '')
    all_pass = (str(l1) == 'Pass' and str(l2) == 'Pass' and str(l3) == 'Pass') or (str(four_levels) == '優良')
    if all_pass:
        if '強烈買進' in dec:
            return 1
        if '賣出' in dec or '分批獲利' in dec:
            return 3
        return 2
    if '賣出' in dec:
        return 5
    return 4

def clean_json_value(v):
    """將 NaN / Inf / numpy 型別轉換為標準 JSON 可序列化值"""
    if v is None:
        return None
    if isinstance(v, (np.bool_, bool)):
        return bool(v)
    if isinstance(v, (np.integer, int)):
        return int(v)
    if isinstance(v, (np.floating, float)):
        if np.isnan(v) or np.isinf(v):
            return None
        return round(float(v), 2)
    if isinstance(v, dict):
        return {k: clean_json_value(val) for k, val in v.items()}
    if isinstance(v, list):
        return [clean_json_value(item) for item in v]
    if isinstance(v, str) and v.strip().lower() == 'nan':
        return None
    if pd.isna(v):
        return None
    return v

# -------------------------------------------------------------
# 3. 演算法模組：成交量分析、五大守則、最低PE
# -------------------------------------------------------------

def _prepare_triple_signal_df(df_p, fast=12, slow=26, sig=9, bb_len=20, bb_k=2.0, ma_len=20):
    """計算『三線同出』所需技術指標（與 XQ 腳本公式一致）"""
    df = df_p.copy()
    for col in ['Open', 'High', 'Low', 'Close', 'Volume']:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors='coerce')
    df = df.dropna(subset=['Close'])
    if df.empty:
        return df

    high_s = df['High'].fillna(df['Close']) if 'High' in df.columns else df['Close']
    low_s = df['Low'].fillna(df['Close']) if 'Low' in df.columns else df['Close']
    # 加權收盤價 (與 XQ weightedclose() 一致)
    wc = (high_s + low_s + df['Close'] * 2.0) / 4.0

    # MACD(12, 26, 9)
    ema_fast = wc.ewm(span=fast, adjust=False).mean()
    ema_slow = wc.ewm(span=slow, adjust=False).mean()
    dif = ema_fast - ema_slow
    macd_sig = dif.ewm(span=sig, adjust=False).mean()
    df['_osc'] = dif - macd_sig

    # 布林通道(20, 2)
    bb_mid = df['Close'].rolling(bb_len).mean()
    bb_std = df['Close'].rolling(bb_len).std(ddof=0)
    df['_bb_up'] = bb_mid + bb_k * bb_std
    df['_bb_dn'] = bb_mid - bb_k * bb_std
    df['_bb_bw'] = np.where(bb_mid > 0, ((df['_bb_up'] - df['_bb_dn']) / bb_mid) * 100.0, np.nan)

    # 20MA
    df['_ma'] = df['Close'].rolling(ma_len).mean()
    # 成交張數（yfinance 單位為股）
    df['_vol_lots'] = (df['Volume'].fillna(0) / 1000.0) if 'Volume' in df.columns else 0.0
    return df

def calculate_triple_signal(df_p, fast=12, slow=26, sig=9, bb_len=20, bb_k=2.0, ma_len=20, ma_up_bars=1, min_vol_lots=500):
    """
    三線同出選股條件（動能 + 波動 + 趨勢）：
    1. MACD(12,26,9) 柱狀體由負轉正：osc > 0 且 osc[1] <= 0
    2. 布林通道(20,2) 開口放大：bw > bw[1] 且 up > up[1] 且 dn < dn[1]
    3. 站上向上的 20 日線：Close > MA20 且 MA20 > MA20[ma_up_bars]
    4. 最低成交量 >= 500 張
    出場參考：連續 3 日收盤跌破 20 日均線
    """
    empty = {
        'isSignalToday': False,
        'condMacd': False,
        'condBbOpen': False,
        'condMaUp': False,
        'condVol': False,
        'passedCoreCount': 0,
        'macdOsc': None,
        'macdOscPrev': None,
        'bbWidth': None,
        'bbWidthPrev': None,
        'bbUpRising': False,
        'bbDnFalling': False,
        'ma20': None,
        'distMa20Pct': None,
        'volLots': None,
        'minVolLots': min_vol_lots,
        'exitBelowMaDays': 0,
        'isExitTriggered': False,
        'signalLabel': '資料不足',
        'date': '',
    }
    if df_p is None or df_p.empty or len(df_p) < max(slow + sig, bb_len + 5, ma_len + ma_up_bars + 3):
        return empty
    try:
        df = _prepare_triple_signal_df(df_p, fast, slow, sig, bb_len, bb_k, ma_len)
        if len(df) < bb_len + ma_up_bars + 3:
            return empty

        c0 = float(df['Close'].iloc[-1])
        osc0 = float(df['_osc'].iloc[-1])
        osc1 = float(df['_osc'].iloc[-2])
        bw0 = float(df['_bb_bw'].iloc[-1])
        bw1 = float(df['_bb_bw'].iloc[-2])
        up0 = float(df['_bb_up'].iloc[-1])
        up1 = float(df['_bb_up'].iloc[-2])
        dn0 = float(df['_bb_dn'].iloc[-1])
        dn1 = float(df['_bb_dn'].iloc[-2])
        ma0 = float(df['_ma'].iloc[-1])
        ma_prev = float(df['_ma'].iloc[-1 - ma_up_bars])
        vol_lots = float(df['_vol_lots'].iloc[-1])

        if any(pd.isna(x) for x in [c0, osc0, osc1, bw0, bw1, up0, up1, dn0, dn1, ma0, ma_prev]):
            return empty

        cond_macd = (osc0 > 0) and (osc1 <= 0)
        bb_up_rising = up0 > up1
        bb_dn_falling = dn0 < dn1
        cond_bb_open = (bw0 > bw1) and bb_up_rising and bb_dn_falling
        cond_ma_up = (c0 > ma0) and (ma0 > ma_prev)
        cond_vol = vol_lots >= min_vol_lots

        passed_core = int(cond_macd) + int(cond_bb_open) + int(cond_ma_up)
        is_signal = cond_macd and cond_bb_open and cond_ma_up and cond_vol

        # 計算連續跌破 20MA 天數
        below_days = 0
        for i in range(len(df) - 1, -1, -1):
            ci = df['Close'].iloc[i]
            mi = df['_ma'].iloc[i]
            if pd.isna(ci) or pd.isna(mi) or ci >= mi:
                break
            below_days += 1
        is_exit = below_days >= 3

        if is_signal:
            label = '🔥 三線同出成立'
        elif is_exit:
            label = f'⚠️ 破月線 {below_days} 日 (出場)'
        elif passed_core == 3 and not cond_vol:
            label = '⚡ 三條件合 (量未達標)'
        elif passed_core == 2:
            label = '👀 滿足 2/3 條件'
        elif passed_core == 1:
            label = '滿足 1/3 條件'
        else:
            label = '未觸發'

        dt = df.index[-1]
        dt_str = dt.strftime('%Y-%m-%d') if hasattr(dt, 'strftime') else str(dt)[:10]

        return {
            'isSignalToday': bool(is_signal),
            'condMacd': bool(cond_macd),
            'condBbOpen': bool(cond_bb_open),
            'condMaUp': bool(cond_ma_up),
            'condVol': bool(cond_vol),
            'passedCoreCount': passed_core,
            'macdOsc': round(osc0, 2),
            'macdOscPrev': round(osc1, 2),
            'bbWidth': round(bw0, 2),
            'bbWidthPrev': round(bw1, 2),
            'bbUpRising': bool(bb_up_rising),
            'bbDnFalling': bool(bb_dn_falling),
            'ma20': round(ma0, 2),
            'distMa20Pct': round(((c0 / ma0) - 1.0) * 100.0, 2) if ma0 > 0 else None,
            'volLots': round(vol_lots, 0),
            'minVolLots': min_vol_lots,
            'exitBelowMaDays': int(below_days),
            'isExitTriggered': bool(is_exit),
            'signalLabel': label,
            'date': dt_str,
        }
    except Exception:
        return empty

def run_triple_signal_backtest(df_p, fast=12, slow=26, sig=9, bb_len=20, bb_k=2.0, ma_len=20, ma_up_bars=1, min_vol_lots=500, exit_below_days=3):
    """
    三線同出策略回測（對齊 XQ：下期開盤價進出場）：
    - 進場：MACD 柱狀體翻正 + 布林開口放大 + 站上向上 20MA + 成交量 >= 500 張 -> 隔日開盤價買進
    - 出場：連續 3 日收盤價跌破 20MA -> 隔日開盤價賣出
    """
    res = {
        'trades': 0,
        'wins': 0,
        'losses': 0,
        'winRate': 0.0,
        'cumReturn': 0.0,
        'cagr': 0.0,
        'avgReturn': 0.0,
        'profitFactor': 0.0,
        'mdd': 0.0,
        'status': '空手觀望',
        'entryDate': '-',
        'currentPnl': 0.0,
    }
    if df_p is None or df_p.empty or len(df_p) < max(60, slow + sig + 20):
        return res
    try:
        df = _prepare_triple_signal_df(df_p, fast, slow, sig, bb_len, bb_k, ma_len)
        n = len(df)
        if n < 60:
            return res

        in_pos = False
        pending_action = None  # 'buy' | 'sell' | None
        entry_price = 0.0
        entry_date = None
        below_streak = 0
        trade_returns = []
        equity = [1.0]

        start_i = max(slow + sig, bb_len + ma_up_bars + 2)
        for i in range(start_i, n):
            dt = df.index[i]
            o_i = float(df['Open'].iloc[i]) if ('Open' in df.columns and pd.notna(df['Open'].iloc[i]) and df['Open'].iloc[i] > 0) else float(df['Close'].iloc[i])
            c_i = float(df['Close'].iloc[i])

            # 1. 先執行前一日訊號的下期開盤價委託
            if pending_action == 'buy' and not in_pos:
                in_pos = True
                entry_price = o_i
                entry_date = dt
                below_streak = 0
                pending_action = None
            elif pending_action == 'sell' and in_pos:
                ret = (o_i - entry_price) / entry_price if entry_price > 0 else 0.0
                trade_returns.append(ret)
                equity.append(equity[-1] * (1.0 + ret))
                in_pos = False
                entry_price = 0.0
                entry_date = None
                below_streak = 0
                pending_action = None

            # 2. 更新當日收盤指標訊號
            ma_i = df['_ma'].iloc[i]
            if pd.isna(ma_i):
                equity.append(equity[-1] if not in_pos else equity[-1] * (c_i / entry_price))
                continue

            if not in_pos:
                osc0, osc1 = df['_osc'].iloc[i], df['_osc'].iloc[i - 1]
                bw0, bw1 = df['_bb_bw'].iloc[i], df['_bb_bw'].iloc[i - 1]
                up0, up1 = df['_bb_up'].iloc[i], df['_bb_up'].iloc[i - 1]
                dn0, dn1 = df['_bb_dn'].iloc[i], df['_bb_dn'].iloc[i - 1]
                ma_prev = df['_ma'].iloc[i - ma_up_bars]
                vol_l = df['_vol_lots'].iloc[i]

                if all(pd.notna(x) for x in [osc0, osc1, bw0, bw1, up0, up1, dn0, dn1, ma_prev]):
                    if (
                        (osc0 > 0 and osc1 <= 0)
                        and (bw0 > bw1 and up0 > up1 and dn0 < dn1)
                        and (c_i > ma_i and ma_i > ma_prev)
                        and (vol_l >= min_vol_lots)
                    ):
                        pending_action = 'buy'
            else:
                if c_i < ma_i:
                    below_streak += 1
                    if below_streak >= exit_below_days:
                        pending_action = 'sell'
                else:
                    below_streak = 0

        # 結算仍在場內部位
        last_close = float(df['Close'].iloc[-1])
        mtm_equity = equity[-1]
        if in_pos and entry_price > 0:
            cur_ret = (last_close - entry_price) / entry_price
            mtm_equity = equity[-1] * (1.0 + cur_ret)
            res['status'] = '持有中'
            res['entryDate'] = entry_date.strftime('%Y-%m-%d') if hasattr(entry_date, 'strftime') else str(entry_date)[:10]
            res['currentPnl'] = round(cur_ret * 100.0, 2)

        if trade_returns:
            wins = [r for r in trade_returns if r > 0]
            losses = [abs(r) for r in trade_returns if r < 0]
            res['trades'] = len(trade_returns)
            res['wins'] = len(wins)
            res['losses'] = len(losses)
            res['winRate'] = round((len(wins) / len(trade_returns)) * 100.0, 2)
            res['avgReturn'] = round((sum(trade_returns) / len(trade_returns)) * 100.0, 2)
            total_gain = sum(wins)
            total_loss = sum(losses)
            res['profitFactor'] = round(total_gain / total_loss, 2) if total_loss > 0 else (99.0 if total_gain > 0 else 0.0)

        cum_ret = mtm_equity - 1.0
        res['cumReturn'] = round(cum_ret * 100.0, 2)
        years = max((n - start_i) / 250.0, 0.5)
        cagr = ((mtm_equity ** (1.0 / years)) - 1.0) if mtm_equity > 0 else -1.0
        res['cagr'] = round(cagr * 100.0, 2)

        eq_series = pd.Series(equity + ([mtm_equity] if in_pos else []))
        dd = (eq_series - eq_series.cummax()) / eq_series.cummax()
        res['mdd'] = round(abs(float(dd.min())) * 100.0, 2)
        return res
    except Exception:
        return res

def calculate_zulu_checks(stock_dict):
    """
    『祖魯法則』分析評估法（小型高成長股 14 項評估，對應書中延伸學習）。
    註：質化或無免費資料的項目（融資比率、經營階層樂觀）標記為 'na'（待補/質化）。
    """
    fin = stock_dict.get('financials') or {}
    val = stock_dict.get('valuation') or {}
    chips = stock_dict.get('chips') or {}
    de = stock_dict.get('dynamicExit') or {}
    ts = stock_dict.get('tripleSignal') or {}

    pe = val.get('pe')
    eg = fin.get('earningsGrowth')
    roe = fin.get('roe')
    gm = fin.get('grossMargin')
    opm = fin.get('opMargin')
    debt = fin.get('debtRatio')
    fcf = fin.get('fcfPerShare')
    cap = stock_dict.get('capital')
    cap_b = round(float(cap) / 1e8, 1) if cap else None
    over1000 = chips.get('over1000Pct')
    bias_w60 = de.get('biasWma60Pct')
    dist_m20 = ts.get('distMa20Pct')

    # 1. PEG < 0.66 (< 0.5 更好)
    peg = None
    if pe is not None and eg is not None and float(pe) > 0 and float(eg) > 0:
        peg = round(float(pe) / float(eg), 2)
    c1_state = ('pass' if peg < 0.66 else 'fail') if peg is not None else 'na'
    c1_val = f"PEG {peg}x" + (" (★<0.5)" if (peg is not None and peg < 0.5) else "") if peg is not None else '待補/無成長率'

    # 2. PE < 15
    c2_state = ('pass' if 0 < float(pe) < 15 else 'fail') if pe is not None else 'na'
    c2_val = f"{round(float(pe), 2)}x" if pe is not None else '待補'

    # 3. ROE > 15%
    c3_state = ('pass' if float(roe) > 15 else 'fail') if roe is not None else 'na'
    c3_val = f"{round(float(roe), 2)}%" if roe is not None else '待補'

    # 4. EPS/獲利年增率 >= 15%
    c4_state = ('pass' if float(eg) >= 15 else 'fail') if eg is not None else 'na'
    c4_val = f"年增 {round(float(eg), 1)}%" if eg is not None else '待補'

    # 5. 毛利率 > 15%
    c5_state = ('pass' if float(gm) > 15 else 'fail') if gm is not None else 'na'
    c5_val = f"{round(float(gm), 2)}%" if gm is not None else '待補'

    # 6. 負債比 < 50%
    c6_state = ('pass' if float(debt) < 50 else 'fail') if debt is not None else 'na'
    c6_val = f"{round(float(debt), 1)}%" if debt is not None else '待補'

    # 7. 自由現金流 > 0
    c7_state = ('pass' if float(fcf) > 0 else 'fail') if fcf is not None else 'na'
    c7_val = f"每股 {fcf}" if fcf is not None else '待補'

    # 9. 股本小 (<= 50 億元)
    c9_state = ('pass' if cap_b <= 50 else 'fail') if cap_b is not None else 'na'
    c9_val = f"{cap_b} 億元" if cap_b is not None else '待補'

    # 10. 大股東持股 >= 20% (TDCC 千張大戶代理)
    c10_state = ('pass' if float(over1000) >= 20 else 'fail') if over1000 is not None else 'na'
    c10_val = f"千張大戶 {round(float(over1000), 1)}%" if over1000 is not None else '待補'

    # 13. 股價相對強度高 (站上 60 週線或 20MA 且正乖離)
    if bias_w60 is not None:
        c13_state = 'pass' if float(bias_w60) > 0 else 'fail'
        c13_val = f"60週線乖離 {round(float(bias_w60), 1)}%"
    elif dist_m20 is not None:
        c13_state = 'pass' if float(dist_m20) > 0 else 'fail'
        c13_val = f"20MA乖離 {round(float(dist_m20), 1)}%"
    else:
        c13_state = 'na'
        c13_val = '待補'

    # 14. 公司具競爭優勢 (毛利率 >= 30% 且 營益率 >= 15%)
    if gm is not None and opm is not None:
        c14_state = 'pass' if (float(gm) >= 30 and float(opm) >= 15) else 'fail'
        c14_val = f"毛利{round(float(gm),1)}% / 營益{round(float(opm),1)}%"
    else:
        c14_state = 'na'
        c14_val = '待補'

    items = [
        {'no': 1, 'title': '本益成長比 (PEG)', 'std': '< 0.66倍 (<0.5更好)', 'state': c1_state, 'value': c1_val},
        {'no': 2, 'title': '本益比 (PE)', 'std': '< 15倍', 'state': c2_state, 'value': c2_val},
        {'no': 3, 'title': '股東權益報酬率 (ROE)', 'std': '> 15% (理想連3年增)', 'state': c3_state, 'value': c3_val},
        {'no': 4, 'title': '獲利 / EPS 年增率', 'std': '年增 ≥ 15%', 'state': c4_state, 'value': c4_val},
        {'no': 5, 'title': '毛利率', 'std': '> 15%', 'state': c5_state, 'value': c5_val},
        {'no': 6, 'title': '負債比', 'std': '< 50%', 'state': c6_state, 'value': c6_val},
        {'no': 7, 'title': '自由現金流量', 'std': '> 0', 'state': c7_state, 'value': c7_val},
        {'no': 8, 'title': '總市值不能太高', 'std': '小型/中型成長股', 'state': c9_state, 'value': c9_val + ' (以股本代理)' if cap_b else '待補'},
        {'no': 9, 'title': '股本小', 'std': '≤ 50 億元', 'state': c9_state, 'value': c9_val},
        {'no': 10, 'title': '大股東持股比率', 'std': '≥ 20% (千張大戶代理)', 'state': c10_state, 'value': c10_val},
        {'no': 11, 'title': '融資比率', 'std': '< 5%', 'state': 'na', 'value': '待補(融資餘額)'},
        {'no': 12, 'title': '經營階層樂觀', 'std': '法說/展望偏多', 'state': 'na', 'value': '質化評估'},
        {'no': 13, 'title': '股價相對強度高', 'std': '站上 60 週線 / 強勢', 'state': c13_state, 'value': c13_val},
        {'no': 14, 'title': '公司具競爭優勢', 'std': '毛利≥30% & 營益≥15%', 'state': c14_state, 'value': c14_val},
    ]
    checked = [x for x in items if x['state'] != 'na']
    passed = sum(1 for x in checked if x['state'] == 'pass')
    ratio = round((passed / len(checked)) * 100, 1) if checked else 0.0
    grade = '強勢成長' if (checked and ratio >= 75) else ('觀察' if (checked and ratio >= 55) else '一般')
    return {
        'peg': peg,
        'passed': passed,
        'checked': len(checked),
        'ratio': ratio,
        'grade': grade,
        'items': items,
    }

def calculate_emily_10_checks(stock_dict):
    """
    艾蜜莉定存股 — 評估企業體質 10 大條件檢核（對應書中表 2）
    註：部分需多年度 MOPS 明細的欄位（如營收灌水率、股本膨脹率、質押比）於無資料時標記為 'na'（待補資料），
    不誤判為不合格。
    """
    fin = stock_dict.get('financials') or {}
    val = stock_dict.get('valuation') or {}
    chips = stock_dict.get('chips') or {}
    ind = stock_dict.get('industryFilter') or {}
    fv = stock_dict.get('fiveValue') or {}
    divs = stock_dict.get('dividends') or []

    eps = val.get('eps')
    ni_trend = fv.get('netIncomeTrend') or []
    # 1. 是否年年賺錢 (EPS > 0 且近年度淨利皆 > 0)
    if ni_trend:
        c1_pass = all((x.get('netIncomeBillion') or 0) > 0 for x in ni_trend) and ((eps or 0) > 0 if eps is not None else True)
        c1_val = f"近{len(ni_trend)}年皆獲利" if c1_pass else f"近{len(ni_trend)}年有虧損"
        c1_state = 'pass' if c1_pass else 'fail'
    elif eps is not None:
        c1_state = 'pass' if eps > 0 else 'fail'
        c1_val = f"EPS {eps}"
    else:
        c1_state = 'na'
        c1_val = '待補資料'

    # 2. 是否是燒錢產業 (非4大慘業; 盈餘再投資比率待補)
    excl_reason = str(ind.get('reason') or '')
    is_four_bad = '四大慘業' in excl_reason
    c2_state = 'fail' if is_four_bad else 'pass'
    c2_val = excl_reason if is_four_bad else '非4大慘業'

    # 3. 是否體質幼弱 (上市>=7年, 股本>50億, 每股淨值>15元)
    listed = str(stock_dict.get('listedDate') or '').strip()
    listed_years = None
    if len(listed) >= 4 and listed[:4].isdigit():
        yr_num = int(listed[:4])
        if yr_num > 1900:
            listed_years = datetime.date.today().year - yr_num
    cap = stock_dict.get('capital')
    cap_b = round(float(cap) / 1e8, 1) if cap else None
    bvps = fin.get('bvps')

    checks_3 = []
    if listed_years is not None:
        checks_3.append(listed_years >= 7)
    if cap_b is not None:
        checks_3.append(cap_b > 50)
    if bvps is not None:
        checks_3.append(float(bvps) > 15)
    c3_state = ('pass' if all(checks_3) else 'fail') if checks_3 else 'na'
    parts_3 = []
    if listed_years is not None:
        parts_3.append(f"上市{listed_years}年")
    if cap_b is not None:
        parts_3.append(f"股本{cap_b}億")
    if bvps is not None:
        parts_3.append(f"淨值{bvps}元")
    c3_val = ' / '.join(parts_3) if parts_3 else '待補資料'

    # 4. 是否靠副業賺錢 (本業收入比率 > 80%)
    core = fin.get('coreRatio')
    if core is not None:
        c4_state = 'pass' if float(core) > 80 else 'fail'
        c4_val = f"本業比 {round(float(core), 1)}%"
    else:
        c4_state = 'na'
        c4_val = '待補資料'

    # 5. 是否業外虧損 (業外損失比率 < 20% -> nonOpRatio >= -20% 且 coreRatio <= 120%)
    non_op_r = fin.get('nonOpRatio')
    if non_op_r is not None:
        c5_state = 'pass' if float(non_op_r) >= -20 else 'fail'
        c5_val = f"業外比 {round(float(non_op_r), 1)}%"
    elif core is not None:
        c5_state = 'pass' if float(core) <= 120 else 'fail'
        c5_val = f"業外比 {round(100 - float(core), 1)}%"
    else:
        c5_state = 'na'
        c5_val = '待補資料'

    # 6. 是否營收灌水 (需應收帳款+存貨明細，目前標記待補)
    c6_state = 'na'
    c6_val = '待補(應收/存貨)'

    # 7. 是否現金斷水流 (營業現金流>0、自由現金流>0、穩定配息)
    ocf = fin.get('ocfPerShare')
    fcf = fin.get('fcfPerShare')
    div_yrs = sum(1 for d in divs if (d.get('cash') or 0) > 0)
    c7_parts = []
    c7_bools = []
    if ocf is not None:
        c7_bools.append(float(ocf) > 0)
        c7_parts.append(f"營現{ocf}")
    if fcf is not None:
        c7_bools.append(float(fcf) > 0)
        c7_parts.append(f"自由現{fcf}")
    if divs:
        c7_bools.append(div_yrs >= min(3, len(divs)))
        c7_parts.append(f"配息{div_yrs}/{len(divs)}年")
    c7_state = ('pass' if all(c7_bools) else 'fail') if c7_bools else 'na'
    c7_val = ' / '.join(c7_parts) if c7_parts else '待補資料'

    # 8. 是否欠錢壓力大 (負債比<50%、流動比>100%、速動比>100%)
    debt = fin.get('debtRatio')
    curr_r = fin.get('currentRatio')
    quick_r = fin.get('quickRatio')
    c8_parts = []
    c8_bools = []
    if debt is not None:
        c8_bools.append(float(debt) < 50)
        c8_parts.append(f"負債{round(float(debt), 1)}%")
    if curr_r is not None:
        c8_bools.append(float(curr_r) > 100)
        c8_parts.append(f"流動{round(float(curr_r), 0)}%")
    if quick_r is not None:
        c8_bools.append(float(quick_r) > 100)
        c8_parts.append(f"速動{round(float(quick_r), 0)}%")
    c8_state = ('pass' if all(c8_bools) else 'fail') if c8_bools else 'na'
    c8_val = ' / '.join(c8_parts) if c8_parts else '待補資料'

    # 9. 是否印股票換鈔票 (股本膨脹率 < 20%，需多年度股本歷史)
    c9_state = 'na'
    c9_val = '待補(多期股本)'

    # 10. 是否連內行人都退場 (董監+法人持股 > 33%，此處以外資/機構持股作為代理)
    f_pct = chips.get('foreignPct')
    if f_pct is not None:
        c10_state = 'pass' if float(f_pct) > 33 else 'fail'
        c10_val = f"機構/外資 {round(float(f_pct), 1)}% (代理)"
    else:
        c10_state = 'na'
        c10_val = '待補(董監/質押)'

    items = [
        {'no': 1, 'title': '是否年年賺錢', 'std': 'EPS > 0 (近10年≥9年)', 'state': c1_state, 'value': c1_val},
        {'no': 2, 'title': '是否燒錢產業', 'std': '非4大慘業 / 再投資<200%', 'state': c2_state, 'value': c2_val},
        {'no': 3, 'title': '是否體質幼弱', 'std': '上市≥7年 / 股本>50億 / 淨值>15', 'state': c3_state, 'value': c3_val},
        {'no': 4, 'title': '是否靠副業賺錢', 'std': '本業收入比率 > 80%', 'state': c4_state, 'value': c4_val},
        {'no': 5, 'title': '是否業外虧損', 'std': '業外損失比率 < 20%', 'state': c5_state, 'value': c5_val},
        {'no': 6, 'title': '是否營收灌水', 'std': '營收灌水比率 < 30%', 'state': c6_state, 'value': c6_val},
        {'no': 7, 'title': '是否現金斷水流', 'std': '營現/自由現>0 / 穩定配息', 'state': c7_state, 'value': c7_val},
        {'no': 8, 'title': '是否欠錢壓力大', 'std': '負債<50% / 流動&速動>100%', 'state': c8_state, 'value': c8_val},
        {'no': 9, 'title': '是否印股票換鈔票', 'std': '股本膨脹比率 < 20%', 'state': c9_state, 'value': c9_val},
        {'no': 10, 'title': '內行人持股信心', 'std': '董監+法人>33% / 質押<33%', 'state': c10_state, 'value': c10_val},
    ]
    checked = [x for x in items if x['state'] != 'na']
    passed = sum(1 for x in checked if x['state'] == 'pass')
    return {
        'passed': passed,
        'checked': len(checked),
        'ratio': round((passed / len(checked)) * 100, 1) if checked else 0.0,
        'grade': '優良' if (checked and passed >= len(checked) - 1) else ('正常' if (checked and passed >= len(checked) - 2) else '注意'),
        'items': items,
    }

def calculate_five_value_filters(ticker, info, pe=None, eps=None, div_yield=None, core_ratio=None, dividends=None, monthly_rev=None, sector='', industry=''):
    """
    價值五條件篩選：
    1. 近 2~3 年年度本期淨利 (Net Income) 持續增加（yfinance 年報實際數）
    2. 殖利率 >= 3%
    3. 盈餘配發率 >= 30%
    4. 具經常性收入/穩定現金流體質（電信/軟體/公用環保/超商/金融租賃 或 本業佔比>=70% + 近3年穩定配息 + 月營收波動低）
    5. 本益比 <= 15 倍（<= 10 倍標記為超便宜）
    """
    net_income_trend = []
    cond1_years = 0
    cond1_pass = False
    try:
        fin = ticker.financials if ticker is not None else None
        if fin is not None and not fin.empty and 'Net Income' in fin.index:
            cols = sorted(fin.columns, reverse=True)
            for col in cols[:4]:
                ni = parse_float(fin.loc['Net Income', col])
                if pd.notna(ni):
                    yr = int(col.year) if hasattr(col, 'year') else str(col)[:4]
                    net_income_trend.append({'year': yr, 'netIncomeBillion': round(float(ni) / 1e8, 2)})
            if len(net_income_trend) >= 3:
                n0, n1, n2 = net_income_trend[0]['netIncomeBillion'], net_income_trend[1]['netIncomeBillion'], net_income_trend[2]['netIncomeBillion']
                if n0 > n1 > n2 > 0:
                    cond1_pass = True
                    cond1_years = 3
                elif n0 > n1 > 0:
                    cond1_pass = True
                    cond1_years = 2
            elif len(net_income_trend) == 2:
                n0, n1 = net_income_trend[0]['netIncomeBillion'], net_income_trend[1]['netIncomeBillion']
                if n0 > n1 > 0:
                    cond1_pass = True
                    cond1_years = 2
    except Exception:
        pass

    # 條件 2：殖利率 >= 3%
    dy_pct = None
    if div_yield is not None and not pd.isna(div_yield):
        dy_pct = float(div_yield)
        if 0 < dy_pct < 0.2:  # 容錯小數格式
            dy_pct = dy_pct * 100.0
    cond2_pass = (dy_pct is not None and dy_pct >= 3.0)

    # 條件 3：配發率 >= 30%
    payout_pct = None
    if info and info.get('payoutRatio') is not None:
        pr = parse_float(info.get('payoutRatio'))
        if pd.notna(pr) and pr > 0:
            payout_pct = round(float(pr) * 100.0 if pr <= 5 else float(pr), 2)
    if payout_pct is None and dividends and eps and not pd.isna(eps) and float(eps) > 0:
        latest_cash = parse_float(dividends[0].get('cash'))
        if pd.notna(latest_cash) and latest_cash > 0:
            payout_pct = round((float(latest_cash) / float(eps)) * 100.0, 2)
    cond3_pass = (payout_pct is not None and payout_pct >= 30.0)

    # 條件 4：經常性收入代理指標
    recurring_industries = [
        'telecom', 'waste management', 'utilities', 'grocery', 'software',
        'it services', 'banks', 'insurance', 'credit services', 'financial conglomerates',
        'security & protection', 'specialty retail', 'food distribution'
    ]
    ind_l = f"{sector} {industry}".lower()
    is_recurring_industry = any(k in ind_l for k in recurring_industries)

    div_years = sum(1 for d in (dividends or []) if (parse_float(d.get('cash'), 0.0) or 0.0) > 0)
    rev_cv = None
    if monthly_rev and isinstance(monthly_rev, dict):
        ms = [float(x['revBillion']) for x in (monthly_rev.get('months') or []) if x.get('revBillion')]
        if len(ms) >= 6 and np.mean(ms) > 0:
            rev_cv = float(np.std(ms) / np.mean(ms))

    core_ok = (core_ratio is not None and not pd.isna(core_ratio) and float(core_ratio) >= 70.0)
    stable_rev = (rev_cv is not None and rev_cv <= 0.18)
    cond4_pass = is_recurring_industry or (core_ok and div_years >= 3 and (stable_rev or rev_cv is None))

    if is_recurring_industry:
        recurring_note = '訂閱/特許/金融等穩定型產業'
    elif cond4_pass:
        recurring_note = f'本業佔比{round(float(core_ratio), 1)}%且連配息{div_years}年'
    else:
        recurring_note = '未符合穩定經常性收入特徵'

    # 條件 5：PE <= 15（<= 10 為超便宜）
    pe_val = float(pe) if (pe is not None and not pd.isna(pe) and float(pe) > 0) else None
    cond5_under15 = (pe_val is not None and pe_val <= 15.0)
    cond5_under10 = (pe_val is not None and pe_val <= 10.0)

    passed_count = sum([int(cond1_pass), int(cond2_pass), int(cond3_pass), int(cond4_pass), int(cond5_under15)])
    return {
        'passedCount': passed_count,
        'allPass': passed_count == 5,
        'cond1ProfitUp': bool(cond1_pass),
        'cond1Years': cond1_years,
        'netIncomeTrend': net_income_trend[:3],
        'cond2Yield3': bool(cond2_pass),
        'dividendYieldPct': round(dy_pct, 2) if dy_pct is not None else None,
        'cond3Payout30': bool(cond3_pass),
        'payoutRatioPct': payout_pct,
        'cond4Recurring': bool(cond4_pass),
        'recurringNote': recurring_note,
        'cond5Pe15': bool(cond5_under15),
        'cond5Pe10': bool(cond5_under10),
        'pe': round(pe_val, 2) if pe_val is not None else None,
    }

def calculate_base_breakout_pattern(df_p, box_days=120, recent_days=5, max_amplitude_pct=45.0):
    """
    偵測『癌爸選股：低檔盤整 → 試盤小出量 → 爆量起漲突破』型態：
    1. 箱型築底（藍圈）：過去 box_days 日（不含最近 recent_days 日）價格震幅 <= max_amplitude_pct%
    2. 試盤出量（前幾次黃圈）：箱型期間內曾出現成交量 >= 2.0 倍 20日均量 的測試量峰
    3. 爆量發動（第三次黃圈）：近 5 日內出現成交量 >= 2.5 倍 20日均量（或今日 >= 2.0 倍）且收盤突破箱型高點（避免追高 > +25%）
    """
    empty = {
        'status': 'normal',
        'statusLabel': '未符合型態',
        'isBoxTight': False,
        'isBreakout': False,
        'boxHigh': None,
        'boxLow': None,
        'boxAmplitudePct': None,
        'position1yPct': None,
        'trialVolCount': 0,
        'lastTrialDates': [],
        'recentVolRatio': None,
        'recent5VolRatio': None,
        'breakoutPct': None,
        'maxVolRatio5d': None,
    }
    if df_p is None or df_p.empty or len(df_p) < 80:
        return empty
    try:
        df = df_p.copy()
        for col in ['Close', 'High', 'Low', 'Volume']:
            if col in df.columns:
                df[col] = pd.to_numeric(df[col], errors='coerce')
        df = df.dropna(subset=['Close', 'Volume'])
        if len(df) < 80:
            return empty

        closes = df['Close']
        vols = df['Volume']
        vol_ma20 = vols.rolling(20).mean()

        curr_close = float(closes.iloc[-1])
        curr_vol = float(vols.iloc[-1])
        vma20_now = float(vol_ma20.iloc[-1]) if pd.notna(vol_ma20.iloc[-1]) else 0.0
        vma5_now = float(vols.tail(5).mean())

        recent_vol_ratio = (curr_vol / vma20_now) if vma20_now > 0 else 1.0
        recent5_vol_ratio = (vma5_now / vma20_now) if vma20_now > 0 else 1.0

        # 近 1 年位置 (0% = 最低, 100% = 最高)
        yr_slice = closes.tail(250)
        yr_low, yr_high = float(yr_slice.min()), float(yr_slice.max())
        pos_1y = ((curr_close - yr_low) / (yr_high - yr_low) * 100.0) if yr_high > yr_low else 50.0

        # 箱型區間（排除最近 recent_days 日，避免突破本身撐大箱型）
        actual_box_len = min(box_days, len(df) - recent_days - 20)
        if actual_box_len < 40:
            return empty
        box_start = len(df) - recent_days - actual_box_len
        box_end = len(df) - recent_days
        box_df = df.iloc[box_start:box_end]
        box_high = float(box_df['Close'].max())
        box_low = float(box_df['Close'].min())
        box_amp = ((box_high - box_low) / box_low * 100.0) if box_low > 0 else 999.0
        is_box_tight = box_amp <= max_amplitude_pct

        # 偵測箱型期間內的「試盤小出量」事件（連續出量日合併計算為 1 次事件）
        trial_dates = []
        last_spike_idx = -999
        for i in range(box_start, box_end):
            vi = float(vols.iloc[i])
            ma_i = float(vol_ma20.iloc[i]) if pd.notna(vol_ma20.iloc[i]) else 0.0
            if ma_i > 0 and vi >= ma_i * 2.0:
                if i - last_spike_idx >= 5:
                    dt = df.index[i]
                    trial_dates.append(dt.strftime('%m/%d') if hasattr(dt, 'strftime') else str(dt)[5:10])
                last_spike_idx = i

        # 近 5 日最大爆量倍數
        max_vr_5d = 0.0
        for i in range(len(df) - recent_days, len(df)):
            ma_i = float(vol_ma20.iloc[i]) if pd.notna(vol_ma20.iloc[i]) else 0.0
            if ma_i > 0:
                max_vr_5d = max(max_vr_5d, float(vols.iloc[i]) / ma_i)

        breakout_pct = ((curr_close / box_high) - 1.0) * 100.0 if box_high > 0 else 0.0
        is_fresh_breakout = is_box_tight and (curr_close > box_high) and (breakout_pct <= 25.0) and (max_vr_5d >= 2.0 or recent_vol_ratio >= 1.8)
        is_trial_phase = is_box_tight and (curr_close <= box_high * 1.02) and (len(trial_dates) >= 1) and (pos_1y <= 65.0)
        is_consolidating = is_box_tight and (pos_1y <= 55.0)

        if is_fresh_breakout:
            status = 'breakout'
            status_label = '🚀 低檔爆量起漲'
        elif is_trial_phase:
            status = 'trial_vol'
            status_label = f'👀 築底試盤 ({len(trial_dates)}次出量)'
        elif is_consolidating:
            status = 'consolidating'
            status_label = '⏳ 低檔箱型盤整'
        else:
            status = 'normal'
            status_label = '未符合型態'

        return {
            'status': status,
            'statusLabel': status_label,
            'isBoxTight': bool(is_box_tight),
            'isBreakout': bool(is_fresh_breakout),
            'boxHigh': round(box_high, 2),
            'boxLow': round(box_low, 2),
            'boxAmplitudePct': round(box_amp, 2),
            'position1yPct': round(pos_1y, 1),
            'trialVolCount': int(len(trial_dates)),
            'lastTrialDates': trial_dates[-3:],
            'recentVolRatio': round(recent_vol_ratio, 2),
            'recent5VolRatio': round(recent5_vol_ratio, 2),
            'breakoutPct': round(breakout_pct, 2),
            'maxVolRatio5d': round(max_vr_5d, 2),
        }
    except Exception:
        return empty

def calculate_min_pe_5y(ticker, history_data, symbol):
    """計算近 5 年最低本益比"""
    try:
        fin = ticker.financials
        if fin.empty or 'Basic EPS' not in fin.index:
            return np.nan

        eps_series = pd.to_numeric(fin.loc['Basic EPS'], errors='coerce').dropna()
        if eps_series.empty:
            return np.nan

        df_p = history_data[symbol] if (not history_data.empty and symbol in history_data) else pd.DataFrame()
        if df_p.empty:
            return np.nan

        df_p.index = pd.to_datetime(df_p.index)
        min_pes = []

        for date, eps in eps_series.items():
            year = date.year
            mask = df_p.index.year == year
            year_prices = df_p.loc[mask]

            if not year_prices.empty and eps > 0:
                min_price = year_prices['Close'].min()
                min_pe = min_price / eps
                min_pes.append(min_pe)

        if min_pes:
            return min(min_pes)
        return np.nan
    except Exception:
        return np.nan

def calculate_volume_analysis(df_p):
    """低檔盤整後成交量突破訊號"""
    result = {
        'vol_ma5': np.nan,
        'vol_ma20': np.nan,
        'vol_ratio': np.nan,
        'vol_breakout': False,
        'low_consolidation': False,
        'vol_signal': '-'
    }

    if df_p is None or df_p.empty or len(df_p) < 20:
        return result

    try:
        volumes = pd.to_numeric(df_p['Volume'], errors='coerce').dropna()
        closes = pd.to_numeric(df_p['Close'], errors='coerce').dropna()

        if len(volumes) < 20 or len(closes) < 20:
            return result

        vol_ma5 = volumes.tail(5).mean()
        vol_ma20 = volumes.tail(20).mean()
        current_vol = volumes.iloc[-1]

        if current_vol == 0:
            return result

        result['vol_ma5'] = vol_ma5
        result['vol_ma20'] = vol_ma20

        if vol_ma20 > 0:
            result['vol_ratio'] = current_vol / vol_ma20

        if vol_ma20 > 0 and current_vol > vol_ma20 * 2:
            result['vol_breakout'] = True

        current_close = closes.iloc[-1]

        # 策略 A: 底部起漲
        is_bottom_breakout = False
        if len(closes) >= 125:
            past_period = closes.iloc[-125:-5]
            if not past_period.empty:
                box_high = past_period.max()
                box_low = past_period.min()
                if box_low > 0:
                    box_amplitude = (box_high - box_low) / box_low
                    is_consolidated = box_amplitude < 0.45
                    is_breakout = current_close > box_high
                    is_fresh_breakout = current_close <= box_high * 1.15
                    if is_consolidated and is_breakout and is_fresh_breakout and result['vol_breakout']:
                        is_bottom_breakout = True

        # 策略 B: 低檔佈局
        low_20d = closes.tail(20).min()
        high_20d = closes.tail(20).max()
        price_near_low = (current_close - low_20d) / low_20d < 0.05 if low_20d > 0 else False
        price_in_lower_half = (current_close - low_20d) < (high_20d - low_20d) * 0.4 if high_20d > low_20d else False
        vol_contraction = vol_ma5 < vol_ma20 * 0.8

        if (price_near_low or price_in_lower_half) and vol_contraction:
            result['low_consolidation'] = True

        if is_bottom_breakout:
            result['vol_signal'] = '★底部起漲'
        elif result['low_consolidation'] and result['vol_breakout']:
            result['vol_signal'] = '★低檔量增'
        elif result['vol_breakout']:
            result['vol_signal'] = '量能放大'
        elif result['low_consolidation']:
            result['vol_signal'] = '低檔盤整'
        elif result['vol_ratio'] and result['vol_ratio'] > 1.5:
            result['vol_signal'] = '量能增加'
        elif result['vol_ratio'] and result['vol_ratio'] < 0.5:
            result['vol_signal'] = '量能萎縮'
        else:
            result['vol_signal'] = '正常'
    except Exception:
        pass

    return result

def check_five_trading_rules(df_p, info):
    """五大交易紀律守則"""
    result = {
        '漲破7沒鎖漲停': False,
        '低開3站不回紅': False,
        '連漲3天': False,
        '高檔爆量': False,
        '換手率小於5': False,
        '換手率': np.nan,
        '五大守則建議': '-'
    }
    try:
        if df_p is None or df_p.empty or len(df_p) < 4:
            return result

        today = df_p.iloc[-1]
        yest = df_p.iloc[-2]
        c0 = pd.to_numeric(today['Close'], errors='coerce')
        h0 = pd.to_numeric(today['High'], errors='coerce')
        o0 = pd.to_numeric(today['Open'], errors='coerce')
        v0 = pd.to_numeric(today['Volume'], errors='coerce')
        c1 = pd.to_numeric(yest['Close'], errors='coerce')

        if pd.isna(c0) or pd.isna(c1) or c1 == 0:
            return result

        # 1. 漲破 7% 沒鎖漲停
        high_pct = (h0 - c1) / c1
        close_pct = (c0 - c1) / c1
        if high_pct >= 0.07 and close_pct < 0.095:
            result['漲破7沒鎖漲停'] = True

        # 2. 低開 3% 站不回紅
        open_pct = (o0 - c1) / c1
        if open_pct <= -0.03 and close_pct <= 0:
            result['低開3站不回紅'] = True

        # 3. 連漲 3 天
        c2 = pd.to_numeric(df_p['Close'].iloc[-3], errors='coerce')
        c3 = pd.to_numeric(df_p['Close'].iloc[-4], errors='coerce')
        if pd.notna(c2) and pd.notna(c3):
            if c0 > c1 and c1 > c2 and c2 > c3:
                result['連漲3天'] = True

        # 4. 高檔爆量
        if len(df_p) >= 20:
            vol_ma20 = pd.to_numeric(df_p['Volume'].tail(20), errors='coerce').mean()
            high_60 = pd.to_numeric(df_p['High'].tail(60), errors='coerce').max() if len(df_p) >= 60 else pd.to_numeric(df_p['High'], errors='coerce').max()
            is_high_price = (c0 >= high_60 * 0.90) if pd.notna(high_60) and high_60 > 0 else False
            is_high_vol = (v0 >= vol_ma20 * 2) if pd.notna(vol_ma20) and vol_ma20 > 0 else False
            if is_high_price and is_high_vol:
                result['高檔爆量'] = True

        # 5. 換手率
        shares_out = info.get('sharesOutstanding')
        if shares_out and shares_out > 0:
            turnover = (v0 / shares_out) * 100
            result['換手率'] = turnover
            if turnover < 5.0:
                result['換手率小於5'] = True

        suggestions = []
        if result['換手率小於5']:
            suggestions.append('跳過(換手<5%)')
        if result['漲破7沒鎖漲停']:
            suggestions.append('走(曾漲7%沒鎖)')
        if result['低開3站不回紅']:
            suggestions.append('走(低開不回紅)')
        if result['高檔爆量']:
            suggestions.append('走(高檔爆量)')
        if result['連漲3天']:
            suggestions.append('賣一半(連漲3日)')

        if suggestions:
            result['五大守則建議'] = ' | '.join(suggestions)
    except Exception:
        pass
    return result

# -------------------------------------------------------------
# 4. 主力籌碼與價量時機評分
# -------------------------------------------------------------

def evaluate_smart_money_signals(df_p, tdcc_row=None):
    """結合 TDCC 主力籌碼與均線糾結共振"""
    if df_p is None or len(df_p) < 40:
        return {
            '現價': np.nan, '主力評分': 50, '主力特徵': '資料不足',
            '時機建議': '觀望等待', '量能倍數': 1.0, '均線糾結度(%)': 0.0,
            '20日乖離率(%)': 0.0, '千張大戶比例(%)': 0.0, '400張大戶比例(%)': 0.0,
            '100張以下散戶比例(%)': 0.0, 'KD_K': 50.0, 'KD_D': 50.0
        }

    curr_p = float(df_p['Close'].iloc[-1])
    ma5 = float(df_p['MA5'].iloc[-1])
    ma20 = float(df_p['MA20'].iloc[-1])
    ma60 = float(df_p['MA60'].iloc[-1]) if 'MA60' in df_p.columns else ma20
    curr_vol = float(df_p['Volume'].iloc[-1])
    vol_ma20 = float(df_p['Vol_MA20'].iloc[-1]) if 'Vol_MA20' in df_p.columns else curr_vol
    kd_k = float(df_p['KD_K'].iloc[-1]) if 'KD_K' in df_p.columns else 50.0
    kd_d = float(df_p['KD_D'].iloc[-1]) if 'KD_D' in df_p.columns else 50.0
    bias_20 = float(df_p['Bias_20'].iloc[-1]) if 'Bias_20' in df_p.columns else 0.0

    ma_min = min(ma5, ma20, ma60)
    ma_band = ((max(ma5, ma20, ma60) - ma_min) / ma_min * 100) if ma_min > 0 else 10.0
    is_ma_entangled = ma_band < 4.5

    vol_ratio = (curr_vol / vol_ma20) if vol_ma20 > 0 else 1.0
    is_volume_breakout = vol_ratio >= 1.6 and curr_p > ma20 and curr_p >= df_p['Close'].iloc[-2]
    is_volume_dryup = vol_ratio <= 0.65 and abs(bias_20) < 3.0

    pct_over_1000 = tdcc_row['千張大戶比例(%)'] if (tdcc_row is not None and not tdcc_row.empty) else 0.0
    pct_over_400 = tdcc_row['400張大戶比例(%)'] if (tdcc_row is not None and not tdcc_row.empty) else 0.0
    pct_under_100 = tdcc_row['100張以下散戶比例(%)'] if (tdcc_row is not None and not tdcc_row.empty) else 0.0

    smart_score = 50
    if pct_over_1000 >= 60:
        smart_score += 20
    elif pct_over_1000 >= 45:
        smart_score += 12
    elif pct_over_1000 < 30:
        smart_score -= 10

    if pct_over_400 >= 70:
        smart_score += 10
    elif pct_over_400 >= 55:
        smart_score += 5

    if pct_under_100 < 25:
        smart_score += 10
    elif pct_under_100 > 45:
        smart_score -= 10

    if is_volume_breakout:
        smart_score += 15
    elif is_volume_dryup and is_ma_entangled:
        smart_score += 10

    if curr_p > ma20 and ma20 >= ma60:
        smart_score += 5
    if kd_k < 35 and kd_k > kd_d:
        smart_score += 5

    smart_score = min(100, max(0, smart_score))

    smart_signals = []
    if is_volume_breakout and (pct_over_1000 >= 45 or pct_over_400 >= 60):
        smart_signals.append("主力帶量突破")
    elif is_volume_dryup and is_ma_entangled:
        smart_signals.append("籌碼沉澱窒息量")

    if pct_over_1000 >= 60:
        smart_signals.append("千張大戶重倉(>60%)")
    if pct_under_100 < 25:
        smart_signals.append("散戶離場集中")

    smart_summary = "、".join(smart_signals) if smart_signals else "籌碼常態"

    decision = "觀望等待"
    if smart_score >= 75 and curr_p > ma20 and kd_k > kd_d and bias_20 < 8:
        decision = "★主力強勢買進"
    elif smart_score >= 65 and (is_volume_dryup or (curr_p >= ma20 and bias_20 < 4)):
        decision = "逢低分批佈局"
    elif bias_20 > 15 or (curr_p < ma20 and curr_p < ma60 and vol_ratio > 1.8):
        decision = "高檔停利/破線減碼"

    return {
        '現價': round(curr_p, 2),
        '主力評分': smart_score,
        '主力特徵': smart_summary,
        '時機建議': decision,
        '量能倍數': round(vol_ratio, 2),
        '均線糾結度(%)': round(ma_band, 2),
        '20日乖離率(%)': round(bias_20, 2),
        '千張大戶比例(%)': pct_over_1000,
        '400張大戶比例(%)': pct_over_400,
        '100張以下散戶比例(%)': pct_under_100,
        'KD_K': round(kd_k, 1),
        'KD_D': round(kd_d, 1)
    }

# -------------------------------------------------------------
# 5. 技術時機點判定 (從 Backtest.py 整合)
# -------------------------------------------------------------

def evaluate_timing_signals(df_p, shares_out=None):
    res = {
        '收盤價': np.nan,
        '漲跌幅(%)': np.nan,
        '20MA': np.nan,
        '20日均量': np.nan,
        '量能倍數': np.nan,
        '換手率(%)': np.nan,
        '流動性狀態': '充足',
        '技術時機訊號': '盤整觀望',
        '時機類型': '觀望'
    }

    if df_p is None or df_p.empty or len(df_p) < 25:
        return res

    closes = pd.to_numeric(df_p['Close'], errors='coerce').dropna()
    volumes = pd.to_numeric(df_p['Volume'], errors='coerce').dropna()
    highs = pd.to_numeric(df_p['High'], errors='coerce').dropna()
    lows = pd.to_numeric(df_p['Low'], errors='coerce').dropna()
    opens = pd.to_numeric(df_p['Open'], errors='coerce').dropna()

    if len(closes) < 25 or len(volumes) < 25:
        return res

    c0 = closes.iloc[-1]
    c1 = closes.iloc[-2]
    o0 = opens.iloc[-1]
    h0 = highs.iloc[-1]
    v0 = volumes.iloc[-1]

    ma20_series = closes.rolling(20).mean()
    ma20 = ma20_series.iloc[-1]
    ma20_prev = ma20_series.iloc[-2]
    vol_ma20 = volumes.tail(20).mean()

    res['收盤價'] = round(c0, 2)
    res['漲跌幅(%)'] = round(((c0 - c1) / c1) * 100, 2) if c1 > 0 else 0.0
    res['20MA'] = round(ma20, 2)
    res['20日均量'] = vol_ma20
    vol_ratio = (v0 / vol_ma20) if vol_ma20 > 0 else 1.0
    res['量能倍數'] = round(vol_ratio, 2)

    if shares_out and shares_out > 0:
        turnover = (v0 / shares_out) * 100
        res['換手率(%)'] = round(turnover, 2)
        if turnover > 15.0:
            res['流動性狀態'] = '過熱(換手>15%)'
        elif (vol_ma20 / 1000) < 300:
            res['流動性狀態'] = '偏低(日均<300張)'
    else:
        if (vol_ma20 / 1000) < 300:
            res['流動性狀態'] = '偏低(日均<300張)'

    high_20 = highs.iloc[-21:-1].max() if len(highs) >= 21 else highs.max()
    high_60 = highs.iloc[-61:-1].max() if len(highs) >= 61 else high_20

    is_ma20_up = ma20 >= ma20_prev
    is_above_ma20 = c0 >= ma20
    cross_above_ma20 = (c1 < ma20_prev) and (c0 >= ma20)
    is_breakout_20 = (c0 > high_20) and (c0 > o0) and (vol_ratio >= 1.25)

    cross_below_ma20 = (c1 >= ma20_prev) and (c0 < ma20)
    is_near_high_60 = (c0 >= high_60 * 0.95)
    is_exhaustion_vol = (vol_ratio >= 2.0) and ((c0 < o0) or ((h0 - c0) > (c0 - lows.iloc[-1])))

    if is_breakout_20:
        res['技術時機訊號'] = '帶量突破前高'
        res['時機類型'] = '買進'
    elif cross_above_ma20 and is_ma20_up and vol_ratio >= 1.0:
        res['技術時機訊號'] = '月線轉強黃金買點'
        res['時機類型'] = '買進'
    elif is_near_high_60 and is_exhaustion_vol:
        res['技術時機訊號'] = '高檔出貨爆量警戒'
        res['時機類型'] = '警戒/減碼'
    elif cross_below_ma20:
        res['技術時機訊號'] = '跌破月線出場'
        res['時機類型'] = '賣出'
    elif is_above_ma20:
        res['技術時機訊號'] = '月線上強勢整理'
        res['時機類型'] = '持有'
    else:
        res['技術時機訊號'] = '月線下弱勢盤整'
        res['時機類型'] = '觀望'

    return res

# -------------------------------------------------------------
# 6. 策略回測引擎 (3 年波段 20MA + 主力籌碼動態回測)
# -------------------------------------------------------------

def run_backtest_for_symbol(df_p, stop_loss_pct=0.08, take_profit_pct=0.35):
    """歷史 3 年波段回測 (20MA 突破與出場機制)"""
    res_summary = {
        '總交易次數': 0, '獲利次數': 0, '勝率(%)': 0.0,
        '累積報酬率(%)': 0.0, '年化報酬率(%)': 0.0,
        '買進持有報酬(%)': 0.0, '盈虧比': 0.0, '最大回撤(MDD %)': 0.0,
        '當前持股狀態': '空手觀望', '當前持股損益(%)': 0.0,
        '持股進場日': '-', '持股進場價': 0.0
    }

    if df_p is None or df_p.empty or len(df_p) < 60:
        return res_summary

    df = df_p.copy()
    for col in ['Close', 'High', 'Low', 'Open', 'Volume']:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors='coerce')
    df = df.dropna(subset=['Close', 'Volume'])

    if len(df) < 60:
        return res_summary

    df['MA20'] = df['Close'].rolling(20).mean()
    df['MA5'] = df['Close'].rolling(5).mean()
    df['Vol_MA20'] = df['Volume'].rolling(20).mean()
    df['High20'] = df['High'].shift(1).rolling(20).max()

    in_position = False
    entry_price = 0.0
    entry_date = None
    trades = []
    equity_curve = [1.0]

    for i in range(25, len(df)):
        curr_date = df.index[i]
        c0 = df['Close'].iloc[i]
        c_prev = df['Close'].iloc[i - 1]
        v0 = df['Volume'].iloc[i]
        ma20 = df['MA20'].iloc[i]
        ma20_prev = df['MA20'].iloc[i - 1]
        ma5 = df['MA5'].iloc[i]
        vol_ma20 = df['Vol_MA20'].iloc[i]
        h20 = df['High20'].iloc[i]

        if not in_position:
            is_breakout = (c0 > h20) and (v0 >= vol_ma20 * 1.2) if pd.notna(h20) else False
            cross_up = (c_prev < ma20_prev) and (c0 > ma20) and (ma20 >= ma20_prev) and (v0 >= vol_ma20 * 1.1)
            if is_breakout or cross_up:
                in_position = True
                entry_price = c0
                entry_date = curr_date
        else:
            gain_pct = (c0 - entry_price) / entry_price
            is_stop_loss = gain_pct <= -stop_loss_pct
            c_prev2 = df['Close'].iloc[i - 1]
            ma20_prev2 = df['MA20'].iloc[i - 1]
            drop_below_ma20 = (c0 < ma20 * 0.975) or ((c0 < ma20) and (c_prev2 < ma20_prev2))
            is_take_profit = (gain_pct >= take_profit_pct) and (c0 < ma5)

            if is_stop_loss or drop_below_ma20 or is_take_profit or (i == len(df) - 1):
                ret = (c0 - entry_price) / entry_price
                reason = '停損' if is_stop_loss else ('目標停利' if is_take_profit else '均線出場')

                if i == len(df) - 1 and not (is_stop_loss or drop_below_ma20 or is_take_profit):
                    res_summary['當前持股狀態'] = '持有中'
                    res_summary['當前持股損益(%)'] = round(gain_pct * 100, 2)
                    res_summary['持股進場日'] = entry_date.strftime('%Y-%m-%d') if hasattr(entry_date, 'strftime') else str(entry_date)[:10]
                    res_summary['持股進場價'] = round(entry_price, 2)
                else:
                    trades.append({'entry_date': entry_date, 'exit_date': curr_date, 'return': ret, 'reason': reason})
                    equity_curve.append(equity_curve[-1] * (1.0 + ret))
                    in_position = False

    bh_return = (df['Close'].iloc[-1] - df['Close'].iloc[25]) / df['Close'].iloc[25]
    res_summary['買進持有報酬(%)'] = round(bh_return * 100, 2)

    if trades:
        res_summary['總交易次數'] = len(trades)
        wins = [t['return'] for t in trades if t['return'] > 0]
        losses = [abs(t['return']) for t in trades if t['return'] < 0]
        res_summary['獲利次數'] = len(wins)
        res_summary['勝率(%)'] = round((len(wins) / len(trades)) * 100, 2)

        cum_ret = equity_curve[-1] - 1.0
        res_summary['累積報酬率(%)'] = round(cum_ret * 100, 2)

        trading_years = max((len(df) - 25) / 250, 0.5)
        cagr = ((1.0 + cum_ret) ** (1.0 / trading_years) - 1.0) if (1.0 + cum_ret) > 0 else -1.0
        res_summary['年化報酬率(%)'] = round(cagr * 100, 2)

        total_gain = sum(wins)
        total_loss = sum(losses)
        res_summary['盈虧比'] = round(total_gain / total_loss, 2) if total_loss > 0 else (99.0 if total_gain > 0 else 0.0)

        eq_series = pd.Series(equity_curve)
        rolling_max = eq_series.cummax()
        drawdown = (eq_series - rolling_max) / rolling_max
        res_summary['最大回撤(MDD %)'] = round(abs(drawdown.min()) * 100, 2)

    return res_summary

def run_smart_money_backtest(df_p):
    """主力籌碼時機點動態回測"""
    if df_p is None or len(df_p) < 60:
        return {'總報酬率(%)': 0.0, '交易次數': 0, '勝率(%)': 0.0, '最大回撤MDD(%)': 0.0}

    capital = 1000000
    pos = 0
    buy_price = 0
    trade_count = 0
    win_count = 0
    equity = [capital]

    for i in range(25, len(df_p)):
        sub = df_p.iloc[:i+1]
        c = float(sub['Close'].iloc[-1])
        ma20 = float(sub['MA20'].iloc[-1])
        ma60 = float(sub['MA60'].iloc[-1]) if 'MA60' in sub.columns else ma20
        v = float(sub['Volume'].iloc[-1])
        v_ma20 = float(sub['Vol_MA20'].iloc[-1]) if 'Vol_MA20' in sub.columns else v
        k = float(sub['KD_K'].iloc[-1]) if 'KD_K' in sub.columns else 50.0
        d = float(sub['KD_D'].iloc[-1]) if 'KD_D' in sub.columns else 50.0
        prev_k = float(sub['KD_K'].iloc[-2]) if 'KD_K' in sub.columns else 50.0
        prev_d = float(sub['KD_D'].iloc[-2]) if 'KD_D' in sub.columns else 50.0

        if pos == 0:
            vol_expansion = (v > v_ma20 * 1.5) if v_ma20 > 0 else False
            price_above_ma = c > ma20 and ma20 >= ma60
            kd_golden = (prev_k <= prev_d) and (k > d) and (k < 65)
            if price_above_ma and (vol_expansion or kd_golden):
                pos = capital / c
                buy_price = c
        elif pos > 0:
            ret = (c - buy_price) / buy_price
            bias = (c - ma20) / ma20 * 100
            stop_loss = (c < ma20 * 0.965) or (ret <= -0.07)
            take_profit = (ret >= 0.18) or (bias >= 15.0)
            if stop_loss or take_profit or (i == len(df_p) - 1):
                capital = pos * c
                pos = 0
                trade_count += 1
                if ret > 0:
                    win_count += 1

        current_val = (pos * c) if pos > 0 else capital
        equity.append(current_val)

    final_cap = (pos * float(df_p['Close'].iloc[-1])) if pos > 0 else capital
    tot_return = (final_cap - 1000000) / 1000000 * 100
    win_rate = (win_count / trade_count * 100) if trade_count > 0 else 0.0

    eq_s = pd.Series(equity)
    cummax = eq_s.cummax()
    dd = (cummax - eq_s) / cummax * 100
    mdd = dd.max() if not dd.empty else 0.0

    return {
        '總報酬率(%)': round(tot_return, 2),
        '交易次數': trade_count,
        '勝率(%)': round(win_rate, 2),
        '最大回撤MDD(%)': round(mdd, 2)
    }

# -------------------------------------------------------------
# 7. 全方位整合執行管線 (Unified Pipeline)
# -------------------------------------------------------------

def main():
    start_time = datetime.datetime.now()
    print("=" * 75)
    print(" 🚀 啟動『Stock_GVI 全方位估值 × TDCC 主力籌碼 × 策略回測 整合引擎』")
    print("=" * 75)

    # 1. 取得股票代號清單
    stock_ids = get_stock_list()
    if not stock_ids:
        print("[錯誤] 未能取得標的清單，程式終止。")
        return

    ref_df = load_reference_data()

    # 2. 一次性下載 TDCC 集保籌碼、MOPS 公司基本資料與每月營收
    tdcc_df = fetch_tdcc_shareholder_distribution()
    project_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    tdcc_hist_map = update_and_load_tdcc_history(tdcc_df, os.path.join(project_root, 'Data'), stock_ids=stock_ids)
    mops_info_map = fetch_mops_company_info()
    mops_rev_df, cum_yoy_map = fetch_mops_monthly_revenue()
    monthly_rev_map = update_and_load_monthly_revenue(mops_rev_df, cum_yoy_map, os.path.join(project_root, 'Data'), stock_ids=stock_ids)

    # 3. 整理 yfinance 查詢清單
    symbols = []
    symbol_to_id = {}
    for s in stock_ids:
        sym = s if ('.TW' in s or '.TWO' in s) else f"{s}.TW"
        symbols.append(sym)
        symbol_to_id[sym] = sym.split('.')[0]

    # 4. 一次性批量下載 3 年價量數據
    print(f"\n[yfinance] 正在一次性批量下載 {len(symbols)} 檔標的近 3 年歷史日 K 線...")
    try:
        history_data = yf.download(
            symbols,
            period="3y",
            group_by='ticker',
            threads=True,
            auto_adjust=True,
            progress=False
        )
    except Exception as e:
        print(f"[錯誤] 批次下載歷史價量失敗: {e}")
        history_data = pd.DataFrame()

    # 5. 逐檔進行多維度深度分析
    print("\n[分析] 開始計算基本面、籌碼集中度、技術時機點與波段歷史回測...")
    raw_results = []
    backtest_perf_rows = []
    smart_money_bt_rows = []
    details_map = {}

    for idx, sym in enumerate(symbols, 1):
        sid = symbol_to_id[sym]
        name = get_tw_name(sym)
        ref_data = ref_df.loc[sid] if (not ref_df.empty and sid in ref_df.index) else None
        tdcc_row = tdcc_df.loc[sid] if (not tdcc_df.empty and sid in tdcc_df.index) else None

        # 取得個股價量
        df_p = pd.DataFrame()
        try:
            if isinstance(history_data.columns, pd.MultiIndex):
                if sym in history_data.columns.levels[0]:
                    df_p = history_data[sym].dropna(subset=['Close']).copy()
            else:
                df_p = history_data.dropna(subset=['Close']).copy()
        except Exception:
            pass

        # 計算移動均線與指標
        if not df_p.empty and len(df_p) >= 20:
            df_p['MA5'] = df_p['Close'].rolling(5).mean()
            df_p['MA20'] = df_p['Close'].rolling(20).mean()
            df_p['MA60'] = df_p['Close'].rolling(60).mean() if len(df_p) >= 60 else df_p['MA20']
            df_p['Vol_MA5'] = df_p['Volume'].rolling(5).mean()
            df_p['Vol_MA20'] = df_p['Volume'].rolling(20).mean()
            df_p['Bias_20'] = (df_p['Close'] - df_p['MA20']) / df_p['MA20'] * 100

            low_9 = df_p['Low'].rolling(9).min()
            high_9 = df_p['High'].rolling(9).max()
            rsv = (df_p['Close'] - low_9) / (high_9 - low_9 + 1e-9) * 100
            df_p['KD_K'] = rsv.ewm(com=2).mean()
            df_p['KD_D'] = df_p['KD_K'].ewm(com=2).mean()

        # 個股基本面物件讀取
        ticker = yf.Ticker(sym)
        try:
            info = ticker.info or {}
        except Exception:
            info = {}

        # 現價與收盤日期
        close = np.nan
        close = info.get('currentPrice') or info.get('previousClose')
        if (pd.isna(close) or close == 0) and not df_p.empty:
            close = df_p['Close'].iloc[-1]
        if (pd.isna(close) or close == 0) and ref_data is not None:
            close = parse_float(ref_data.get('收盤'))

        close_date = ""
        if not df_p.empty:
            close_date = df_p.index[-1].strftime('%Y-%m-%d') if hasattr(df_p.index[-1], 'strftime') else str(df_p.index[-1])[:10]

        # 估值指標 (PE, PB, ROE)
        pe = np.nan
        pb = np.nan
        roe = np.nan
        if ref_data is not None:
            pe = parse_float(ref_data.get('本益比'))
            pb = parse_float(ref_data.get('淨值比'))
            roe = parse_float(ref_data.get('ROE'))

        if pd.isna(pe):
            pe = info.get('trailingPE', np.nan)
        if pd.isna(pb):
            pb = info.get('priceToBook', np.nan)
        if pd.isna(roe):
            roe_yf = info.get('returnOnEquity', np.nan)
            roe = roe_yf * 100 if roe_yf else np.nan

        # GVI 計算: (1/PB) * (1 + ROE)^5
        roe_ratio = roe / 100 if (roe and roe > 1) else roe
        gvi = np.nan
        if pb and pb > 0 and roe_ratio and roe_ratio > 0:
            gvi = (1 / pb) * ((1 + roe_ratio) ** 5)
        elif ref_data is not None:
            gvi = parse_float(ref_data.get('GVI指標'))

        # 殖利率
        div_yield = np.nan
        if ref_data is not None:
            raw_yield = parse_float(ref_data.get('殖利率'))
            if not pd.isna(raw_yield):
                div_yield = raw_yield / 100
        if pd.isna(div_yield):
            div_rate = info.get('dividendRate', 0)
            div_yield = (div_rate / close * 100) if (div_rate and close) else 0

        # 獲利指標
        gross_margin = np.nan
        op_margin = np.nan
        net_margin = np.nan
        pretax_margin = np.nan
        if ref_data is not None:
            gross_margin = parse_float(ref_data.get('毛利率'))
            op_margin = parse_float(ref_data.get('營業利益率'))
            net_margin = parse_float(ref_data.get('稅後淨利率'))

        if pd.isna(gross_margin):
            gross_margin = info.get('grossMargins', 0) * 100
        if pd.isna(op_margin):
            op_margin = info.get('operatingMargins', 0) * 100
        if pd.isna(net_margin):
            net_margin = info.get('profitMargins', 0) * 100

        revenue_growth = info.get('revenueGrowth', 0) * 100
        earnings_growth = info.get('earningsGrowth', 0) * 100

        try:
            fin = ticker.financials
            rev_key_fin = next((k for k in ['Total Revenue', 'Operating Revenue'] if not fin.empty and k in fin.index), None)
            if not fin.empty and 'Pretax Income' in fin.index and rev_key_fin:
                pretax_income = parse_float(fin.loc['Pretax Income'].iloc[0])
                tot_rev = parse_float(fin.loc[rev_key_fin].iloc[0])
                if pd.notna(pretax_income) and pd.notna(tot_rev) and tot_rev != 0:
                    pretax_margin = (pretax_income / tot_rev) * 100
        except Exception:
            pass

        # 本業比例 = 營業利益率 / 稅前淨利率（僅使用稅前淨利率，避免拿稅後淨利率把所得稅誤算成業外虧損）
        core_ratio = np.nan
        if pd.notna(op_margin) and pd.notna(pretax_margin) and pretax_margin > 0:
            core_ratio = (op_margin / pretax_margin) * 100

        # 5年最低 PE 與 PE 區間
        pe_min_5y = calculate_min_pe_5y(ticker, history_data, sym)
        pe_range_str = "-"
        if ref_data is not None and '本益比區間' in ref_data:
            pe_range_str = str(ref_data['本益比區間'])
        if pe_range_str in ["-", "nan"]:
            eps = info.get('trailingEps')
            if not df_p.empty and eps and eps > 0 and close:
                high_y = df_p['Close'].tail(250).max()
                low_y = df_p['Close'].tail(250).min()
                pe_range_str = f"{close / eps:.1f} [{low_y / eps:.1f}-{high_y / eps:.1f}]"

        # 財務健康指標 (資產負債與現金流)
        free_cash_flow = np.nan
        operating_cash_flow = np.nan
        debt_ratio = np.nan
        current_ratio = np.nan
        quick_ratio = np.nan
        cash_flow_ratio = np.nan
        asset_turnover = np.nan
        ocf_per_share = np.nan
        fcf_per_share = np.nan
        total_assets_val = np.nan
        total_rev_val = np.nan
        sector = info.get('sector', '-')
        industry = info.get('industry', '-')

        try:
            cf = ticker.cashflow
            if not cf.empty:
                if 'Free Cash Flow' in cf.index:
                    free_cash_flow = cf.loc['Free Cash Flow'].iloc[0]
                if 'Operating Cash Flow' in cf.index:
                    operating_cash_flow = cf.loc['Operating Cash Flow'].iloc[0]

            bs = ticker.balance_sheet
            if not bs.empty:
                total_assets = bs.loc['Total Assets'].iloc[0] if 'Total Assets' in bs.index else np.nan
                total_assets_val = total_assets
                total_liab = bs.loc['Total Liabilities Net Minority Interest'].iloc[0] if 'Total Liabilities Net Minority Interest' in bs.index else np.nan
                current_assets = bs.loc['Current Assets'].iloc[0] if 'Current Assets' in bs.index else np.nan
                current_liab = bs.loc['Current Liabilities'].iloc[0] if 'Current Liabilities' in bs.index else np.nan
                inventory = bs.loc['Inventory'].iloc[0] if 'Inventory' in bs.index else 0

                if not pd.isna(total_liab) and not pd.isna(total_assets) and total_assets > 0:
                    debt_ratio = (total_liab / total_assets) * 100
                if not pd.isna(current_assets) and not pd.isna(current_liab) and current_liab > 0:
                    current_ratio = (current_assets / current_liab) * 100
                    quick_ratio = ((current_assets - inventory) / current_liab) * 100

            income_stmt = ticker.financials
            if not income_stmt.empty:
                if 'Total Revenue' in income_stmt.index:
                    total_rev_val = income_stmt.loc['Total Revenue'].iloc[0]
                if not pd.isna(operating_cash_flow):
                    net_inc = income_stmt.loc['Net Income'].iloc[0] if 'Net Income' in income_stmt.index else np.nan
                    if not pd.isna(net_inc) and net_inc > 0:
                        cash_flow_ratio = (operating_cash_flow / net_inc) * 100
        except Exception:
            pass

        if pd.isna(debt_ratio):
            dte = info.get('debtToEquity', np.nan)
            if not pd.isna(dte):
                debt_ratio = (dte / (100 + dte)) * 100
        if pd.isna(current_ratio):
            cr = info.get('currentRatio', np.nan)
            if not pd.isna(cr):
                current_ratio = cr * 100
        if pd.isna(free_cash_flow):
            free_cash_flow = info.get('freeCashflow', np.nan)
        if pd.isna(operating_cash_flow):
            operating_cash_flow = info.get('operatingCashflow', np.nan)

        shares_out_calc = info.get('sharesOutstanding', None)
        if pd.notna(total_rev_val) and pd.notna(total_assets_val) and total_assets_val > 0:
            asset_turnover = float(total_rev_val) / float(total_assets_val)
        if shares_out_calc and shares_out_calc > 0:
            if pd.notna(operating_cash_flow):
                ocf_per_share = float(operating_cash_flow) / float(shares_out_calc)
            if pd.notna(free_cash_flow):
                fcf_per_share = float(free_cash_flow) / float(shares_out_calc)

        # 6 大獲利能力指標補強：ROA、業外損益率、業外佔稅前比、每股淨值(BVPS)、每股稅前盈餘
        roa = np.nan
        roa_yf = info.get('returnOnAssets', np.nan)
        if pd.notna(roa_yf):
            roa = float(roa_yf) * 100.0
        elif pd.notna(roe) and pd.notna(debt_ratio):
            # 近似推估: ROA = ROE * (1 - 負債比)
            roa = float(roe) * max(0.0, 1.0 - float(debt_ratio) / 100.0)

        non_op_margin = np.nan
        if pd.notna(pretax_margin) and pd.notna(op_margin):
            non_op_margin = float(pretax_margin) - float(op_margin)

        non_op_ratio = np.nan
        if pd.notna(core_ratio):
            non_op_ratio = 100.0 - float(core_ratio)

        bvps = info.get('bookValue', np.nan)
        if pd.isna(bvps) and pd.notna(close) and pd.notna(pb) and pb > 0:
            bvps = float(close) / float(pb)

        pretax_eps = np.nan
        try:
            if not fin.empty and 'Pretax Income' in fin.index and shares_out_calc and shares_out_calc > 0:
                pretax_eps = float(fin.loc['Pretax Income'].iloc[0]) / float(shares_out_calc)
        except Exception:
            pass

        # 個股詳情所需擴充資料（MA 1/5/20/60、PE 6 級距、5 年股利、MOPS 基本資料、動態出場策略、三率三升）
        ma_summary = calculate_ma_summary(df_p)
        pe_bands_data = calculate_pe_bands(ticker, df_p, info, close)
        bands_list = pe_bands_data.get('bands', [])
        fair_price_est = round((bands_list[2]['price'] + bands_list[3]['price']) / 2.0, 2) if len(bands_list) >= 4 else None
        dynamic_exit = calculate_dynamic_exit(df_p, fair_price_est, trail_pct=0.10)
        dynamic_bt = run_dynamic_exit_backtest(df_p, fair_price_est, trail_pct=0.10)
        triple_signal = calculate_triple_signal(df_p)
        triple_bt = run_triple_signal_backtest(df_p)
        base_breakout = calculate_base_breakout_pattern(df_p)
        three_rates = calculate_three_rates_trend(ticker)
        div_history = get_dividend_history_5y(ticker)
        five_value = calculate_five_value_filters(
            ticker, info,
            pe=pe, eps=pe_bands_data.get('eps'), div_yield=div_yield,
            core_ratio=core_ratio, dividends=div_history,
            monthly_rev=monthly_rev_map.get(sid), sector=sector, industry=industry
        )
        mops_row = mops_info_map.get(sid, {})
        tdcc_hist = tdcc_hist_map.get(sid, None)

        # 體質評等
        is_financial = 'Financial' in str(sector) or '金控' in str(info.get('longName', ''))
        unqualified_reasons = []
        min_roe = 8.0 if is_financial else 10.0
        if pd.isna(roe) or roe < min_roe:
            unqualified_reasons.append(f'ROE<{min_roe}%')
        if not is_financial and pd.notna(op_margin) and op_margin <= 0:
            unqualified_reasons.append('本業虧損')
        if not is_financial and pd.notna(debt_ratio) and debt_ratio > 65:
            unqualified_reasons.append('負債比>65%')

        if len(unqualified_reasons) == 0:
            quality_grade = '優良'
        elif len(unqualified_reasons) == 1:
            quality_grade = '尚可'
        else:
            quality_grade = '偏弱'

        # 成交量與五大守則
        vol_analysis = calculate_volume_analysis(df_p)
        rules_res = check_five_trading_rules(df_p, info)

        # TDCC 主力籌碼評估
        shares_out = info.get('sharesOutstanding', None)
        smart_res = evaluate_smart_money_signals(df_p, tdcc_row)

        # 技術時機評估
        timing_res = evaluate_timing_signals(df_p, shares_out)

        # 3 年波段策略回測
        bt_res = run_backtest_for_symbol(df_p)

        # 1 年主力籌碼策略回測
        smart_bt_res = run_smart_money_backtest(df_p)

        # 20 日報酬率
        r_20d = np.nan
        if not df_p.empty and len(df_p) >= 20:
            r_20d = (df_p['Close'].iloc[-1] - df_p['Close'].iloc[-20]) / df_p['Close'].iloc[-20]

        # 記錄回測表現列
        backtest_perf_rows.append({
            '證券代號': sym,
            '證券名稱': name,
            '累積報酬率': f"{bt_res['累積報酬率(%)']:.1f}%",
            '年化報酬率(CAGR)': f"{bt_res['年化報酬率(%)']:.1f}%",
            '勝率': f"{bt_res['勝率(%)']:.1f}%",
            '盈虧比': f"{bt_res['盈虧比']:.2f}",
            '最大回撤(MDD)': f"{bt_res['最大回撤(MDD %)']:.1f}%",
            '總交易次數': bt_res['總交易次數'],
            '買進持有報酬': f"{bt_res['買進持有報酬(%)']:.1f}%",
            '當前狀態': bt_res['當前持股狀態'],
            '當前損益': f"{bt_res['當前持股損益(%)']:.1f}%" if bt_res['當前持股狀態'] == '持有中' else '-',
            '進場日期': bt_res['持股進場日']
        })

        smart_money_bt_rows.append({
            '證券代號': sid,
            '名稱': name,
            '主力評分': smart_res['主力評分'],
            '時機建議': smart_res['時機建議'],
            '千張大戶比例(%)': smart_res['千張大戶比例(%)'],
            '總報酬率(%)': smart_bt_res['總報酬率(%)'],
            '勝率(%)': smart_bt_res['勝率(%)'],
            '交易次數': smart_bt_res['交易次數'],
            '最大回撤MDD(%)': smart_bt_res['最大回撤MDD(%)']
        })

        # 四大慘業 / 景氣循環股判定
        is_excl, excl_reason = classify_cyclical_or_avoid(sid, name, sector, industry)

        # 收集原始綜合資料列
        raw_results.append({
            '證券代號': sym,
            '證券代號_純碼': sid,
            '證券名稱': name,
            '是否排除產業': is_excl,
            '產業避險標籤': excl_reason if is_excl else '正常',
            '三率三升': three_rates.get('statusLabel', '資料不足'),
            '是否三率三升': three_rates.get('isThreeUp', False),
            '三線同出訊號': triple_signal.get('signalLabel', '資料不足'),
            'MACD柱狀體': triple_signal.get('macdOsc'),
            '布林帶寬(%)': triple_signal.get('bbWidth'),
            '三線回測CAGR': triple_bt.get('cagr'),
            '三線回測勝率': triple_bt.get('winRate'),
            '收盤': close,
            '收盤日期': close_date,
            '漲跌幅': timing_res.get('漲跌幅(%)', 0.0),
            'GVI指標': gvi,
            '20日報酬率': r_20d,
            '殖利率': div_yield,
            '本益比': pe,
            '淨值比': pb,
            'ROE': roe,
            '外資持股(%)': info.get('heldPercentInstitutions', 0) * 100 if info.get('heldPercentInstitutions') else np.nan,
            '張數': int(info.get('volume', 0) / 1000) if info.get('volume') else 0,
            '毛利率': gross_margin,
            '營業利益率': op_margin,
            '稅後淨利率': net_margin,
            '稅前淨利率': pretax_margin,
            '本業比例': core_ratio,
            '營收成長率': revenue_growth,
            '淨利成長率': earnings_growth,
            '近五年最低本益比': pe_min_5y,
            '本益比區間': pe_range_str,
            '自由現金流': free_cash_flow,
            '負債比率': debt_ratio,
            '流動比率': current_ratio,
            '速動比率': quick_ratio,
            '現金流量比': cash_flow_ratio,
            '產業': sector,
            '細產業': industry,
            '5日均量': vol_analysis['vol_ma5'],
            '20日均量': vol_analysis['vol_ma20'],
            '量能倍數': vol_analysis['vol_ratio'],
            '量能訊號': vol_analysis['vol_signal'],
            '五大守則建議': rules_res.get('五大守則建議', '-'),
            '換手率': rules_res.get('換手率', np.nan),
            # 主力籌碼欄位
            '主力評分': smart_res['主力評分'],
            '主力籌碼特徵': smart_res['主力特徵'],
            '時機建議': smart_res['時機建議'],
            '千張大戶比例(%)': smart_res['千張大戶比例(%)'],
            '400張大戶比例(%)': smart_res['400張大戶比例(%)'],
            '100張以下散戶比例(%)': smart_res['100張以下散戶比例(%)'],
            '均線糾結度(%)': smart_res['均線糾結度(%)'],
            '20日乖離率(%)': smart_res['20日乖離率(%)'],
            'KD_K': smart_res['KD_K'],
            'KD_D': smart_res['KD_D'],
            # 回測與技術欄位
            '20MA': timing_res.get('20MA', np.nan),
            '技術時機點': timing_res.get('技術時機訊號', '-'),
            '體質評等': quality_grade,
            '體質未達標原因': "; ".join(unqualified_reasons) if unqualified_reasons else "無",
            '流動性狀態': timing_res.get('流動性狀態', '充足'),
            '回測_年化報酬(%)': bt_res['年化報酬率(%)'],
            '回測_勝率(%)': bt_res['勝率(%)'],
            '回測_盈虧比': bt_res['盈虧比'],
            '回測_MDD(%)': bt_res['最大回撤(MDD %)'],
            '回測_累積報酬(%)': bt_res['累積報酬率(%)'],
            '回測持股狀態': bt_res['當前持股狀態'],
        })

        # 暫存個股詳細資訊（評分計算完畢後補齊評分欄位再匯出 JSON）
        details_map[sid] = {
            'code': sid,
            'symbol': sym,
            'name': name,
            'companyName': mops_row.get('companyName') or info.get('longName') or name,
            'market': mops_row.get('market') or ('上櫃' if '.TWO' in sym else '上市'),
            'capital': mops_row.get('capital'),
            'foundedDate': mops_row.get('foundedDate', ''),
            'listedDate': mops_row.get('listedDate', ''),
            'sector': sector,
            'industry': industry,
            'industryFilter': {
                'isExcluded': is_excl,
                'reason': excl_reason,
            },
            'closeDate': close_date,
            'price': close,
            'changePct': timing_res.get('漲跌幅(%)', 0.0),
            'valuation': {
                'dividendYield': div_yield,
                'pe': pe,
                'pb': pb,
                'gvi': gvi,
                'peMin5y': pe_min_5y,
                'peRangeStr': pe_range_str,
                'eps': pe_bands_data.get('eps'),
                'peBands': pe_bands_data.get('bands', []),
            },
            'ma': ma_summary,
            'chips': {
                'smartScore': smart_res['主力評分'],
                'timingAdvice': smart_res['時機建議'],
                'features': smart_res['主力特徵'],
                'over1000Pct': smart_res['千張大戶比例(%)'],
                'over400Pct': smart_res['400張大戶比例(%)'],
                'mid100_1000Pct': float(tdcc_row['100-1000張比例(%)']) if (tdcc_row is not None and '100-1000張比例(%)' in tdcc_row) else round(max(0.0, 100.0 - smart_res['千張大戶比例(%)'] - smart_res['100張以下散戶比例(%)']), 2),
                'under100Pct': smart_res['100張以下散戶比例(%)'],
                'holders1000': int(tdcc_row['千張大戶人數']) if (tdcc_row is not None and '千張大戶人數' in tdcc_row) else None,
                'totalHolders': int(tdcc_row['總股東人數']) if (tdcc_row is not None and '總股東人數' in tdcc_row) else None,
                'concentrationTier': str(tdcc_row['籌碼集中等級']) if (tdcc_row is not None and '籌碼集中等級' in tdcc_row) else '-',
                'tdccDate': str(tdcc_row['集保日期']) if (tdcc_row is not None and '集保日期' in tdcc_row) else '',
                'foreignPct': info.get('heldPercentInstitutions', 0) * 100 if info.get('heldPercentInstitutions') else None,
                'history5w': tdcc_hist,
            },
            'technical': {
                'timingSignal': timing_res.get('技術時機訊號', '-'),
                'volSignal': vol_analysis['vol_signal'],
                'volRatio': smart_res['量能倍數'],
                'maBand': smart_res['均線糾結度(%)'],
                'bias20': smart_res['20日乖離率(%)'],
                'kdK': smart_res['KD_K'],
                'kdD': smart_res['KD_D'],
                'turnover': rules_res.get('換手率', np.nan),
                'liquidity': timing_res.get('流動性狀態', '充足'),
                'fiveRules': rules_res.get('五大守則建議', '-'),
            },
            'financials': {
                'qualityGrade': quality_grade,
                'unqualifiedReasons': unqualified_reasons,
                'grossMargin': gross_margin,
                'opMargin': op_margin,
                'nonOpMargin': non_op_margin,
                'nonOpRatio': non_op_ratio,
                'roe': roe,
                'roa': roa,
                'pretaxMargin': pretax_margin,
                'netMargin': net_margin,
                'pretaxEps': pretax_eps,
                'bvps': bvps,
                'assetTurnover': asset_turnover,
                'coreRatio': core_ratio,
                'ocfPerShare': ocf_per_share,
                'fcfPerShare': fcf_per_share,
                'debtRatio': debt_ratio,
                'currentRatio': current_ratio,
                'quickRatio': quick_ratio,
                'cashFlowRatio': cash_flow_ratio,
                'revenueGrowth': revenue_growth,
                'earningsGrowth': earnings_growth,
                'threeRates': three_rates,
            },
            'dividends': div_history,
            'monthlyRevenue': monthly_rev_map.get(sid),
            'dynamicExit': dynamic_exit,
            'dynamicBacktest': dynamic_bt,
            'tripleSignal': triple_signal,
            'tripleBacktest': triple_bt,
            'baseBreakout': base_breakout,
            'fiveValue': five_value,
            'backtest': {
                'cagr': bt_res['年化報酬率(%)'],
                'cumReturn': bt_res['累積報酬率(%)'],
                'winRate': bt_res['勝率(%)'],
                'profitFactor': bt_res['盈虧比'],
                'mdd': bt_res['最大回撤(MDD %)'],
                'trades': bt_res['總交易次數'],
                'buyHoldReturn': bt_res['買進持有報酬(%)'],
                'status': bt_res['當前持股狀態'],
                'currentPnl': bt_res['當前持股損益(%)'],
                'entryDate': bt_res['持股進場日'],
            },
        }

        if idx % 15 == 0 or idx == len(symbols):
            print(f"  > 進度: [{idx}/{len(symbols)}] 已完成 {name} ({sym})")

    df_all = pd.DataFrame(raw_results)

    # 6. 計算三因子、三好一公道、四道關卡、財務健康等評分
    print("\n[計分] 計算綜合排名、四道關卡、三好一公道與品質篩選...")
    # 百分位排名三因子
    df_all['淨值比'] = pd.to_numeric(df_all['淨值比'], errors='coerce')
    df_all['ROE'] = pd.to_numeric(df_all['ROE'], errors='coerce')
    df_all['20日報酬率'] = pd.to_numeric(df_all['20日報酬率'], errors='coerce')

    valid_mask = (df_all['淨值比'] > 0) & (df_all['ROE'] > 0)
    df_all['ROE_Score'] = np.nan
    df_all['PB_Score'] = np.nan
    df_all['R_Score'] = np.nan
    df_all['三因子評分'] = np.nan

    if valid_mask.any():
        df_all.loc[valid_mask, 'ROE_Score'] = df_all.loc[valid_mask, 'ROE'].rank(pct=True) * 100
        df_all.loc[valid_mask, 'PB_Score'] = (1 / df_all.loc[valid_mask, '淨值比']).rank(pct=True) * 100
        df_all.loc[valid_mask, 'R_Score'] = df_all.loc[valid_mask, '20日報酬率'].rank(pct=True) * 100
        df_all.loc[valid_mask, '三因子評分'] = (
            df_all.loc[valid_mask, 'ROE_Score'] * 0.33 +
            df_all.loc[valid_mask, 'PB_Score'] * 0.33 +
            df_all.loc[valid_mask, 'R_Score'] * 0.34
        )

    # 財務健康評分
    df_all['財務健康評分'] = 0.0
    df_all.loc[df_all['自由現金流'] > 0, '財務健康評分'] += 20
    df_all.loc[df_all['負債比率'] < 50, '財務健康評分'] += 20
    df_all.loc[df_all['流動比率'] > 150, '財務健康評分'] += 15
    df_all.loc[df_all['本業比例'] > 60, '財務健康評分'] += 15
    df_all.loc[df_all['現金流量比'] > 80, '財務健康評分'] += 15
    pe_reasonable = (df_all['本益比'] < 15) & (df_all['本益比'] > 0)
    pe_undervalued = (df_all['本益比'] < df_all['近五年最低本益比']) & (df_all['本益比'] > 0)
    df_all.loc[pe_reasonable | pe_undervalued, '財務健康評分'] += 15

    # 四道關卡
    c1 = (df_all['ROE'] > 15) & (df_all['毛利率'] > 20) & (df_all['營業利益率'] > 10)
    c2 = (df_all['現金流量比'] > 80) & (df_all['自由現金流'] > 0) & (df_all['負債比率'] < 50)
    c3 = (df_all['營收成長率'] > 0) & (df_all['淨利成長率'] > 0)
    df_all['L1_獲利能力'] = c1.map({True: 'Pass', False: 'Fail'})
    df_all['L2_財務安全'] = c2.map({True: 'Pass', False: 'Fail'})
    df_all['L3_成長動能'] = c3.map({True: 'Pass', False: 'Fail'})
    df_all['四關卡_基本面'] = (c1 & c2 & c3).map({True: '優良', False: '未達標'})

    def get_valuation_status(row):
        pe_v = row.get('本益比', np.nan)
        min_pe = row.get('近五年最低本益比', np.nan)
        if pd.isna(pe_v) or pe_v <= 0:
            return 'N/A'
        if (pe_v < 12) or (not pd.isna(min_pe) and min_pe > 0 and pe_v < min_pe * 1.1):
            return '便宜'
        if pe_v > 25:
            return '昂貴'
        return '合理'

    df_all['估值狀態'] = df_all.apply(get_valuation_status, axis=1)

    def get_decision(row):
        fund_pass = (row['L1_獲利能力'] == 'Pass') and (row['L2_財務安全'] == 'Pass') and (row['L3_成長動能'] == 'Pass')
        val = row['估值狀態']
        if fund_pass:
            if val == '便宜':
                return '★強烈買進'
            elif val == '合理':
                return '持有/買進'
            elif val == '昂貴':
                return '分批獲利'
            else:
                return '觀察'
        else:
            if val == '昂貴':
                return '★賣出 (貴且差)'
            else:
                return '基本面未標'

    df_all['決策建議'] = df_all.apply(get_decision, axis=1)

    # 三好一公道
    roe_good = df_all['ROE'] >= 12
    net_debt_good = df_all['負債比率'] <= 50
    eps_growth_good = df_all['淨利成長率'] > 0
    pe_fair = (df_all['本益比'] > 0) & (df_all['本益比'] <= 20)
    df_all['三好_ROE'] = roe_good.map({True: 'Pass', False: 'Fail'})
    df_all['三好_淨負債'] = net_debt_good.map({True: 'Pass', False: 'Fail'})
    df_all['三好_EPS成長'] = eps_growth_good.map({True: 'Pass', False: 'Fail'})
    df_all['一公道_本益比'] = pe_fair.map({True: 'Pass', False: 'Fail'})
    df_all['三好一公道分數'] = (roe_good.astype(int) + net_debt_good.astype(int) + eps_growth_good.astype(int) + pe_fair.astype(int)) * 25

    def grade_three_good(s):
        if s >= 100:
            return '★三好一公道'
        if s >= 75:
            return '三好一公道(佳)'
        if s >= 50:
            return '觀察'
        return '待加強'

    df_all['三好一公道評等'] = df_all['三好一公道分數'].apply(grade_three_good)

    # CS選股條件評估
    a1 = (df_all['本益比'] > 0) & (df_all['本益比'] < 15)
    div_p = df_all['殖利率'] * 100 if df_all['殖利率'].max(skipna=True) < 1 else df_all['殖利率']
    a2 = div_p > 5
    b1 = (df_all['本益比'] > 0) & (df_all['本益比'] < 10)
    b2 = (df_all['本益比'] > 0) & (df_all['本益比'] < df_all.get('近五年最低本益比', 0))
    c1_cs = df_all['營收成長率'] > 0
    c2_cs = df_all['毛利率'] > 0
    c3_cs = df_all['營業利益率'] > 0
    c6_cs = df_all['本業比例'] > 60
    c7_cs = df_all['ROE'] > 10

    df_all['CS_A1_本益比<15'] = a1.map({True: 'Pass', False: 'Fail'})
    df_all['CS_A2_殖利率>5%'] = a2.map({True: 'Pass', False: 'Fail'})
    df_all['CS_B1_本益比<10'] = b1.map({True: 'Pass', False: 'Fail'})
    df_all['CS_B2_低於五年最低PE'] = b2.map({True: 'Pass', False: 'Fail'})
    df_all['CS_C1_營收成長>0'] = c1_cs.map({True: 'Pass', False: 'Fail'})
    df_all['CS_C2_毛利率>0'] = c2_cs.map({True: 'Pass', False: 'Fail'})
    df_all['CS_C3_營業利益率>0'] = c3_cs.map({True: 'Pass', False: 'Fail'})
    df_all['CS_C6_本業比例>60%'] = c6_cs.map({True: 'Pass', False: 'Fail'})
    df_all['CS_C7_ROE>10'] = c7_cs.map({True: 'Pass', False: 'Fail'})
    df_all['CS_總得分'] = (a1.astype(int) + a2.astype(int) + b1.astype(int) + b2.astype(int) +
                         c1_cs.astype(int) + c2_cs.astype(int) + c3_cs.astype(int) + c6_cs.astype(int) + c7_cs.astype(int))

    def cs_grade(s):
        if s >= 8:
            return '★極優'
        if s >= 6:
            return '優良'
        if s >= 4:
            return '中等'
        return '待加強'

    df_all['CS選股評等'] = df_all['CS_總得分'].apply(cs_grade)

    # 寬鬆品質篩選
    fail_pe = (df_all['本益比'] >= 20) | (df_all['本益比'] <= 0)
    fail_debt = df_all['負債比率'] >= 60
    fail_core = df_all['本業比例'] <= 50
    df_all['通過品質篩選'] = ~(fail_pe | fail_debt | fail_core)
    df_all['排除原因'] = ''
    df_all.loc[fail_pe, '排除原因'] += '高PE;'
    df_all.loc[fail_debt, '排除原因'] += '高負債;'
    df_all.loc[fail_core, '排除原因'] += '低本業;'

    # 7. 匯出檔案 (Export Datasets)
    current_dir = os.path.dirname(os.path.abspath(__file__))
    public_dir = os.path.join(os.path.dirname(current_dir), 'public')
    os.makedirs(public_dir, exist_ok=True)

    print("\n[匯出] 正在匯出全方位整合報表、個股詳情 JSON 與相容報表...")

    # 計算選股優先序（四關卡 L1+L2+L3 全 Pass 優良 + GVI 優先，四大慘業/景氣循環股排最後）
    df_all['選股優先序'] = df_all.apply(
        lambda r: compute_buy_priority(
            r.get('決策建議'),
            r.get('時機建議'),
            r.get('是否排除產業', False),
            r.get('L1_獲利能力', 'Fail'),
            r.get('L2_財務安全', 'Fail'),
            r.get('L3_成長動能', 'Fail'),
            r.get('四關卡_基本面', '未達標'),
        ),
        axis=1
    )

    # A. 🌟 全方位整合大表: Stock_GVI_Unified.csv
    df_unified = df_all[[
        '證券代號', '證券名稱', '收盤', '漲跌幅', '決策建議', '四關卡_基本面', '三率三升', '三線同出訊號', 'MACD柱狀體', '布林帶寬(%)', '三線回測CAGR', '三線回測勝率', 'GVI指標', '產業避險標籤', '主力評分',
        '時機建議', '主力籌碼特徵', '千張大戶比例(%)', '400張大戶比例(%)',
        '100張以下散戶比例(%)', '技術時機點', '體質評等',
        '三好一公道評等', '本益比', '淨值比', 'ROE', '殖利率',
        '回測_年化報酬(%)', '回測_勝率(%)', '回測_盈虧比', '回測_MDD(%)',
        '回測持股狀態', '五大守則建議', '產業', '選股優先序'
    ]].copy().rename(columns={
        '收盤': '收盤價',
        '漲跌幅': '漲跌幅(%)',
        'ROE': 'ROE(%)',
        '殖利率': '殖利率(%)',
        '回測_年化報酬(%)': '年化報酬率(CAGR)',
        '回測_勝率(%)': '勝率(%)',
        '回測_盈虧比': '盈虧比',
        '回測_MDD(%)': '最大回撤(MDD)'
    }).sort_values(by=['選股優先序', 'GVI指標', '主力評分'], ascending=[True, False, False], na_position='last').drop(columns=['選股優先序'])
    out_unified_path = os.path.join(public_dir, 'Stock_GVI_Unified.csv')
    df_unified.to_csv(out_unified_path, index=False, encoding='utf-8-sig')
    print(f"  [✓] 產出全方位整合大表: {out_unified_path}")

    # A2. 🔍 個股詳細資訊 JSON: Stock_GVI_Details.json
    for _, r in df_all.iterrows():
        sid = str(r['證券代號_純碼'])
        if sid in details_map:
            details_map[sid]['buyPriority'] = int(r['選股優先序'])
            details_map[sid]['scores'] = {
                'decision': r.get('決策建議', '-'),
                'valuationStatus': r.get('估值狀態', '-'),
                'threeGoodGrade': r.get('三好一公道評等', '-'),
                'threeGoodScore': r.get('三好一公道分數', 0),
                'fourLevelsStatus': r.get('四關卡_基本面', '-'),
                'l1Profit': r.get('L1_獲利能力', '-'),
                'l2Safety': r.get('L2_財務安全', '-'),
                'l3Growth': r.get('L3_成長動能', '-'),
                'csGrade': r.get('CS選股評等', '-'),
                'csScore': r.get('CS_總得分', 0),
                'financialHealthScore': r.get('財務健康評分', 0),
                'threeFactorScore': r.get('三因子評分', None),
            }
            details_map[sid]['emilyCheck'] = calculate_emily_10_checks(details_map[sid])
            details_map[sid]['zuluCheck'] = calculate_zulu_checks(details_map[sid])

    sorted_details = sorted(
        details_map.values(),
        key=lambda x: (
            x.get('buyPriority', 5),
            -(x.get('valuation', {}).get('gvi') if x.get('valuation', {}).get('gvi') is not None else -999),
            -(x.get('chips', {}).get('smartScore') or 0),
        )
    )
    details_payload = {
        'updatedAt': datetime.datetime.now().strftime('%Y-%m-%d %H:%M'),
        'count': len(sorted_details),
        'stocks': clean_json_value(sorted_details),
    }
    out_details_path = os.path.join(public_dir, 'Stock_GVI_Details.json')
    with open(out_details_path, 'w', encoding='utf-8') as f:
        json.dump(details_payload, f, ensure_ascii=False, indent=2, allow_nan=False)
    print(f"  [✓] 產出個股詳細資訊 JSON: {out_details_path}")

    # C. ⚡ 相容輸出: Stock_SmartMoney_Signals.csv & Stock_SmartMoney_Backtest.csv
    df_smart_signals = df_all[[
        '證券代號_純碼', '證券名稱', '收盤', '主力評分', '時機建議', '主力籌碼特徵',
        '千張大戶比例(%)', '400張大戶比例(%)', '100張以下散戶比例(%)', '量能倍數',
        '均線糾結度(%)', '20日乖離率(%)', 'KD_K', 'KD_D', 'GVI指標', '淨值比',
        'ROE', '殖利率'
    ]].copy().rename(columns={
        '證券代號_純碼': '證券代號', '證券名稱': '名稱', '收盤': '現價',
        'GVI指標': 'GVI', '淨值比': '股價淨值比PB', 'ROE': 'ROE(%)', '殖利率': '殖利率(%)'
    }).sort_values(by='主力評分', ascending=False)
    df_smart_signals.to_csv(os.path.join(public_dir, 'Stock_SmartMoney_Signals.csv'), index=False, encoding='utf-8-sig')
    pd.DataFrame(smart_money_bt_rows).sort_values(by='總報酬率(%)', ascending=False).to_csv(
        os.path.join(public_dir, 'Stock_SmartMoney_Backtest.csv'), index=False, encoding='utf-8-sig'
    )

    # B. 📑 相容輸出 1: Stock_GVI_ThreeFactor.csv (73 欄詳細版)
    date_str = df_all['收盤日期'].mode()[0] if not df_all['收盤日期'].dropna().empty else ""
    close_col_name = f'收盤 ({date_str})' if date_str else '收盤'

    df_three_factor = df_all.copy()
    if date_str and '收盤' in df_three_factor.columns:
        df_three_factor = df_three_factor.rename(columns={'收盤': close_col_name})

    tf_cols_order = [
        '證券代號', '證券名稱', close_col_name, '決策建議', '五大守則建議', '換手率',
        '三好一公道評等', '三好一公道分數', '三好_ROE', '三好_淨負債', '三好_EPS成長', '一公道_本益比',
        '四關卡_基本面', '估值狀態', 'L1_獲利能力', 'L2_財務安全', 'L3_成長動能',
        'CS選股評等', 'CS_總得分', 'CS_A1_本益比<15', 'CS_A2_殖利率>5%', 'CS_B1_本益比<10', 'CS_B2_低於五年最低PE',
        'CS_C1_營收成長>0', 'CS_C2_毛利率>0', 'CS_C3_營業利益率>0', 'CS_C6_本業比例>60%', 'CS_C7_ROE>10',
        'GVI指標', '三因子評分', '財務健康評分', '通過品質篩選', '20日報酬率', '5日均量', '20日均量',
        '量能倍數', '量能訊號', '殖利率', '本益比', '近五年最低本益比', '淨值比', 'ROE', '外資持股(%)',
        '張數', '毛利率', '營業利益率', '稅後淨利率', '稅前淨利率', '本業比例', '營收成長率',
        '淨利成長率', '自由現金流', '負債比率', '流動比率', '速動比率', '現金流量比', '本益比區間',
        '產業', '細產業', '排除原因'
    ]
    # 保留存在的欄位
    available_tf_cols = [c for c in tf_cols_order if c in df_three_factor.columns]
    out_tf_path = os.path.join(public_dir, 'Stock_GVI_ThreeFactor.csv')
    df_three_factor[available_tf_cols].to_csv(out_tf_path, index=False, encoding='utf-8-sig')
    print(f"  [✓] 產出三因子原始詳細清單: {out_tf_path}")

    # E. 📈 相容輸出 4: Stock_Backtest_Signals.csv
    df_bt_signals = df_all[[
        '證券代號', '證券名稱', '收盤', '漲跌幅', '決策建議', '技術時機點',
        '體質評等', 'GVI指標', '本益比', '淨值比', 'ROE', '殖利率',
        '20MA', '量能倍數', '換手率', '流動性狀態', '回測持股狀態', '產業'
    ]].copy().rename(columns={'收盤': '收盤價'})
    out_bt_sig_path = os.path.join(public_dir, 'Stock_Backtest_Signals.csv')
    df_bt_signals.to_csv(out_bt_sig_path, index=False, encoding='utf-8-sig')
    print(f"  [✓] 產出回測買賣時機表: {out_bt_sig_path}")

    # F. 📈 相容輸出 5: Stock_Backtest_Performance.csv
    df_bt_perf = pd.DataFrame(backtest_perf_rows)
    if not df_bt_perf.empty:
        def parse_cagr(x):
            try:
                return float(str(x).replace('%', ''))
            except:
                return -999.0
        df_bt_perf['cagr_sort'] = df_bt_perf['年化報酬率(CAGR)'].apply(parse_cagr)
        df_bt_perf = df_bt_perf.sort_values(by='cagr_sort', ascending=False).drop(columns=['cagr_sort'])
    out_bt_perf_path = os.path.join(public_dir, 'Stock_Backtest_Performance.csv')
    df_bt_perf.to_csv(out_bt_perf_path, index=False, encoding='utf-8-sig')
    print(f"  [✓] 產出波段回測排行榜: {out_bt_perf_path}")

    elapsed = datetime.datetime.now() - start_time
    print("=" * 75)
    print(f"🎉 全部運算與匯出完成！總耗時: {elapsed.total_seconds():.1f} 秒")
    print("=" * 75)

    print("\n【🌟 全方位綜合排行榜 Top 10】")
    preview_cols = ['證券代號', '證券名稱', '收盤', '決策建議', '主力評分', '千張大戶比例(%)', '回測_年化報酬(%)', '回測_勝率(%)', '體質評等']
    print(df_all.sort_values(by='主力評分', ascending=False)[preview_cols].head(10).to_string(index=False))

if __name__ == '__main__':
    main()
