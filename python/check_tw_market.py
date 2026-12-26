"""
台股開休市與排程判斷工具（僅使用 Python 標準函式庫，無需安裝第三方套件）

資料來源：
1. 臺灣證券交易所（TWSE）年度開休市日期表（RWD JSON API，並以 OpenAPI 作為備援）
   - 明確帶入 `?date={year}0101` 以避免年底自動切換為隔年資料。
   - 正確區分表中的「開始交易日／最後交易日」（開市）與「放假／市場無交易，僅辦理結算交割作業」（休市）。
2. 盤後實際交易驗證（`--verify-trading`，適用盤後每日排程）：
   - 交叉檢查 TWSE `FMTQIK`（每日成交資訊）與 `BFI82U`（三大法人買賣金額統計表），
     可在颱風或突發性臨時休市日偵測到當日無交易資料並自動略過排程。

支援模式（--mode）：
- trading-day: 判斷指定日期是否為台股開市日（每日排程用）
- first-trading-day-of-week: 判斷指定日期是否為該週第一個台股開市日
- last-trading-day-of-week: 判斷指定日期是否為該週最後一個台股開市日（每週排程用，遇週五休市自動提前至前一個開市日）
- first-trading-day-of-month: 判斷指定日期是否為該月第一個台股開市日（每月1日排程用，遇休市順延）
- has-trading-day-this-week: 判斷指定日期所屬該週（週一～週五）是否有至少一個開市日（週六排程用）
"""

from __future__ import annotations

import argparse
import json
import os
import re
import ssl
import sys
import time
import urllib.error
import urllib.request
from datetime import date, datetime, timedelta, timezone
from typing import Any, Callable, Optional

if sys.stdout and hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8")
if sys.stderr and hasattr(sys.stderr, "reconfigure"):
    sys.stderr.reconfigure(encoding="utf-8")

TAIPEI_TZ = timezone(timedelta(hours=8))

TWSE_HOLIDAY_RWD_URL = (
    "https://www.twse.com.tw/rwd/zh/holidaySchedule/holidaySchedule"
    "?date={year}0101&response=json"
)
TWSE_HOLIDAY_OPENAPI_URL = (
    "https://openapi.twse.com.tw/v1/holidaySchedule/holidaySchedule"
)
TWSE_FMTQIK_URL = (
    "https://www.twse.com.tw/exchangeReport/FMTQIK?response=json&date={yyyymmdd}"
)
TWSE_BFI82U_URL = (
    "https://www.twse.com.tw/fund/BFI82U?response=json&dayDate={yyyymmdd}&type=day"
)

OPEN_DAY_NAME_KEYWORDS = ("開始交易", "最後交易")
CLOSED_DAY_NAME_KEYWORDS = ("無交易", "不交易", "休市", "放假")

DEFAULT_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/125.0.0.0 Safari/537.36"
    ),
    "Accept": "application/json, text/plain, */*",
    "Referer": "https://www.twse.com.tw/",
}


def taipei_now() -> datetime:
    """取得台灣時間（UTC+8）目前時刻。"""
    return datetime.now(TAIPEI_TZ)


def taipei_today() -> date:
    """取得台灣時間（UTC+8）今日日期。"""
    return taipei_now().date()


def to_roc_date_str(d: date) -> str:
    """將西元日期轉為證交所常用的民國日期字串，例如 2026-12-24 -> '115/12/24'。"""
    return f"{d.year - 1911}/{d.month:02d}/{d.day:02d}"


def parse_twse_date(raw: Any) -> Optional[date]:
    """解析證交所常見日期格式（YYYY-MM-DD、YYYYMMDD、YYYMMDD、YYY/MM/DD 等）。"""
    if raw is None:
        return None
    s = str(raw).strip()
    if not s:
        return None

    # YYYY-MM-DD 或 YYYY/MM/DD
    m = re.fullmatch(r"(\d{4})[-/](\d{1,2})[-/](\d{1,2})", s)
    if m:
        try:
            return date(int(m.group(1)), int(m.group(2)), int(m.group(3)))
        except ValueError:
            return None

    # 民國 YYY/MM/DD 或 YYY-MM-DD（2~3 碼民國年）
    m = re.fullmatch(r"(\d{2,3})[-/](\d{1,2})[-/](\d{1,2})", s)
    if m:
        try:
            return date(int(m.group(1)) + 1911, int(m.group(2)), int(m.group(3)))
        except ValueError:
            return None

    # 純數字 8 碼 YYYYMMDD
    if re.fullmatch(r"\d{8}", s):
        try:
            return date(int(s[:4]), int(s[4:6]), int(s[6:8]))
        except ValueError:
            return None

    # 純數字 6~7 碼 民國 YYYMMDD（如 1160101）
    if re.fullmatch(r"\d{6,7}", s):
        try:
            roc_year = int(s[:-4])
            month = int(s[-4:-2])
            day = int(s[-2:])
            return date(roc_year + 1911, month, day)
        except ValueError:
            return None

    return None


def is_closed_schedule_entry(name: str, description: str = "") -> bool:
    """
    判斷證交所開休市表中的單筆紀錄是否代表「休市／無交易」。

    注意：僅依 `name` 判斷開市里程碑（例如「國曆新年開始交易日」、「農曆春節前最後交易日」、
    「農曆春節後開始交易日」），不可誤用 `description` 中的文字，因為「農曆春節前最後交易日」
    的說明欄常附註隔兩日「市場無交易，僅辦理結算交割作業」。
    """
    name_s = (name or "").strip()
    if any(kw in name_s for kw in OPEN_DAY_NAME_KEYWORDS) and not any(
        kw in name_s for kw in CLOSED_DAY_NAME_KEYWORDS
    ):
        return False
    return True


def parse_rwd_holiday_payload(
    payload: Any, expected_year: int
) -> Optional[dict[date, str]]:
    """解析 TWSE RWD holidaySchedule JSON 回應。"""
    if not isinstance(payload, dict):
        return None
    if str(payload.get("stat", "")).strip().lower() != "ok":
        return None

    query_year = payload.get("queryYear")
    if query_year is not None:
        try:
            if int(query_year) != expected_year:
                return None
        except (TypeError, ValueError):
            return None

    rows = payload.get("data")
    if not isinstance(rows, list):
        return None

    fields = payload.get("fields") or []
    date_idx = fields.index("日期") if "日期" in fields else 0
    name_idx = fields.index("名稱") if "名稱" in fields else 1
    desc_idx = fields.index("說明") if "說明" in fields else 2

    holidays: dict[date, str] = {}
    matched_year_rows = 0

    for row in rows:
        if not isinstance(row, (list, tuple)) or len(row) <= date_idx:
            continue
        parsed = parse_twse_date(row[date_idx])
        if parsed is None or parsed.year != expected_year:
            continue
        matched_year_rows += 1
        name = str(row[name_idx]).strip() if len(row) > name_idx else ""
        desc = str(row[desc_idx]).strip() if len(row) > desc_idx else ""
        if is_closed_schedule_entry(name, desc):
            holidays[parsed] = name or desc or "證交所休市日"

    if matched_year_rows == 0:
        return None

    return holidays


def parse_openapi_holiday_payload(
    payload: Any, expected_year: int
) -> Optional[dict[date, str]]:
    """解析 TWSE OpenAPI holidaySchedule JSON 回應（備援）。"""
    if not isinstance(payload, list):
        return None

    holidays: dict[date, str] = {}
    matched_year_rows = 0

    for item in payload:
        if not isinstance(item, dict):
            continue
        raw_date = item.get("Date") or item.get("日期")
        parsed = parse_twse_date(raw_date)
        if parsed is None or parsed.year != expected_year:
            continue
        matched_year_rows += 1
        name = str(item.get("Name") or item.get("名稱") or "").strip()
        desc = str(item.get("Description") or item.get("說明") or "").strip()
        if is_closed_schedule_entry(name, desc):
            holidays[parsed] = name or desc or "證交所休市日"

    if matched_year_rows == 0:
        return None

    return holidays


def fetch_json(url: str, timeout: int = 15, retries: int = 3) -> Any:
    """以標準函式庫抓取 JSON，內建重試與 SSL 容錯。"""
    last_error: Optional[Exception] = None
    for attempt in range(1, retries + 1):
        for verify_ssl in (True, False):
            try:
                req = urllib.request.Request(url, headers=DEFAULT_HEADERS)
                ctx = None if verify_ssl else ssl._create_unverified_context()
                with urllib.request.urlopen(req, timeout=timeout, context=ctx) as resp:
                    raw = resp.read().decode("utf-8-sig")
                return json.loads(raw)
            except urllib.error.URLError as exc:
                last_error = exc
                if verify_ssl and isinstance(exc.reason, ssl.SSLError):
                    continue
                break
            except Exception as exc:
                last_error = exc
                break

        if attempt < retries:
            time.sleep(min(2 * attempt, 5))

    raise RuntimeError(f"無法取得資料 ({url}): {last_error}")


class TWMarketCalendar:
    """台股開休市日曆與排程條件檢查器。"""

    def __init__(
        self,
        fetcher: Optional[Callable[[str], Any]] = None,
        now_func: Optional[Callable[[], datetime]] = None,
    ) -> None:
        self._fetcher = fetcher or fetch_json
        self._now_func = now_func or taipei_now
        self._holiday_cache: dict[int, tuple[dict[date, str], bool]] = {}

    def get_holidays(self, year: int) -> tuple[dict[date, str], bool]:
        """取得指定西元年份的休市日期字典 {date: 名稱}，以及是否成功從官方 API 取得。"""
        if year in self._holiday_cache:
            return self._holiday_cache[year]

        # 1. 主要來源：TWSE RWD API（指定該年）
        rwd_url = TWSE_HOLIDAY_RWD_URL.format(year=year)
        try:
            payload = self._fetcher(rwd_url)
            parsed = parse_rwd_holiday_payload(payload, year)
            if parsed is not None:
                self._holiday_cache[year] = (parsed, True)
                return self._holiday_cache[year]
        except Exception as exc:
            print(f"[警告] 讀取 TWSE RWD 開休市表 ({year}) 失敗: {exc}", file=sys.stderr)

        # 2. 備援來源：TWSE OpenAPI
        try:
            payload = self._fetcher(TWSE_HOLIDAY_OPENAPI_URL)
            parsed = parse_openapi_holiday_payload(payload, year)
            if parsed is not None:
                self._holiday_cache[year] = (parsed, True)
                return self._holiday_cache[year]
        except Exception as exc:
            print(f"[警告] 讀取 TWSE OpenAPI 開休市表 ({year}) 失敗: {exc}", file=sys.stderr)

        print(
            f"[警告] 無法取得 {year} 年證交所官方開休市表，退回僅以週末判斷。",
            file=sys.stderr,
        )
        self._holiday_cache[year] = ({}, False)
        return self._holiday_cache[year]

    def is_scheduled_trading_day(self, target_date: date) -> tuple[bool, str]:
        """依週末與證交所年度開休市表判斷指定日期是否為表定開市日。"""
        # 台灣股市自 2019 年起，週六即使為補行上班日亦不交易亦不交割，週末一律休市
        if target_date.weekday() >= 5:
            weekday_zh = "六" if target_date.weekday() == 5 else "日"
            return False, f"{target_date.isoformat()}（週{weekday_zh}）為週末休市日"

        holidays, from_api = self.get_holidays(target_date.year)
        if target_date in holidays:
            return False, f"{target_date.isoformat()} 為台股休市日（{holidays[target_date]}）"

        suffix = "" if from_api else "（官方開休市表暫時無法連線，依平日放行）"
        return True, f"{target_date.isoformat()} 為台股表定開市日{suffix}"

    def verify_actual_trading_day(self, target_date: date) -> tuple[Optional[bool], str]:
        """
        盤後雙重驗證證交所當日是否實際有交易資料，用於偵測颱風等突發性臨時休市。

        回傳：
        - (True, reason): FMTQIK 或 BFI82U 確認已有當日交易資料
        - (False, reason): FMTQIK 與 BFI82U 均正常回應且都沒有當日資料（判定為臨時休市）
        - (None, reason): 尚未到盤後或網路異常無法判定（上層將採保守放行）
        """
        now_tw = self._now_func()
        today_tw = now_tw.date()

        if target_date > today_tw:
            return None, "查詢日期在未來，略過盤後實際交易驗證"
        if target_date == today_tw and (now_tw.hour, now_tw.minute) < (14, 30):
            return None, "尚未達盤後資料公布時段（14:30），略過盤後實際交易驗證"

        yyyymmdd = target_date.strftime("%Y%m%d")
        roc_str = to_roc_date_str(target_date)

        # 檢查 1：FMTQIK（每日市場成交資訊，通常 14:00~14:30 公布）
        fmtqik_has_today: Optional[bool] = None
        try:
            fmtqik = self._fetcher(TWSE_FMTQIK_URL.format(yyyymmdd=yyyymmdd))
            if isinstance(fmtqik, dict):
                stat = str(fmtqik.get("stat", "")).strip()
                rows = fmtqik.get("data") or []
                if stat.upper() == "OK" and isinstance(rows, list):
                    if any(
                        isinstance(r, (list, tuple))
                        and len(r) > 0
                        and str(r[0]).strip() == roc_str
                        for r in rows
                    ):
                        return True, f"{target_date.isoformat()} 證交所 FMTQIK 已有當日成交資料"
                    fmtqik_has_today = False
                elif stat:
                    fmtqik_has_today = False
        except Exception as exc:
            print(f"[警告] FMTQIK 驗證連線失敗: {exc}", file=sys.stderr)

        # 檢查 2：BFI82U（三大法人買賣金額統計表，通常 14:40~15:00 公布）
        bfi82u_has_today: Optional[bool] = None
        try:
            bfi82u = self._fetcher(TWSE_BFI82U_URL.format(yyyymmdd=yyyymmdd))
            if isinstance(bfi82u, dict):
                stat = str(bfi82u.get("stat", "")).strip()
                rows = bfi82u.get("data") or []
                if stat.upper() == "OK" and isinstance(rows, list) and len(rows) > 0:
                    return True, f"{target_date.isoformat()} 證交所 BFI82U 已有當日三大法人資料"
                if stat:
                    bfi82u_has_today = False
        except Exception as exc:
            print(f"[警告] BFI82U 驗證連線失敗: {exc}", file=sys.stderr)

        if fmtqik_has_today is False and bfi82u_has_today is False:
            return (
                False,
                f"{target_date.isoformat()} 證交所 FMTQIK 與 BFI82U 均無當日交易資料，判定為臨時休市（如颱風休市）",
            )

        return None, "證交所盤後 API 暫時無法確認，維持表定開市判斷"

    def first_trading_day_of_week(self, target_date: date) -> Optional[date]:
        """找出 target_date 所在週（週一～週五）的第一個表定開市日；若整週休市回傳 None。"""
        open_days = self.trading_days_of_week(target_date)
        return open_days[0] if open_days else None

    def last_trading_day_of_week(self, target_date: date) -> Optional[date]:
        """找出 target_date 所在週（週一～週五）的最後一個表定開市日；若整週休市回傳 None。"""
        open_days = self.trading_days_of_week(target_date)
        return open_days[-1] if open_days else None

    def first_trading_day_of_month(self, target_date: date) -> Optional[date]:
        """找出 target_date 所在月份的第一個表定開市日。"""
        d = date(target_date.year, target_date.month, 1)
        while d.month == target_date.month:
            is_open, _ = self.is_scheduled_trading_day(d)
            if is_open:
                return d
            d += timedelta(days=1)
        return None

    def trading_days_of_week(self, target_date: date) -> list[date]:
        """列出 target_date 所在週（週一～週五）的所有表定開市日。"""
        monday = target_date - timedelta(days=target_date.weekday())
        result: list[date] = []
        for offset in range(5):
            day = monday + timedelta(days=offset)
            is_open, _ = self.is_scheduled_trading_day(day)
            if is_open:
                result.append(day)
        return result

    def evaluate(
        self,
        mode: str,
        target_date: date,
        verify_trading: bool = False,
    ) -> tuple[bool, str]:
        """依指定排程模式判斷是否應該執行排程。"""
        if mode == "trading-day":
            is_open, reason = self.is_scheduled_trading_day(target_date)
            if not is_open:
                return False, reason
            if verify_trading:
                verified, verify_reason = self.verify_actual_trading_day(target_date)
                if verified is False:
                    return False, verify_reason
                if verified is True:
                    return True, verify_reason
                return True, f"{reason}（{verify_reason}）"
            return True, reason

        if mode == "first-trading-day-of-week":
            is_open, reason = self.is_scheduled_trading_day(target_date)
            if not is_open:
                return False, f"{reason}，略過本週排程"
            first_day = self.first_trading_day_of_week(target_date)
            if first_day == target_date:
                return True, f"{target_date.isoformat()} 為本週第一個台股開市日，執行排程"
            return (
                False,
                f"{target_date.isoformat()} 非本週首個開市日（本週首個開市日為 {first_day.isoformat() if first_day else '無'}），略過排程",
            )

        if mode == "last-trading-day-of-week":
            is_open, reason = self.is_scheduled_trading_day(target_date)
            if not is_open:
                return False, f"{reason}，略過本週排程"
            last_day = self.last_trading_day_of_week(target_date)
            if last_day == target_date:
                return True, f"{target_date.isoformat()} 為本週最後一個台股開市日（休市日前），執行每週排程"
            return (
                False,
                f"{target_date.isoformat()} 非本週最後開市日（本週最後開市日為 {last_day.isoformat() if last_day else '無'}），略過排程",
            )

        if mode == "first-trading-day-of-month":
            is_open, reason = self.is_scheduled_trading_day(target_date)
            if not is_open:
                return False, f"{reason}，略過本月排程"
            first_day = self.first_trading_day_of_month(target_date)
            if first_day == target_date:
                return True, f"{target_date.isoformat()} 為本月第一個台股開市日，執行排程"
            return (
                False,
                f"{target_date.isoformat()} 非本月首個開市日（本月首個開市日為 {first_day.isoformat() if first_day else '無'}），略過排程",
            )

        if mode == "has-trading-day-this-week":
            monday = target_date - timedelta(days=target_date.weekday())
            friday = monday + timedelta(days=4)
            open_days = self.trading_days_of_week(target_date)
            if open_days:
                return (
                    True,
                    f"本週（{monday.isoformat()}～{friday.isoformat()}）共有 {len(open_days)} 個台股開市日（最後開市日 {open_days[-1].isoformat()}），執行每週排程",
                )
            return (
                False,
                f"本週（{monday.isoformat()}～{friday.isoformat()}）台股全週休市，無新交易與集保資料，略過排程",
            )

        raise ValueError(f"不支援的檢查模式: {mode}")


def write_github_outputs(should_run: bool, reason: str, mode: str, target_date: date) -> None:
    """輸出結果至 GitHub Actions $GITHUB_OUTPUT 與 $GITHUB_STEP_SUMMARY。"""
    val = "true" if should_run else "false"
    output_path = os.environ.get("GITHUB_OUTPUT")
    if output_path:
        safe_reason = reason.replace("\r", " ").replace("\n", " ")
        with open(output_path, "a", encoding="utf-8") as fh:
            fh.write(f"should_run={val}\n")
            fh.write(f"reason={safe_reason}\n")

    summary_path = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary_path:
        icon = "✅ 執行排程" if should_run else "⏭️ 略過排程"
        with open(summary_path, "a", encoding="utf-8") as fh:
            fh.write(f"### 台股開休市檢查：{icon}\n\n")
            fh.write(f"- **檢查日期（台灣時間）**：`{target_date.isoformat()}`\n")
            fh.write(f"- **檢查模式**：`{mode}`\n")
            fh.write(f"- **判定說明**：{reason}\n")


def main(argv: Optional[list[str]] = None) -> int:
    parser = argparse.ArgumentParser(description="台股開休市與排程執行條件檢查")
    parser.add_argument(
        "--mode",
        required=True,
        choices=[
            "trading-day",
            "first-trading-day-of-week",
            "last-trading-day-of-week",
            "first-trading-day-of-month",
            "has-trading-day-this-week",
        ],
        help="排程檢查模式",
    )
    parser.add_argument(
        "--date",
        default="",
        help="指定檢查日期 YYYY-MM-DD（預設為台灣時間今日）",
    )
    parser.add_argument(
        "--verify-trading",
        action="store_true",
        help="額外查詢證交所當日 FMTQIK / BFI82U，偵測颱風等突發休市（僅適用於 trading-day 盤後排程）",
    )
    parser.add_argument(
        "--github-output",
        action="store_true",
        help="將 should_run 與 reason 寫入 GITHUB_OUTPUT 與 GITHUB_STEP_SUMMARY",
    )
    args = parser.parse_args(argv)

    if args.date:
        target_date = datetime.strptime(args.date, "%Y-%m-%d").date()
    else:
        target_date = taipei_today()

    calendar = TWMarketCalendar()
    should_run, reason = calendar.evaluate(
        mode=args.mode,
        target_date=target_date,
        verify_trading=args.verify_trading,
    )

    status_label = "RUN" if should_run else "SKIP"
    print(f"[{status_label}] mode={args.mode} date={target_date.isoformat()} | {reason}")

    if args.github_output:
        write_github_outputs(should_run, reason, args.mode, target_date)

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
