"""Unit tests for python/check_tw_market.py using real TWSE 2025/2026/2027 payloads."""

from __future__ import annotations

import os
import tempfile
import unittest
from datetime import date, datetime

import check_tw_market as mod


# 節錄自臺灣證券交易所真實回傳格式（114 / 115 / 116 年）
RWD_2025 = {
    "stat": "ok",
    "date": "20250101",
    "title": "114 年市場開休市日期",
    "fields": ["日期", "名稱", "說明"],
    "queryYear": 2025,
    "data": [
        ["2025-01-01", "中華民國開國紀念日", "依規定放假1日。"],
        ["2025-01-02", "國曆新年開始交易日", "國曆新年開始交易。"],
        ["2025-01-22", "農曆春節前最後交易日", "農曆春節前最後交易。"],
        ["2025-01-23", "市場無交易，僅辦理結算交割作業", ""],
        ["2025-01-24", "市場無交易，僅辦理結算交割作業", ""],
        [
            "2025-01-27",
            "農曆除夕前一日",
            "1月27日（星期一）調整放假，於2月8日（星期六）補行上班，但不交易亦不交割。",
        ],
        ["2025-01-28", "農曆除夕", "依規定放假1日。"],
        ["2025-01-29", "農曆春節", "依規定於1月29日至1月31日放假3日。"],
        ["2025-01-30", "農曆春節", "依規定於1月29日至1月31日放假3日。"],
        ["2025-01-31", "農曆春節", "依規定於1月29日至1月31日放假3日。"],
        ["2025-02-03", "農曆春節後開始交易日", "農曆春節後開始交易。"],
        ["2025-12-25", "行憲紀念日", "依規定放假1日。"],
    ],
}

RWD_2026 = {
    "stat": "ok",
    "date": "20260101",
    "title": "115 年市場開休市日期",
    "fields": ["日期", "名稱", "說明"],
    "queryYear": 2026,
    "data": [
        ["2026-01-01", "中華民國開國紀念日", "依規定放假1日。"],
        ["2026-01-02", "國曆新年開始交易日", "國曆新年開始交易。"],
        ["2026-02-11", "農曆春節前最後交易日", "農曆春節前最後交易。\r\n"],
        ["2026-02-12", "市場無交易，僅辦理結算交割作業", ""],
        ["2026-02-13", "市場無交易，僅辦理結算交割作業", ""],
        ["2026-02-15", "農曆除夕及春節", "依規定放假。"],
        ["2026-02-16", "農曆除夕及春節", "依規定放假。"],
        ["2026-02-17", "農曆除夕及春節", "依規定放假。"],
        ["2026-02-18", "農曆除夕及春節", "依規定放假。"],
        ["2026-02-19", "農曆除夕及春節", "依規定放假。"],
        ["2026-02-20", "農曆除夕及春節", "依規定放假。"],
        ["2026-02-23", "農曆春節後開始交易日", "農曆春節後開始交易。"],
        ["2026-02-27", "和平紀念日", "補假。"],
        ["2026-02-28", "和平紀念日", "依規定放假1日。"],
        ["2026-04-03", "兒童節及民族掃墓節", "補假。"],
        ["2026-04-04", "兒童節及民族掃墓節", "依規定放假1日。"],
        ["2026-04-05", "兒童節及民族掃墓節", "依規定放假1日。"],
        ["2026-04-06", "兒童節及民族掃墓節", "補假。"],
        ["2026-05-01", "勞動節", "依規定放假1日。"],
        ["2026-06-19", "端午節", "依規定放假1日。"],
        ["2026-09-25", "中秋節", "依規定放假1日。"],
        ["2026-09-28", "孔子誕辰紀念日/ 教師節", "依規定放假1日。"],
        ["2026-10-09", "國慶日", "補假。"],
        ["2026-10-10", "國慶日", "依規定放假1日。"],
        ["2026-10-25", "臺灣光復暨金門古寧頭大捷紀念日", "依規定放假1日。"],
        ["2026-10-26", "臺灣光復暨金門古寧頭大捷紀念日", "補假。"],
        ["2026-12-25", "行憲紀念日", "依規定放假1日。"],
    ],
}

RWD_2027 = {
    "stat": "ok",
    "date": "20270101",
    "title": "116 年市場開休市日期",
    "fields": ["日期", "名稱", "說明"],
    "queryYear": 2027,
    "data": [
        ["2027-01-01", "中華民國開國紀念日", "依規定放假1日。"],
        ["2027-01-04", "國曆新年開始交易日", "國曆新年開始交易。"],
        [
            "2027-02-01",
            "農曆春節前最後交易日",
            "農曆春節前最後交易。\r\n2月2日及2月3日市場無交易，僅辦理結算交割作業。\r\n",
        ],
        ["2027-02-02", "市場無交易，僅辦理結算交割作業。", ""],
        ["2027-02-03", "市場無交易，僅辦理結算交割作業。", ""],
        ["2027-02-04", "農曆除夕及春節", "依規定放假7日。"],
        ["2027-02-05", "農曆除夕及春節", "依規定放假7日。"],
        ["2027-02-06", "農曆除夕及春節", "依規定放假7日。"],
        ["2027-02-07", "農曆除夕及春節", "依規定放假7日。"],
        ["2027-02-08", "農曆除夕及春節", "依規定放假7日。"],
        ["2027-02-09", "農曆除夕及春節", "依規定放假7日。"],
        ["2027-02-10", "農曆除夕及春節", "依規定放假7日。"],
        ["2027-02-11", "農曆春節後開始交易日", "農曆春節後開始交易。"],
        ["2027-02-28", "和平紀念日", "依規定放假1日。"],
        ["2027-03-01", "和平紀念日", "補假1日。"],
        ["2027-12-31", "117年中華民國開國紀念日", "補假1日。"],
    ],
}

OPENAPI_2027 = [
    {"Name": "中華民國開國紀念日", "Date": "1160101", "Weekday": "五", "Description": "依規定放假1日。"},
    {"Name": "國曆新年開始交易日", "Date": "1160104", "Weekday": "一", "Description": "國曆新年開始交易。"},
    {
        "Name": "農曆春節前最後交易日",
        "Date": "1160201",
        "Weekday": "一",
        "Description": "農曆春節前最後交易。<br>2月2日及2月3日市場無交易，僅辦理結算交割作業。<br>",
    },
    {"Name": "市場無交易，僅辦理結算交割作業。", "Date": "1160202", "Weekday": "二", "Description": ""},
    {"Name": "農曆春節後開始交易日", "Date": "1160211", "Weekday": "四", "Description": "農曆春節後開始交易。"},
]


def make_mock_fetcher(extra_routes=None):
    routes = {
        mod.TWSE_HOLIDAY_RWD_URL.format(year=2025): RWD_2025,
        mod.TWSE_HOLIDAY_RWD_URL.format(year=2026): RWD_2026,
        mod.TWSE_HOLIDAY_RWD_URL.format(year=2027): RWD_2027,
        mod.TWSE_HOLIDAY_OPENAPI_URL: OPENAPI_2027,
    }
    if extra_routes:
        routes.update(extra_routes)

    def _fetch(url: str):
        if url not in routes:
            raise RuntimeError(f"Unmocked URL: {url}")
        val = routes[url]
        if isinstance(val, Exception):
            raise val
        return val

    return _fetch


class TestTWMarketCalendar(unittest.TestCase):
    def test_parse_twse_date_formats(self):
        self.assertEqual(mod.parse_twse_date("2026-12-25"), date(2026, 12, 25))
        self.assertEqual(mod.parse_twse_date("2026/12/25"), date(2026, 12, 25))
        self.assertEqual(mod.parse_twse_date("20261225"), date(2026, 12, 25))
        self.assertEqual(mod.parse_twse_date("1160101"), date(2027, 1, 1))
        self.assertEqual(mod.parse_twse_date("115/12/25"), date(2026, 12, 25))
        self.assertIsNone(mod.parse_twse_date(""))
        self.assertIsNone(mod.parse_twse_date("invalid"))

    def test_entry_classification(self):
        self.assertFalse(mod.is_closed_schedule_entry("國曆新年開始交易日", "國曆新年開始交易。"))
        self.assertFalse(
            mod.is_closed_schedule_entry(
                "農曆春節前最後交易日",
                "農曆春節前最後交易。\r\n2月2日及2月3日市場無交易，僅辦理結算交割作業。\r\n",
            )
        )
        self.assertFalse(mod.is_closed_schedule_entry("農曆春節後開始交易日", "農曆春節後開始交易。"))
        self.assertTrue(mod.is_closed_schedule_entry("市場無交易，僅辦理結算交割作業。", ""))
        self.assertTrue(mod.is_closed_schedule_entry("行憲紀念日", "依規定放假1日。"))
        self.assertTrue(mod.is_closed_schedule_entry("117年中華民國開國紀念日", "補假1日。"))

    def test_openapi_fallback_and_year_guard(self):
        # 2027 RWD 失敗時應成功改用 OpenAPI 116 年資料
        cal = mod.TWMarketCalendar(
            fetcher=make_mock_fetcher(
                {mod.TWSE_HOLIDAY_RWD_URL.format(year=2027): RuntimeError("timeout")}
            )
        )
        self.assertFalse(cal.is_scheduled_trading_day(date(2027, 1, 1))[0])
        self.assertTrue(cal.is_scheduled_trading_day(date(2027, 1, 4))[0])
        self.assertTrue(cal.is_scheduled_trading_day(date(2027, 2, 1))[0])
        self.assertFalse(cal.is_scheduled_trading_day(date(2027, 2, 2))[0])
        self.assertTrue(cal.is_scheduled_trading_day(date(2027, 2, 11))[0])

        # OpenAPI 已切換為 2027 時查詢 2026 不可誤判為 2026 零休市（from_api 須為 False）
        cal_2026_fail = mod.TWMarketCalendar(
            fetcher=make_mock_fetcher(
                {mod.TWSE_HOLIDAY_RWD_URL.format(year=2026): RuntimeError("timeout")}
            )
        )
        holidays, from_api = cal_2026_fail.get_holidays(2026)
        self.assertEqual(holidays, {})
        self.assertFalse(from_api)

    def test_trading_day_mode(self):
        cal = mod.TWMarketCalendar(fetcher=make_mock_fetcher())
        # 一般平日開市
        self.assertTrue(cal.evaluate("trading-day", date(2026, 12, 24))[0])
        # 國定假日（行憲紀念日）
        self.assertFalse(cal.evaluate("trading-day", date(2026, 12, 25))[0])
        # 週末（含 2025-02-08 補班週六亦不開市）
        self.assertFalse(cal.evaluate("trading-day", date(2026, 12, 26))[0])
        self.assertFalse(cal.evaluate("trading-day", date(2025, 2, 8))[0])
        # 市場無交易僅結算交割日
        self.assertFalse(cal.evaluate("trading-day", date(2026, 2, 12))[0])
        self.assertFalse(cal.evaluate("trading-day", date(2026, 2, 13))[0])
        # 農曆春節前最後交易日與開紅盤日皆須開市
        self.assertTrue(cal.evaluate("trading-day", date(2026, 2, 11))[0])
        self.assertTrue(cal.evaluate("trading-day", date(2026, 2, 23))[0])
        self.assertTrue(cal.evaluate("trading-day", date(2027, 2, 1))[0])
        # 2027-12-31 跨年補假
        self.assertFalse(cal.evaluate("trading-day", date(2027, 12, 31))[0])

    def test_verify_trading_typhoon_closure(self):
        typhoon_day = date(2026, 7, 22)  # 平日，非表定休市
        fmtqik_url = mod.TWSE_FMTQIK_URL.format(yyyymmdd="20260722")
        bfi82u_url = mod.TWSE_BFI82U_URL.format(yyyymmdd="20260722")

        # 情境 A：颱風休市 — FMTQIK 與 BFI82U 均正常回傳但沒有 115/07/22
        cal_typhoon = mod.TWMarketCalendar(
            fetcher=make_mock_fetcher(
                {
                    fmtqik_url: {"stat": "OK", "data": [["115/07/20", "1"], ["115/07/21", "2"]]},
                    bfi82u_url: {"stat": "很抱歉，沒有符合條件的資料!"},
                }
            ),
            now_func=lambda: datetime(2026, 7, 22, 15, 5, tzinfo=mod.TAIPEI_TZ),
        )
        ok, reason = cal_typhoon.evaluate("trading-day", typhoon_day, verify_trading=True)
        self.assertFalse(ok)
        self.assertIn("臨時休市", reason)

        # 情境 B：正常開市 — FMTQIK 已有當日資料
        cal_open = mod.TWMarketCalendar(
            fetcher=make_mock_fetcher(
                {
                    fmtqik_url: {"stat": "OK", "data": [["115/07/21", "1"], ["115/07/22", "2"]]},
                }
            ),
            now_func=lambda: datetime(2026, 7, 22, 15, 5, tzinfo=mod.TAIPEI_TZ),
        )
        self.assertTrue(cal_open.evaluate("trading-day", typhoon_day, verify_trading=True)[0])

        # 情境 C：網路故障時保守放行（fail-open）
        cal_net_err = mod.TWMarketCalendar(
            fetcher=make_mock_fetcher(
                {
                    fmtqik_url: RuntimeError("network down"),
                    bfi82u_url: RuntimeError("network down"),
                }
            ),
            now_func=lambda: datetime(2026, 7, 22, 15, 5, tzinfo=mod.TAIPEI_TZ),
        )
        self.assertTrue(cal_net_err.evaluate("trading-day", typhoon_day, verify_trading=True)[0])

        # 情境 D：盤中尚未 14:30 時不誤判
        cal_intraday = mod.TWMarketCalendar(
            fetcher=make_mock_fetcher(
                {
                    fmtqik_url: {"stat": "OK", "data": [["115/07/21", "1"]]},
                    bfi82u_url: {"stat": "很抱歉，沒有符合條件的資料!"},
                }
            ),
            now_func=lambda: datetime(2026, 7, 22, 12, 0, tzinfo=mod.TAIPEI_TZ),
        )
        self.assertTrue(cal_intraday.evaluate("trading-day", typhoon_day, verify_trading=True)[0])

    def test_first_trading_day_of_week(self):
        cal = mod.TWMarketCalendar(fetcher=make_mock_fetcher())
        # 一般週：週一執行、週二～五略過
        self.assertTrue(cal.evaluate("first-trading-day-of-week", date(2026, 12, 21))[0])
        self.assertFalse(cal.evaluate("first-trading-day-of-week", date(2026, 12, 22))[0])
        self.assertFalse(cal.evaluate("first-trading-day-of-week", date(2026, 12, 25))[0])

        # 週一遇清明補假（2026-04-06）：週一略過、自動順延至週二 2026-04-07
        self.assertFalse(cal.evaluate("first-trading-day-of-week", date(2026, 4, 6))[0])
        self.assertTrue(cal.evaluate("first-trading-day-of-week", date(2026, 4, 7))[0])
        self.assertFalse(cal.evaluate("first-trading-day-of-week", date(2026, 4, 8))[0])

        # 春節全週休市（2026-02-16～20）：整週五天皆略過
        for day in range(16, 21):
            self.assertFalse(cal.evaluate("first-trading-day-of-week", date(2026, 2, day))[0])

        # 2027 春節後半週（週一～三休市，週四 2027-02-11 開紅盤執行）
        self.assertFalse(cal.evaluate("first-trading-day-of-week", date(2027, 2, 10))[0])
        self.assertTrue(cal.evaluate("first-trading-day-of-week", date(2027, 2, 11))[0])
        self.assertFalse(cal.evaluate("first-trading-day-of-week", date(2027, 2, 12))[0])

        # 跨年週（2025-12-29 週一 ～ 2026-01-02 週五）
        self.assertTrue(cal.evaluate("first-trading-day-of-week", date(2025, 12, 29))[0])
        self.assertFalse(cal.evaluate("first-trading-day-of-week", date(2026, 1, 2))[0])

    def test_last_trading_day_of_week(self):
        cal = mod.TWMarketCalendar(fetcher=make_mock_fetcher())
        # 一般週（2026-12-14 週一 ～ 2026-12-18 週五）：僅週五執行
        self.assertFalse(cal.evaluate("last-trading-day-of-week", date(2026, 12, 17))[0])
        self.assertTrue(cal.evaluate("last-trading-day-of-week", date(2026, 12, 18))[0])

        # 週五休市（2026-12-25 行憲紀念日）：自動提前於週四 2026-12-24 執行
        self.assertFalse(cal.evaluate("last-trading-day-of-week", date(2026, 12, 23))[0])
        self.assertTrue(cal.evaluate("last-trading-day-of-week", date(2026, 12, 24))[0])
        self.assertFalse(cal.evaluate("last-trading-day-of-week", date(2026, 12, 25))[0])

        # 週四、五皆休市（2026-02-12～13 僅結算交割）：自動提前於週三 2026-02-11 封關日執行
        self.assertFalse(cal.evaluate("last-trading-day-of-week", date(2026, 2, 10))[0])
        self.assertTrue(cal.evaluate("last-trading-day-of-week", date(2026, 2, 11))[0])
        self.assertFalse(cal.evaluate("last-trading-day-of-week", date(2026, 2, 12))[0])
        self.assertFalse(cal.evaluate("last-trading-day-of-week", date(2026, 2, 13))[0])

        # 2027 春節前半週（僅週一 2027-02-01 開市）：週一即執行，週二～五略過
        self.assertTrue(cal.evaluate("last-trading-day-of-week", date(2027, 2, 1))[0])
        self.assertFalse(cal.evaluate("last-trading-day-of-week", date(2027, 2, 2))[0])

        # 春節全週休市（2026-02-16～20）：整週五天皆略過
        for day in range(16, 21):
            self.assertFalse(cal.evaluate("last-trading-day-of-week", date(2026, 2, day))[0])

        # 跨年週（2026-12-28 週一 ～ 2027-01-01 週五元旦休市）：自動提前於週四 2026-12-31 執行
        self.assertFalse(cal.evaluate("last-trading-day-of-week", date(2026, 12, 30))[0])
        self.assertTrue(cal.evaluate("last-trading-day-of-week", date(2026, 12, 31))[0])
        self.assertFalse(cal.evaluate("last-trading-day-of-week", date(2027, 1, 1))[0])

    def test_first_trading_day_of_month(self):
        cal = mod.TWMarketCalendar(fetcher=make_mock_fetcher())
        # 2026-01：1/1 元旦休市，1/2（五）為首個開市日
        self.assertFalse(cal.evaluate("first-trading-day-of-month", date(2026, 1, 1))[0])
        self.assertTrue(cal.evaluate("first-trading-day-of-month", date(2026, 1, 2))[0])
        self.assertFalse(cal.evaluate("first-trading-day-of-month", date(2026, 1, 5))[0])

        # 2026-05：5/1 勞動節、5/2-3 週末，5/4（一）為首個開市日
        self.assertFalse(cal.evaluate("first-trading-day-of-month", date(2026, 5, 1))[0])
        self.assertFalse(cal.evaluate("first-trading-day-of-month", date(2026, 5, 2))[0])
        self.assertTrue(cal.evaluate("first-trading-day-of-month", date(2026, 5, 4))[0])

        # 2026-08：8/1-2 週末，8/3（一）為首個開市日
        self.assertFalse(cal.evaluate("first-trading-day-of-month", date(2026, 8, 1))[0])
        self.assertTrue(cal.evaluate("first-trading-day-of-month", date(2026, 8, 3))[0])

        # 2027-02：2/1（農曆春節前最後交易日）即為首個開市日
        self.assertTrue(cal.evaluate("first-trading-day-of-month", date(2027, 2, 1))[0])
        self.assertFalse(cal.evaluate("first-trading-day-of-month", date(2027, 2, 11))[0])

        # 2027-03：3/1 和平紀念日補假，3/2（二）為首個開市日
        self.assertFalse(cal.evaluate("first-trading-day-of-month", date(2027, 3, 1))[0])
        self.assertTrue(cal.evaluate("first-trading-day-of-month", date(2027, 3, 2))[0])

    def test_has_trading_day_this_week(self):
        cal = mod.TWMarketCalendar(fetcher=make_mock_fetcher())
        # 2026-12-26（週六）：週五 12/25 休市，但週一～四有交易 -> 執行
        self.assertTrue(cal.evaluate("has-trading-day-this-week", date(2026, 12, 26))[0])
        # 2026-02-21（週六）：春節全週（2/16～2/20）休市 -> 略過
        self.assertFalse(cal.evaluate("has-trading-day-this-week", date(2026, 2, 21))[0])
        # 2026-02-14（週六）：2/9～2/11 有交易 -> 執行
        self.assertTrue(cal.evaluate("has-trading-day-this-week", date(2026, 2, 14))[0])
        # 2027-02-06（週六）：僅 2/1 最後交易日開市 -> 執行
        self.assertTrue(cal.evaluate("has-trading-day-this-week", date(2027, 2, 6))[0])
        # 2027-01-02（週六）：跨年週（2026-12-28～31 開市，2027-01-01 休市） -> 執行
        self.assertTrue(cal.evaluate("has-trading-day-this-week", date(2027, 1, 2))[0])

    def test_github_outputs(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            out_file = os.path.join(tmpdir, "github_output.txt")
            sum_file = os.path.join(tmpdir, "github_summary.md")
            old_out = os.environ.get("GITHUB_OUTPUT")
            old_sum = os.environ.get("GITHUB_STEP_SUMMARY")
            try:
                os.environ["GITHUB_OUTPUT"] = out_file
                os.environ["GITHUB_STEP_SUMMARY"] = sum_file
                mod.write_github_outputs(False, "2026-12-25 為台股休市日（行憲紀念日）", "trading-day", date(2026, 12, 25))
            finally:
                if old_out is None:
                    os.environ.pop("GITHUB_OUTPUT", None)
                else:
                    os.environ["GITHUB_OUTPUT"] = old_out
                if old_sum is None:
                    os.environ.pop("GITHUB_STEP_SUMMARY", None)
                else:
                    os.environ["GITHUB_STEP_SUMMARY"] = old_sum

            with open(out_file, encoding="utf-8") as fh:
                content = fh.read()
            self.assertIn("should_run=false\n", content)
            self.assertIn("reason=2026-12-25 為台股休市日（行憲紀念日）\n", content)

            with open(sum_file, encoding="utf-8") as fh:
                summary = fh.read()
            self.assertIn("略過排程", summary)
            self.assertIn("2026-12-25", summary)


if __name__ == "__main__":
    unittest.main(verbosity=2)
