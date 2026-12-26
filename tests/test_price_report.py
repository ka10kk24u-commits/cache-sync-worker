import io
import os
import sys
import tempfile
import unittest
from datetime import datetime, timezone, timedelta
from unittest.mock import patch

from openpyxl import load_workbook

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from price_report import PriceChangeTracker, HK_TZ
import monitor


def _make_pool(pid: int, name: str, price: float, rem: int = 500, total: int = 1000, real_roi: float = 65.0) -> dict:
    return {
        "id": pid,
        "name": name,
        "price": price,
        "rem": rem,
        "total": total,
        "min_unit": 15.0,
        "real_roi": real_roi,
        "real_delta_roi": 0.0,
        "real_ev": price * real_roi / 100.0,
        "hybrid_roi": real_roi + 5.0,
        "hybrid_delta_roi": 0.0,
        "hybrid_ev": price * (real_roi + 5.0) / 100.0,
        "roi": real_roi + 2.0,
        "delta_roi": 0.0,
        "ev": price * (real_roi + 2.0) / 100.0,
        "inflation_ratio": 1.1,
        "buyout_cost": rem * price,
        "buyout_real_net": rem * price * 0.5,
        "buyout_real_profit": -rem * price * 0.5,
        "buyout_hyb_net": rem * price * 0.6,
        "buyout_hyb_profit": -rem * price * 0.4,
        "unverified_cnt": 0,
        "unverified_pct": 0.0,
        "voucher_pct": 0.0,
        "coin_roi": 0.0,
        "eff_coin_cost": 1.0,
        "first_tag_rem": 5,
        "first_tag_total": 5,
        "first_tag_name": "一等獎",
        "top_str": "一等獎:5/5",
        "limit_str": "",
    }


class TestPriceReport(unittest.TestCase):
    def setUp(self):
        self.tmpdir = tempfile.TemporaryDirectory()
        self.hist_path = os.path.join(self.tmpdir.name, "price_changes.json")
        self.tracker = PriceChangeTracker(filepath=self.hist_path)

    def tearDown(self):
        self.tmpdir.cleanup()

    def test_small_drop_logged_without_alert(self):
        # 截圖案例：$89 -> $87 (-2.25%) 應記錄但不觸發 30% 警報
        d = "2026-12-26"
        ev = self.tracker.evaluate_drop_alert(49, 89.0, 87.0, threshold_pct=30.0, date_str=d)
        self.assertFalse(ev["should_alert"])
        self.assertAlmostEqual(ev["single_drop_pct"], 2.25, places=2)

        entry = self.tracker.record_price_change(
            49, "神獸降臨", 89.0, 87.0,
            rem=7329, total=8000, real_roi=62.7,
            alerted=ev["should_alert"],
            now_hk=datetime(2026, 12, 26, 14, 5, 0, tzinfo=HK_TZ),
        )
        self.assertIsNotNone(entry)
        self.assertEqual(entry["direction"], "降價")
        self.assertFalse(entry["alerted"])
        self.assertEqual(len(self.tracker.get_changes_for_date(d)), 1)

    def test_cumulative_drop_triggers_once_and_no_spam(self):
        d = "2026-12-26"
        t0 = datetime(2026, 12, 26, 10, 0, 0, tzinfo=HK_TZ)

        # 100 -> 85 (-15%): 不通知
        ev1 = self.tracker.evaluate_drop_alert(43, 100.0, 85.0, 30.0, d)
        self.assertFalse(ev1["should_alert"])
        self.tracker.record_price_change(43, "集結吧", 100.0, 85.0, alerted=False, now_hk=t0)

        # 85 -> 75 (當日累積 -25%): 不通知
        ev2 = self.tracker.evaluate_drop_alert(43, 85.0, 75.0, 30.0, d)
        self.assertFalse(ev2["should_alert"])
        self.tracker.record_price_change(43, "集結吧", 85.0, 75.0, alerted=False, now_hk=t0 + timedelta(hours=1))

        # 75 -> 69 (單次 -8%，但當日累積 -31% >= 30%): 觸發累積警報！
        ev3 = self.tracker.evaluate_drop_alert(43, 75.0, 69.0, 30.0, d)
        self.assertTrue(ev3["should_alert"])
        self.assertEqual(ev3["reason"], "cumulative")
        self.assertAlmostEqual(ev3["cum_drop_pct"], 31.0, places=2)
        self.tracker.record_price_change(
            43, "集結吧", 75.0, 69.0,
            alerted=True, alert_reason=ev3["reason"],
            now_hk=t0 + timedelta(hours=2),
        )

        # 69 -> 67 (當日累積雖為 -33%，但對上次警報價 69 只降 -2.9%): 不可再洗版！
        ev4 = self.tracker.evaluate_drop_alert(43, 69.0, 67.0, 30.0, d)
        self.assertFalse(ev4["should_alert"])
        self.assertTrue(ev4["has_prev_alert"])
        self.tracker.record_price_change(43, "集結吧", 69.0, 67.0, alerted=False, now_hk=t0 + timedelta(hours=3))

        # 67 -> 48 (對上次警報價 69 降了 -30.43% >= 30%): 再次觸發警報！
        ev5 = self.tracker.evaluate_drop_alert(43, 67.0, 48.0, 30.0, d)
        self.assertTrue(ev5["should_alert"])
        self.assertGreaterEqual(ev5["ref_drop_pct"], 30.0)

    def test_price_rise_never_triggers_drop_alert(self):
        d = "2026-12-26"
        ev = self.tracker.evaluate_drop_alert(50, 100.0, 150.0, 30.0, d)
        self.assertFalse(ev["should_alert"])
        entry = self.tracker.record_price_change(
            50, "龍之憤怒", 100.0, 150.0,
            now_hk=datetime(2026, 12, 26, 12, 0, 0, tzinfo=HK_TZ),
        )
        self.assertEqual(entry["direction"], "漲價")
        self.assertEqual(entry["pct"], 50.0)

    def test_daily_schedule_and_first_boot_guard(self):
        # 剛初始化在 2026-12-26 14:00，不應誤發 2026-12-25 空報表
        self.tracker.started_date = "2026-12-26"
        now_same_day = datetime(2026, 12, 26, 14, 0, 0, tzinfo=HK_TZ)
        self.assertIsNone(self.tracker.get_pending_report_date(now_same_day))

        # 隔天 00:04 HKT 還沒到 00:05
        self.assertIsNone(self.tracker.get_pending_report_date(datetime(2026, 12, 27, 0, 4, 59, tzinfo=HK_TZ)))

        # 隔天 00:05 HKT 觸發結算 2026-12-26
        self.assertEqual(
            self.tracker.get_pending_report_date(datetime(2026, 12, 27, 0, 5, 0, tzinfo=HK_TZ)),
            "2026-12-26",
        )

        # 標記已寄送後不再重複
        self.tracker.mark_report_sent("2026-12-26")
        self.assertIsNone(self.tracker.get_pending_report_date(datetime(2026, 12, 27, 0, 10, 0, tzinfo=HK_TZ)))

    def test_excel_generation_and_persistence(self):
        t_base = datetime(2026, 12, 26, 10, 0, 0, tzinfo=HK_TZ)
        self.tracker.record_price_change(
            49, "神獸降臨", 89.0, 87.0,
            rem=7329, total=8000, real_roi=62.7, hybrid_roi=73.8, nominal_roi=68.7,
            alerted=False, now_hk=t_base,
        )
        self.tracker.record_price_change(
            71, "PSA10爆擊", 200.0, 130.0,
            rem=100, total=500, real_roi=92.5, hybrid_roi=96.0, nominal_roi=94.0,
            alerted=True, alert_reason="both", now_hk=t_base + timedelta(minutes=30),
        )
        self.tracker.record_price_change(
            50, "龍之憤怒", 100.0, 110.0,
            rem=800, total=1000, real_roi=55.0, hybrid_roi=60.0, nominal_roi=58.0,
            alerted=False, now_hk=t_base + timedelta(hours=1),
        )
        self.assertTrue(self.tracker.save(now_hk=t_base))

        # 重新從磁碟載入確認持久化完整
        reloaded = PriceChangeTracker(filepath=self.hist_path)
        xlsx_bytes, summary = reloaded.build_daily_excel("2026-12-26", alert_threshold_pct=30.0)
        self.assertEqual(summary["total_changes"], 3)
        self.assertEqual(summary["pool_count"], 3)
        self.assertEqual(summary["dropped_pool_count"], 2)
        self.assertEqual(summary["risen_pool_count"], 1)
        self.assertEqual(summary["alert_events"], 1)
        self.assertEqual(summary["max_drop_pool"]["pool_id"], 71)

        wb = load_workbook(io.BytesIO(xlsx_bytes))
        self.assertEqual(wb.sheetnames, ["每日彙整", "變更明細"])
        ws1 = wb["每日彙整"]
        ws2 = wb["變更明細"]
        # 表頭 + 3 池；第 2 列應為跌幅最大之 #71 (-35%)
        self.assertEqual(ws1.max_row, 4)
        self.assertEqual(ws1.cell(row=2, column=2).value, 71)
        self.assertAlmostEqual(ws1.cell(row=2, column=9).value, -0.35, places=4)
        self.assertEqual(ws1.cell(row=2, column=11).value, "是 (1次)")
        self.assertEqual(ws2.max_row, 4)

    def test_monitor_integration_alert_and_excel_commands(self):
        orig_tracker = monitor.price_tracker
        orig_last_prices = dict(monitor.last_prices)
        orig_known = set(monitor.known_pool_ids)
        orig_active = set(monitor.active_pool_ids)
        orig_muted = set(monitor.MUTED_POOL_IDS)
        orig_alerted = dict(monitor.alerted_history)
        orig_drop_pct = monitor.PRICE_DROP_ALERT_PCT

        try:
            monitor.price_tracker = self.tracker
            monitor.PRICE_DROP_ALERT_PCT = 30.0
            monitor.MUTED_POOL_IDS = set()
            monitor.alerted_history = {}
            monitor.known_pool_ids = {49, 71}
            monitor.active_pool_ids = {49, 71}
            monitor.last_prices = {49: 89.0, 71: 200.0}

            sent_msgs = []
            sent_docs = []

            with patch.object(monitor, "send_tg", side_effect=lambda txt, **kw: sent_msgs.append(txt)), \
                 patch.object(monitor, "send_tg_document", side_effect=lambda b, fn, caption="", **kw: (sent_docs.append((fn, caption, len(b))), True)[1]), \
                 patch.object(monitor, "save_state", return_value=None):
                # 1. #49 降 2.25%（不通知），#71 降 35%（通知）
                p49 = _make_pool(49, "神獸降臨", 87.0, real_roi=62.7)
                p71 = _make_pool(71, "PSA10爆擊", 130.0, real_roi=70.0)
                changed = monitor.evaluate_pool_alerts([p49, p71])
                self.assertTrue(changed)
                self.assertEqual(len(sent_msgs), 1)
                self.assertIn("#71", sent_msgs[0])
                self.assertIn("大降價 ≥30%", sent_msgs[0])

                # 兩筆變更皆應寫入紀錄
                today_str = datetime.now(HK_TZ).strftime("%Y-%m-%d")
                self.assertEqual(len(self.tracker.get_changes_for_date(today_str)), 2)

                # 2. 測試 _extract_pool_sig 納入單抽價格
                _, _, sig_a = monitor._extract_pool_sig({"undrawn_count": 100, "updated_at": "t1", "card_draw_price": "89"})
                _, _, sig_b = monitor._extract_pool_sig({"undrawn_count": 100, "updated_at": "t1", "card_draw_price": "87"})
                self.assertNotEqual(sig_a, sig_b)

                # 3. 測試 /excel 指令立刻發送今日 xlsx
                reply = monitor.dispatch_tg_command("/excel", 0.0, 100.0, reply_to_message_id=99)
                self.assertEqual(reply, "")
                self.assertEqual(len(sent_docs), 1)
                self.assertEqual(sent_docs[0][0], f"lucku_price_changes_{today_str}.xlsx")
                self.assertGreater(sent_docs[0][2], 1000)

                # 4. 測試 /drop 指令動態調整門檻
                drop_reply = monitor.dispatch_tg_command("/drop 25", 0.0, 100.0)
                self.assertIn("25.0%", drop_reply)
                self.assertEqual(monitor.PRICE_DROP_ALERT_PCT, 25.0)

                # 5. 測試靜音池降價 50%：寫入紀錄但不發通知、不鎖定 alerted_ref
                monitor.MUTED_POOL_IDS.add(49)
                sent_before = len(sent_msgs)
                p49_crash = _make_pool(49, "神獸降臨", 40.0, real_roi=62.7)
                monitor.evaluate_pool_alerts([p49_crash])
                self.assertEqual(len(sent_msgs), sent_before)
                last_entry = self.tracker.get_changes_for_date(today_str)[-1]
                self.assertEqual(last_entry["pool_id"], 49)
                self.assertTrue(last_entry["muted"])
                self.assertFalse(last_entry["alerted"])
                self.assertNotIn("49", self.tracker.daily_drop_alerted_ref.get(today_str, {}))
        finally:
            monitor.price_tracker = orig_tracker
            monitor.last_prices = orig_last_prices
            monitor.known_pool_ids = orig_known
            monitor.active_pool_ids = orig_active
            monitor.MUTED_POOL_IDS = orig_muted
            monitor.alerted_history = orig_alerted
            monitor.PRICE_DROP_ALERT_PCT = orig_drop_pct

    def test_scheduled_daily_excel_retry_and_empty_day(self):
        orig_tracker = monitor.price_tracker
        try:
            monitor.price_tracker = self.tracker
            self.tracker.started_date = "2026-12-25"
            self.tracker.record_price_change(
                49, "神獸降臨", 100.0, 80.0,
                now_hk=datetime(2026, 12, 26, 15, 0, 0, tzinfo=HK_TZ),
            )
            t_sched = datetime(2026, 12, 27, 0, 5, 10, tzinfo=HK_TZ)

            # 首次傳檔失敗時不應標記已寄出，保留重試資格
            with patch.object(monitor, "send_tg_document", return_value=False), \
                 patch.object(monitor, "save_state", return_value=None):
                self.assertFalse(monitor.check_and_send_daily_price_excel(now_hk=t_sched))
                self.assertNotIn("2026-12-26", self.tracker.sent_report_dates)

            # 重試成功後應標記已寄出，再次呼叫不重複發送
            docs = []
            with patch.object(monitor, "send_tg_document", side_effect=lambda b, fn, caption="", **kw: (docs.append(fn), True)[1]), \
                 patch.object(monitor, "save_state", return_value=None):
                self.assertTrue(monitor.check_and_send_daily_price_excel(now_hk=t_sched))
                self.assertIn("2026-12-26", self.tracker.sent_report_dates)
                self.assertEqual(docs, ["lucku_price_changes_2026-12-26.xlsx"])
                self.assertFalse(monitor.check_and_send_daily_price_excel(now_hk=t_sched))

            # 無價格變動之日期（2026-12-27）在 2026-12-28 00:05 改發文字摘要並標記已結算
            msgs = []
            with patch.object(monitor, "send_tg", side_effect=lambda txt, **kw: msgs.append(txt)), \
                 patch.object(monitor, "save_state", return_value=None):
                t_next = datetime(2026, 12, 28, 0, 5, 0, tzinfo=HK_TZ)
                self.assertTrue(monitor.check_and_send_daily_price_excel(now_hk=t_next))
                self.assertIn("2026-12-27", self.tracker.sent_report_dates)
                self.assertEqual(len(msgs), 1)
                self.assertIn("0 筆", msgs[0])
        finally:
            monitor.price_tracker = orig_tracker


if __name__ == "__main__":
    unittest.main()
