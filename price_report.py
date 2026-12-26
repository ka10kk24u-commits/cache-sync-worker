import io
import os
import json
import math
import unicodedata
from datetime import datetime, timezone, timedelta

from openpyxl import Workbook
from openpyxl.styles import Font, PatternFill, Alignment, Border, Side
from openpyxl.utils import get_column_letter


PRICE_HISTORY_FILE = "price_changes.json"
HK_TZ = timezone(timedelta(hours=8))
DEFAULT_RETENTION_DAYS = 30
DAILY_REPORT_HOUR = 0
DAILY_REPORT_MINUTE = 5


def _safe_float(val, default: float = 0.0) -> float:
    try:
        if val is None or isinstance(val, bool):
            return default
        v = float(val)
        return v if math.isfinite(v) else default
    except (TypeError, ValueError):
        return default


def _display_width(text) -> int:
    """估算含中文字元之 Excel 欄寬"""
    s = str(text or "")
    width = 0
    for ch in s:
        if unicodedata.east_asian_width(ch) in ("W", "F"):
            width += 2
        else:
            width += 1
    return width


class PriceChangeTracker:
    """
    管理卡池單抽價格變動紀錄、單次/當日累積跌幅通知判定與每日 Excel 報表產出。
    跨班次資料持久化於 price_changes.json，並自動清理過期紀錄。
    """

    def __init__(self, filepath: str = PRICE_HISTORY_FILE, retention_days: int = DEFAULT_RETENTION_DAYS):
        self.filepath = filepath
        self.retention_days = max(7, int(retention_days))
        self.started_date: str = ""
        self.daily_open_prices: dict[str, dict[str, float]] = {}
        self.daily_drop_alerted_ref: dict[str, dict[str, float]] = {}
        self.sent_report_dates: list[str] = []
        self.changes: list[dict] = []
        self.dirty: bool = False
        self.load()

    def load(self) -> None:
        today_str = datetime.now(HK_TZ).strftime("%Y-%m-%d")
        if os.path.exists(self.filepath):
            try:
                with open(self.filepath, "r", encoding="utf-8") as f:
                    data = json.load(f)
                if isinstance(data, dict):
                    self.started_date = str(data.get("started_date") or "").strip() or today_str
                    raw_open = data.get("daily_open_prices")
                    if isinstance(raw_open, dict):
                        self.daily_open_prices = {
                            str(d): {
                                str(pid): round(_safe_float(px, 0.0), 2)
                                for pid, px in (pmap.items() if isinstance(pmap, dict) else [])
                                if _safe_float(px, 0.0) > 0
                            }
                            for d, pmap in raw_open.items()
                        }
                    raw_ref = data.get("daily_drop_alerted_ref")
                    if isinstance(raw_ref, dict):
                        self.daily_drop_alerted_ref = {
                            str(d): {
                                str(pid): round(_safe_float(px, 0.0), 2)
                                for pid, px in (pmap.items() if isinstance(pmap, dict) else [])
                                if _safe_float(px, 0.0) > 0
                            }
                            for d, pmap in raw_ref.items()
                        }
                    raw_sent = data.get("sent_report_dates")
                    if isinstance(raw_sent, list):
                        self.sent_report_dates = sorted({str(d).strip() for d in raw_sent if str(d).strip()})
                    raw_changes = data.get("changes")
                    if isinstance(raw_changes, list):
                        self.changes = [c for c in raw_changes if isinstance(c, dict)]
                    self.dirty = False
                    return
            except Exception:
                pass

        # 首次初始化：記錄啟動日期，避免上線當天下午誤發昨日空報表
        self.started_date = today_str
        self.daily_open_prices = {}
        self.daily_drop_alerted_ref = {}
        self.sent_report_dates = []
        self.changes = []
        self.dirty = True

    def prune_old_data(self, now_hk: datetime | None = None) -> bool:
        now_dt = now_hk or datetime.now(HK_TZ)
        cutoff = (now_dt - timedelta(days=self.retention_days)).strftime("%Y-%m-%d")
        changed = False

        for d in list(self.daily_open_prices.keys()):
            if d < cutoff:
                del self.daily_open_prices[d]
                changed = True

        for d in list(self.daily_drop_alerted_ref.keys()):
            if d < cutoff:
                del self.daily_drop_alerted_ref[d]
                changed = True

        sent_cutoff = (now_dt - timedelta(days=max(self.retention_days, 60))).strftime("%Y-%m-%d")
        new_sent = [d for d in self.sent_report_dates if d >= sent_cutoff]
        if len(new_sent) != len(self.sent_report_dates):
            self.sent_report_dates = new_sent
            changed = True

        new_changes = [c for c in self.changes if str(c.get("date") or "") >= cutoff]
        if len(new_changes) != len(self.changes):
            self.changes = new_changes
            changed = True

        if changed:
            self.dirty = True
        return changed

    def save(self, now_hk: datetime | None = None) -> bool:
        self.prune_old_data(now_hk=now_hk)
        payload = {
            "started_date": self.started_date,
            "daily_open_prices": {
                d: {str(k): round(float(v), 2) for k, v in sorted(pmap.items(), key=lambda x: int(x[0]) if str(x[0]).isdigit() else 0)}
                for d, pmap in sorted(self.daily_open_prices.items())
            },
            "daily_drop_alerted_ref": {
                d: {str(k): round(float(v), 2) for k, v in sorted(pmap.items(), key=lambda x: int(x[0]) if str(x[0]).isdigit() else 0)}
                for d, pmap in sorted(self.daily_drop_alerted_ref.items())
            },
            "sent_report_dates": sorted(set(self.sent_report_dates)),
            "changes": self.changes,
        }
        try:
            tmp_path = f"{self.filepath}.tmp"
            with open(tmp_path, "w", encoding="utf-8") as f:
                json.dump(payload, f, indent=2, ensure_ascii=False, allow_nan=False)
            os.replace(tmp_path, self.filepath)
            self.dirty = False
            return True
        except Exception:
            return False

    def ensure_day_open(self, date_str: str, pool_id: int, base_price: float) -> float:
        """確保當日開盤基準價已記錄；若已有則沿用原基準價"""
        px = round(_safe_float(base_price, 0.0), 2)
        if px <= 0:
            return 0.0
        day_map = self.daily_open_prices.setdefault(date_str, {})
        pid_key = str(int(pool_id))
        if pid_key not in day_map:
            day_map[pid_key] = px
            self.dirty = True
        return float(day_map[pid_key])

    def evaluate_drop_alert(
        self,
        pool_id: int,
        prev_price: float,
        cur_price: float,
        threshold_pct: float = 30.0,
        date_str: str | None = None,
        dry_run: bool = False,
    ) -> dict:
        """
        評估單抽價格是否觸發降價通知：
        - 涵蓋「單次跌幅 >= threshold_pct」或「相對當日基準/上次通知價之累積跌幅 >= threshold_pct」
        - 同一池當日觸發過通知後，改以上次通知價作為新參考基準，避免跌破 30% 後微降 $1 持續洗版
        """
        d_str = date_str or datetime.now(HK_TZ).strftime("%Y-%m-%d")
        prev_p = _safe_float(prev_price, 0.0)
        cur_p = _safe_float(cur_price, 0.0)
        th = max(0.1, _safe_float(threshold_pct, 30.0))

        pid_key = str(int(pool_id))
        day_map = self.daily_open_prices.get(d_str) or {}
        if pid_key in day_map and _safe_float(day_map[pid_key], 0.0) > 0:
            day_open = float(day_map[pid_key])
        elif prev_p > 0:
            day_open = round(prev_p, 2)
            if not dry_run:
                self.ensure_day_open(d_str, pool_id, day_open)
        else:
            day_open = round(cur_p, 2)

        ref_map = self.daily_drop_alerted_ref.get(d_str) or {}
        has_prev_alert = pid_key in ref_map and _safe_float(ref_map[pid_key], 0.0) > 0
        alert_ref = float(ref_map[pid_key]) if has_prev_alert else day_open

        single_drop_pct = ((prev_p - cur_p) / prev_p * 100.0) if (prev_p > 0 and cur_p > 0) else 0.0
        cum_drop_pct = ((day_open - cur_p) / day_open * 100.0) if (day_open > 0 and cur_p > 0) else 0.0
        ref_drop_pct = ((alert_ref - cur_p) / alert_ref * 100.0) if (alert_ref > 0 and cur_p > 0) else 0.0

        is_decrease = (prev_p > 0 and cur_p > 0 and cur_p < prev_p - 1e-6)
        hit_single = is_decrease and (single_drop_pct + 1e-9 >= th)
        hit_cum = is_decrease and (ref_drop_pct + 1e-9 >= th)
        should_alert = hit_single or hit_cum

        if hit_single and hit_cum:
            reason = "both"
        elif hit_single:
            reason = "single"
        elif hit_cum:
            reason = "cumulative"
        else:
            reason = ""

        return {
            "should_alert": should_alert,
            "reason": reason,
            "single_drop_pct": round(single_drop_pct, 2),
            "cum_drop_pct": round(cum_drop_pct, 2),
            "ref_drop_pct": round(ref_drop_pct, 2),
            "day_open": round(day_open, 2),
            "alert_ref": round(alert_ref, 2),
            "has_prev_alert": has_prev_alert,
        }

    def record_price_change(
        self,
        pool_id: int,
        pool_name: str,
        old_price: float,
        new_price: float,
        *,
        rem: int = 0,
        total: int = 0,
        real_roi: float = 0.0,
        hybrid_roi: float = 0.0,
        nominal_roi: float = 0.0,
        muted: bool = False,
        alerted: bool = False,
        alert_reason: str = "",
        now_hk: datetime | None = None,
    ) -> dict | None:
        old_p = round(_safe_float(old_price, 0.0), 2)
        new_p = round(_safe_float(new_price, 0.0), 2)
        if old_p <= 0 or new_p <= 0 or abs(new_p - old_p) < 0.01:
            return None

        now_dt = now_hk or datetime.now(HK_TZ)
        date_str = now_dt.strftime("%Y-%m-%d")
        ts_str = now_dt.strftime("%Y-%m-%d %H:%M:%S")

        day_open = self.ensure_day_open(date_str, pool_id, old_p)
        diff = round(new_p - old_p, 2)
        pct = round((new_p - old_p) / old_p * 100.0, 2)
        day_cum_pct = round((new_p - day_open) / day_open * 100.0, 2) if day_open > 0 else pct
        direction = "降價" if new_p < old_p else "漲價"

        entry = {
            "ts": ts_str,
            "date": date_str,
            "pool_id": int(pool_id),
            "pool_name": str(pool_name or f"Pool #{pool_id}").strip(),
            "old_price": old_p,
            "new_price": new_p,
            "diff": diff,
            "pct": pct,
            "day_open_price": round(day_open, 2),
            "day_cum_pct": day_cum_pct,
            "direction": direction,
            "rem": int(rem),
            "total": int(total),
            "real_roi": round(_safe_float(real_roi, 0.0), 1),
            "hybrid_roi": round(_safe_float(hybrid_roi, 0.0), 1),
            "nominal_roi": round(_safe_float(nominal_roi, 0.0), 1),
            "muted": bool(muted),
            "alerted": bool(alerted),
            "alert_reason": str(alert_reason or ""),
        }
        self.changes.append(entry)

        if alerted and not muted:
            ref_map = self.daily_drop_alerted_ref.setdefault(date_str, {})
            ref_map[str(int(pool_id))] = new_p

        self.dirty = True
        return entry

    def get_changes_for_date(self, date_str: str) -> list[dict]:
        return [c for c in self.changes if str(c.get("date") or "") == date_str]

    def get_available_dates(self) -> list[str]:
        dates = {str(c.get("date") or "") for c in self.changes if str(c.get("date") or "")}
        return sorted(dates, reverse=True)

    def get_pending_report_date(self, now_hk: datetime | None = None) -> str | None:
        """
        判斷是否已到每日 00:05 HKT 結算時間且昨日尚未發送報表。
        具首次啟用保護：若昨日早於首次啟動日且無歷史紀錄，不誤發空報表。
        """
        now_dt = now_hk or datetime.now(HK_TZ)
        if (now_dt.hour, now_dt.minute) < (DAILY_REPORT_HOUR, DAILY_REPORT_MINUTE):
            return None

        yesterday_str = (now_dt - timedelta(days=1)).strftime("%Y-%m-%d")
        if yesterday_str in self.sent_report_dates:
            return None

        has_data = (
            yesterday_str in self.daily_open_prices
            or any(str(c.get("date") or "") == yesterday_str for c in self.changes)
            or (bool(self.started_date) and self.started_date <= yesterday_str)
        )
        if not has_data:
            return None

        return yesterday_str

    def mark_report_sent(self, date_str: str) -> None:
        if date_str and date_str not in self.sent_report_dates:
            self.sent_report_dates.append(date_str)
            self.sent_report_dates.sort()
            self.dirty = True

    def summarize_date(self, date_str: str) -> dict:
        day_changes = sorted(self.get_changes_for_date(date_str), key=lambda x: str(x.get("ts") or ""))
        per_pool: dict[int, dict] = {}

        for ch in day_changes:
            pid = int(ch["pool_id"])
            old_p = _safe_float(ch.get("old_price"), 0.0)
            new_p = _safe_float(ch.get("new_price"), 0.0)
            day_open = _safe_float(ch.get("day_open_price"), old_p) or old_p

            if pid not in per_pool:
                per_pool[pid] = {
                    "pool_id": pid,
                    "pool_name": ch.get("pool_name") or f"Pool #{pid}",
                    "open_price": day_open,
                    "close_price": new_p,
                    "high_price": max(day_open, old_p, new_p),
                    "low_price": min(day_open, old_p, new_p),
                    "change_count": 0,
                    "drop_count": 0,
                    "rise_count": 0,
                    "alert_count": 0,
                    "rem": int(ch.get("rem") or 0),
                    "total": int(ch.get("total") or 0),
                    "real_roi": _safe_float(ch.get("real_roi"), 0.0),
                    "hybrid_roi": _safe_float(ch.get("hybrid_roi"), 0.0),
                    "muted": bool(ch.get("muted", False)),
                    "last_ts": str(ch.get("ts") or ""),
                }

            rec = per_pool[pid]
            rec["pool_name"] = ch.get("pool_name") or rec["pool_name"]
            rec["close_price"] = new_p
            rec["high_price"] = max(rec["high_price"], old_p, new_p)
            rec["low_price"] = min(rec["low_price"], old_p, new_p)
            rec["change_count"] += 1
            if new_p < old_p:
                rec["drop_count"] += 1
            elif new_p > old_p:
                rec["rise_count"] += 1
            if ch.get("alerted"):
                rec["alert_count"] += 1
            rec["rem"] = int(ch.get("rem") or 0)
            rec["total"] = int(ch.get("total") or 0)
            rec["real_roi"] = _safe_float(ch.get("real_roi"), 0.0)
            rec["hybrid_roi"] = _safe_float(ch.get("hybrid_roi"), 0.0)
            rec["muted"] = bool(ch.get("muted", False))
            rec["last_ts"] = str(ch.get("ts") or "")

        pool_rows = []
        for rec in per_pool.values():
            open_p = rec["open_price"]
            close_p = rec["close_price"]
            diff = round(close_p - open_p, 2)
            cum_pct = round((close_p - open_p) / open_p * 100.0, 2) if open_p > 0 else 0.0
            rec["day_diff"] = diff
            rec["day_cum_pct"] = cum_pct
            pool_rows.append(rec)

        # 按當日累積跌幅由大到小排序（降價最多的排最前面）
        pool_rows.sort(key=lambda r: (r["day_cum_pct"], -r["change_count"], r["pool_id"]))

        dropped_pools = [r for r in pool_rows if r["day_diff"] < 0]
        risen_pools = [r for r in pool_rows if r["day_diff"] > 0]
        alert_events = sum(1 for c in day_changes if c.get("alerted"))
        max_drop_pool = dropped_pools[0] if dropped_pools else None

        return {
            "date": date_str,
            "total_changes": len(day_changes),
            "pool_count": len(pool_rows),
            "dropped_pool_count": len(dropped_pools),
            "risen_pool_count": len(risen_pools),
            "alert_events": alert_events,
            "max_drop_pool": max_drop_pool,
            "pool_rows": pool_rows,
            "changes": day_changes,
        }

    def build_daily_excel(
        self,
        date_str: str,
        alert_threshold_pct: float = 30.0,
        output_path: str | None = None,
    ) -> tuple[bytes, dict]:
        """產生指定日期的每日價格變更 Excel (.xlsx) 並回傳 (bytes, summary)"""
        summary = self.summarize_date(date_str)
        wb = Workbook()

        # 共用樣式
        header_fill = PatternFill(start_color="1F4E78", end_color="1F4E78", fill_type="solid")
        header_font = Font(name="Microsoft JhengHei", size=11, bold=True, color="FFFFFF")
        body_font = Font(name="Microsoft JhengHei", size=10)
        bold_font = Font(name="Microsoft JhengHei", size=10, bold=True)
        drop_font = Font(name="Microsoft JhengHei", size=10, bold=True, color="0B7A3E")
        big_drop_fill = PatternFill(start_color="FFF2CC", end_color="FFF2CC", fill_type="solid")
        big_drop_font = Font(name="Microsoft JhengHei", size=10, bold=True, color="C00000")
        rise_font = Font(name="Microsoft JhengHei", size=10, bold=True, color="C55A11")
        zebra_fill = PatternFill(start_color="F7F9FC", end_color="F7F9FC", fill_type="solid")
        thin_side = Side(style="thin", color="D9D9D9")
        cell_border = Border(left=thin_side, right=thin_side, top=thin_side, bottom=thin_side)

        center_align = Alignment(horizontal="center", vertical="center")
        left_align = Alignment(horizontal="left", vertical="center")
        right_align = Alignment(horizontal="right", vertical="center")

        # ==================== Sheet 1: 每日彙整 ====================
        ws1 = wb.active
        ws1.title = "每日彙整"
        ws1.freeze_panes = "A2"

        headers1 = [
            "日期",
            "卡池 ID",
            "卡池名稱",
            "當日開盤價",
            "當日最終價",
            "當日最高價",
            "當日最低價",
            "當日價差",
            "當日累積漲跌幅",
            "變動次數",
            f"觸發≥{alert_threshold_pct:.0f}%警報",
            "最新剩餘/總數",
            "最新實卡 ROI",
            "最後變動時間",
            "備註",
        ]
        ws1.append(headers1)
        ws1.row_dimensions[1].height = 24
        for col_idx in range(1, len(headers1) + 1):
            c = ws1.cell(row=1, column=col_idx)
            c.fill = header_fill
            c.font = header_font
            c.alignment = center_align
            c.border = cell_border

        for idx, r in enumerate(summary["pool_rows"], start=2):
            rem_str = f"{r['rem']}/{r['total']}" if r["total"] > 0 else str(r["rem"])
            note = "靜音池" if r["muted"] else ""
            row_vals = [
                date_str,
                r["pool_id"],
                r["pool_name"],
                r["open_price"],
                r["close_price"],
                r["high_price"],
                r["low_price"],
                r["day_diff"],
                r["day_cum_pct"] / 100.0,
                r["change_count"],
                f"是 ({r['alert_count']}次)" if r["alert_count"] > 0 else "否",
                rem_str,
                r["real_roi"] / 100.0,
                r["last_ts"],
                note,
            ]
            ws1.append(row_vals)
            ws1.row_dimensions[idx].height = 20

            is_big_drop = (r["day_cum_pct"] <= -alert_threshold_pct) or (r["alert_count"] > 0)
            row_fill = big_drop_fill if is_big_drop else (zebra_fill if idx % 2 == 1 else None)

            for col_idx in range(1, len(headers1) + 1):
                c = ws1.cell(row=idx, column=col_idx)
                c.font = body_font
                c.border = cell_border
                if row_fill:
                    c.fill = row_fill
                if col_idx in (1, 2, 10, 11, 12, 14, 15):
                    c.alignment = center_align
                elif col_idx == 3:
                    c.alignment = left_align
                else:
                    c.alignment = right_align

            for money_col in (4, 5, 6, 7):
                ws1.cell(row=idx, column=money_col).number_format = "$#,##0.00"
            ws1.cell(row=idx, column=8).number_format = "+$#,##0.00;-$#,##0.00;$0.00"
            ws1.cell(row=idx, column=9).number_format = "+0.00%;-0.00%;0.00%"
            ws1.cell(row=idx, column=13).number_format = "0.0%"

            if is_big_drop:
                ws1.cell(row=idx, column=8).font = big_drop_font
                ws1.cell(row=idx, column=9).font = big_drop_font
                ws1.cell(row=idx, column=11).font = big_drop_font
            elif r["day_diff"] < 0:
                ws1.cell(row=idx, column=8).font = drop_font
                ws1.cell(row=idx, column=9).font = drop_font
            elif r["day_diff"] > 0:
                ws1.cell(row=idx, column=8).font = rise_font
                ws1.cell(row=idx, column=9).font = rise_font

        if summary["pool_rows"]:
            ws1.auto_filter.ref = f"A1:{get_column_letter(len(headers1))}{len(summary['pool_rows']) + 1}"

        # ==================== Sheet 2: 變更明細 ====================
        ws2 = wb.create_sheet(title="變更明細")
        ws2.freeze_panes = "A2"

        headers2 = [
            "變更時間 (HKT)",
            "卡池 ID",
            "卡池名稱",
            "原價",
            "新價",
            "單次價差",
            "單次漲跌幅",
            "當日開盤價",
            "當日累積漲跌幅",
            "類型",
            f"觸發≥{alert_threshold_pct:.0f}%通知",
            "剩餘/總數",
            "實卡 ROI",
            "套利 ROI",
            "帳面 ROI",
            "備註",
        ]
        ws2.append(headers2)
        ws2.row_dimensions[1].height = 24
        for col_idx in range(1, len(headers2) + 1):
            c = ws2.cell(row=1, column=col_idx)
            c.fill = header_fill
            c.font = header_font
            c.alignment = center_align
            c.border = cell_border

        for idx, ch in enumerate(summary["changes"], start=2):
            rem_str = f"{ch.get('rem', 0)}/{ch.get('total', 0)}" if ch.get("total", 0) > 0 else str(ch.get("rem", 0))
            note_parts = []
            if ch.get("muted"):
                note_parts.append("靜音池")
            if ch.get("alert_reason") == "both":
                note_parts.append("單次與當日累積皆達標")
            elif ch.get("alert_reason") == "single":
                note_parts.append("單次降幅達標")
            elif ch.get("alert_reason") == "cumulative":
                note_parts.append("當日累積降幅達標")

            row_vals = [
                ch.get("ts", ""),
                ch.get("pool_id", 0),
                ch.get("pool_name", ""),
                _safe_float(ch.get("old_price"), 0.0),
                _safe_float(ch.get("new_price"), 0.0),
                _safe_float(ch.get("diff"), 0.0),
                _safe_float(ch.get("pct"), 0.0) / 100.0,
                _safe_float(ch.get("day_open_price"), 0.0),
                _safe_float(ch.get("day_cum_pct"), 0.0) / 100.0,
                ch.get("direction", ""),
                "是" if ch.get("alerted") else "否",
                rem_str,
                _safe_float(ch.get("real_roi"), 0.0) / 100.0,
                _safe_float(ch.get("hybrid_roi"), 0.0) / 100.0,
                _safe_float(ch.get("nominal_roi"), 0.0) / 100.0,
                " / ".join(note_parts),
            ]
            ws2.append(row_vals)
            ws2.row_dimensions[idx].height = 20

            is_alerted = bool(ch.get("alerted"))
            row_fill = big_drop_fill if is_alerted else (zebra_fill if idx % 2 == 1 else None)
            diff_val = _safe_float(ch.get("diff"), 0.0)

            for col_idx in range(1, len(headers2) + 1):
                c = ws2.cell(row=idx, column=col_idx)
                c.font = body_font
                c.border = cell_border
                if row_fill:
                    c.fill = row_fill
                if col_idx in (1, 2, 10, 11, 12, 16):
                    c.alignment = center_align
                elif col_idx == 3:
                    c.alignment = left_align
                else:
                    c.alignment = right_align

            for money_col in (4, 5, 8):
                ws2.cell(row=idx, column=money_col).number_format = "$#,##0.00"
            ws2.cell(row=idx, column=6).number_format = "+$#,##0.00;-$#,##0.00;$0.00"
            ws2.cell(row=idx, column=7).number_format = "+0.00%;-0.00%;0.00%"
            ws2.cell(row=idx, column=9).number_format = "+0.00%;-0.00%;0.00%"
            for roi_col in (13, 14, 15):
                ws2.cell(row=idx, column=roi_col).number_format = "0.0%"

            if is_alerted:
                ws2.cell(row=idx, column=6).font = big_drop_font
                ws2.cell(row=idx, column=7).font = big_drop_font
                ws2.cell(row=idx, column=9).font = big_drop_font
                ws2.cell(row=idx, column=11).font = bold_font
            elif diff_val < 0:
                ws2.cell(row=idx, column=6).font = drop_font
                ws2.cell(row=idx, column=7).font = drop_font
            elif diff_val > 0:
                ws2.cell(row=idx, column=6).font = rise_font
                ws2.cell(row=idx, column=7).font = rise_font

        if summary["changes"]:
            ws2.auto_filter.ref = f"A1:{get_column_letter(len(headers2))}{len(summary['changes']) + 1}"

        # 自動調整兩張表欄寬
        for ws in (ws1, ws2):
            for col in ws.columns:
                col_letter = get_column_letter(col[0].column)
                max_w = 0
                for cell in col:
                    val = cell.value
                    if isinstance(val, float):
                        disp = f"{val:.2f}%"
                    else:
                        disp = str(val or "")
                    max_w = max(max_w, _display_width(disp))
                ws.column_dimensions[col_letter].width = min(max(max_w + 4, 10), 42)

        buf = io.BytesIO()
        wb.save(buf)
        xlsx_bytes = buf.getvalue()

        if output_path:
            with open(output_path, "wb") as f:
                f.write(xlsx_bytes)

        return xlsx_bytes, summary
