import os
import re
import copy
import math
import time
import json
import random
import signal
import threading
import html as html_lib
import subprocess
import requests
from curl_cffi import requests as cffi_requests
from datetime import datetime, timezone, timedelta
from concurrent.futures import ThreadPoolExecutor, as_completed

from market_prices import (
    MarketPriceCache,
    MARKET_FILE,
    EP,
    TARGET_HEADERS,
    make_card_key,
    clean_card_name,
    is_voucher_card,
    parse_voucher_coins,
    is_bulk_card,
)
from price_report import PriceChangeTracker, PRICE_HISTORY_FILE

# 從環境變數安全讀取金鑰
TG_BOT_TOKEN = os.getenv("TG_BOT_TOKEN", "")
TG_CHAT_ID = os.getenv("TG_CHAT_ID", "")

# 雲端運行參數設定
SCAN_INTERVAL_SEC = 60            # 每 60 秒全站掃描一次
FAST_SCAN_INTERVAL_SEC = 20       # 每 20 秒輕量級高頻狙擊偵測（單次列表請求，異動才拉詳情）
MARKET_RELOAD_INTERVAL_SEC = 900  # 每 15 分鐘熱更新一次快取表
STATE_GIT_SYNC_INTERVAL_SEC = 300 # 例行記憶變動最多每 5 分鐘 commit 一次（指令修改仍立即同步）
RUN_DURATION_MINUTES = 350        # 單次任務持續運行 350 分鐘
STATE_FILE = "state.json"         # 跨班次持久化記憶檔案

HK_TZ = timezone(timedelta(hours=8))

API_HEADERS = TARGET_HEADERS

# 預設狀態設定
DEFAULT_STATE = {
    "muted_pool_ids": [],
    "watched_pool_ids": [68, 74],
    "alarm_roi_threshold": 95.0,
    "alarm_delta_roi": 6.0,
    "price_drop_alert_pct": 30.0,
    "pc_pack_value": 15.0,
    "diamond_rate": 0.80,
    "sell_net_rate": 0.90,
    "coin_cost_rate": 1.00,
    "custom_prices": {},
    "alerted_history": {},
    "known_pool_ids": [],
    "active_pool_ids": [],
    "offline_pool_ids": [],
    "sold_out_pool_ids": [],
    "last_prices": {},
    "last_rems": {},
    "pool_names": {},
}

MIN_FULL_LIST_POOLS = 15   # 全站完整列表門檻，防止 API 異常或維護截斷誤報下架
OFFLINE_CONFIRM_STREAK = 2 # 連續 2 次完整列表均未出現才確認下架（約 20 秒內，零單次抖動誤報）


def redact_log(msg) -> str:
    s = str(msg or "")
    for secret in (
        TG_BOT_TOKEN,
        TG_CHAT_ID,
        EP.get("api_list", ""),
        EP.get("api_detail", ""),
        EP.get("web_base", ""),
        EP.get("mkt_base", ""),
    ):
        if secret and len(secret) >= 4:
            s = s.replace(secret, "***")
    s = re.sub(r"bot\d+:[A-Za-z0-9_-]+", "bot***", s)
    return s


def safe_print(msg) -> None:
    print(redact_log(msg))


def pool_url(pid) -> str:
    return EP["pool_link"].format(pid=pid)


def esc(text) -> str:
    """安全跳脫 Telegram HTML 特殊字元 (&, <, >)"""
    return html_lib.escape(str(text or ""), quote=False)


def _safe_float(val, default: float = 0.0) -> float:
    try:
        if val is None or isinstance(val, bool):
            return default
        s = str(val).replace(",", "").strip()
        if not s:
            return default
        v = float(s)
        return v if math.isfinite(v) else default
    except (TypeError, ValueError):
        return default


def load_state() -> dict:
    """載入 state.json，若檔案不存在或格式毀損則使用預設值"""
    if os.path.exists(STATE_FILE):
        try:
            with open(STATE_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
                state = copy.deepcopy(DEFAULT_STATE)
                if isinstance(data, dict):
                    state.update(data)
                state["muted_pool_ids"] = [int(x) for x in (state.get("muted_pool_ids") or [])]
                raw_watch = state.get("watched_pool_ids")
                state["watched_pool_ids"] = [int(x) for x in (raw_watch if isinstance(raw_watch, list) else [68, 74])]
                state["alarm_roi_threshold"] = _safe_float(state.get("alarm_roi_threshold"), 95.0)
                state["alarm_delta_roi"] = _safe_float(state.get("alarm_delta_roi"), 6.0)
                drop_pct = _safe_float(state.get("price_drop_alert_pct"), 30.0)
                state["price_drop_alert_pct"] = drop_pct if 1.0 <= drop_pct <= 95.0 else 30.0
                state["pc_pack_value"] = _safe_float(state.get("pc_pack_value"), 15.0)
                d_rate = _safe_float(state.get("diamond_rate"), 0.80)
                state["diamond_rate"] = d_rate if 0.1 <= d_rate <= 1.0 else 0.80
                s_rate = _safe_float(state.get("sell_net_rate"), 0.90)
                state["sell_net_rate"] = s_rate if 0.5 <= s_rate <= 1.0 else 0.90
                c_rate = _safe_float(state.get("coin_cost_rate"), 1.00)
                state["coin_cost_rate"] = c_rate if 0.5 <= c_rate <= 1.0 else 1.00
                raw_custom = state.get("custom_prices")
                state["custom_prices"] = {
                    str(k).strip(): _safe_float(v, 0.0)
                    for k, v in (raw_custom.items() if isinstance(raw_custom, dict) else [])
                    if str(k).strip() and _safe_float(v, -1.0) >= 0.0
                }
                raw_hist = state.get("alerted_history")
                state["alerted_history"] = {
                    str(k): _safe_float(v, 0.0)
                    for k, v in (raw_hist.items() if isinstance(raw_hist, dict) else [])
                }
                state["known_pool_ids"] = [int(x) for x in (state.get("known_pool_ids") or [])]
                state["active_pool_ids"] = [int(x) for x in (state.get("active_pool_ids") or [])]
                state["offline_pool_ids"] = [int(x) for x in (state.get("offline_pool_ids") or [])]
                state["sold_out_pool_ids"] = [int(x) for x in (state.get("sold_out_pool_ids") or [])]
                raw_prices = state.get("last_prices")
                state["last_prices"] = {
                    str(k): _safe_float(v, 0.0)
                    for k, v in (raw_prices.items() if isinstance(raw_prices, dict) else [])
                    if _safe_float(v, 0.0) > 0
                }
                raw_rems = state.get("last_rems")
                state["last_rems"] = {
                    str(k): int(_safe_float(v, -1.0))
                    for k, v in (raw_rems.items() if isinstance(raw_rems, dict) else [])
                    if int(_safe_float(v, -1.0)) >= 0
                }
                raw_names = state.get("pool_names")
                state["pool_names"] = {
                    str(k): str(v).strip()
                    for k, v in (raw_names.items() if isinstance(raw_names, dict) else [])
                    if str(v).strip()
                }
                safe_print(
                    f"[State] Loaded {STATE_FILE}: muted={len(state['muted_pool_ids'])}, "
                    f"watched={state['watched_pool_ids']}, offline={len(state['offline_pool_ids'])}, "
                    f"custom_px={len(state['custom_prices'])}, roi_th={state['alarm_roi_threshold']}%, "
                    f"pools={len(state['known_pool_ids'])}"
                )
                return state
        except Exception as e:
            safe_print(f"[State] Load error, using defaults: {type(e).__name__}")
    return copy.deepcopy(DEFAULT_STATE)


# 初始化全局參數 (從持久化記憶讀取)
_init_state = load_state()
MUTED_POOL_IDS = set(int(x) for x in _init_state["muted_pool_ids"])
WATCHED_POOL_IDS = set(int(x) for x in _init_state["watched_pool_ids"])
ALARM_ROI_THRESHOLD = float(_init_state["alarm_roi_threshold"])
ALARM_DELTA_ROI = float(_init_state["alarm_delta_roi"])
PRICE_DROP_ALERT_PCT = float(_init_state["price_drop_alert_pct"])
PC_PACK_VALUE = float(_init_state["pc_pack_value"])
DIAMOND_RATE = float(_init_state["diamond_rate"])
SELL_NET_RATE = float(_init_state["sell_net_rate"])
COIN_COST_RATE = float(_init_state["coin_cost_rate"])
CUSTOM_PRICES = dict(_init_state.get("custom_prices") or {})
alerted_history = {int(k): float(v) for k, v in _init_state.get("alerted_history", {}).items()}
known_pool_ids = set(int(x) for x in _init_state.get("known_pool_ids", []))
active_pool_ids = set(int(x) for x in _init_state.get("active_pool_ids", []))
offline_pool_ids = set(int(x) for x in _init_state.get("offline_pool_ids", []))
sold_out_pool_ids = set(int(x) for x in _init_state.get("sold_out_pool_ids", []))
last_prices = {int(k): float(v) for k, v in _init_state.get("last_prices", {}).items()}
last_rems = {int(k): int(v) for k, v in _init_state.get("last_rems", {}).items()}
pool_names = {int(k): str(v) for k, v in _init_state.get("pool_names", {}).items()}

# 使用執行緒隔離之 curl_cffi Session 偽裝真實 Chrome TLS 指紋
_thread_local = threading.local()


def get_session() -> cffi_requests.Session:
    if not hasattr(_thread_local, "session"):
        _thread_local.session = cffi_requests.Session(impersonate="chrome120")
    return _thread_local.session


market_cache = MarketPriceCache(MARKET_FILE)
price_tracker = PriceChangeTracker(PRICE_HISTORY_FILE)
last_scan_error = ""
latest_pools = []
_pool_snapshot_cache = {}  # pid -> {"sig": tuple, "info": dict, "meta": dict, "ts": float}
_missing_streak = {}       # pid -> 連續未出現於完整列表之次數
_last_full_scan_meta = {"seen_pids": set(), "all_count": 0}
_api_backoff_until = 0.0
_state_dirty = False
_last_git_sync_ts = 0.0


def save_state(sync_git: bool = True, force_git: bool = False):
    """將當前記憶原子寫入 state.json，並在 GitHub Actions 環境中節流或強制同步回 GitHub"""
    global _state_dirty, _last_git_sync_ts
    state_data = {
        "muted_pool_ids": sorted(list(MUTED_POOL_IDS)),
        "watched_pool_ids": sorted(list(WATCHED_POOL_IDS)),
        "alarm_roi_threshold": round(_safe_float(ALARM_ROI_THRESHOLD, 95.0), 2),
        "alarm_delta_roi": round(_safe_float(ALARM_DELTA_ROI, 6.0), 2),
        "price_drop_alert_pct": round(_safe_float(PRICE_DROP_ALERT_PCT, 30.0), 2),
        "pc_pack_value": round(_safe_float(PC_PACK_VALUE, 15.0), 2),
        "diamond_rate": round(_safe_float(DIAMOND_RATE, 0.80), 3),
        "sell_net_rate": round(_safe_float(SELL_NET_RATE, 0.90), 3),
        "coin_cost_rate": round(_safe_float(COIN_COST_RATE, 1.00), 3),
        "custom_prices": {
            str(k): round(_safe_float(v, 0.0), 2)
            for k, v in sorted(CUSTOM_PRICES.items())
            if math.isfinite(_safe_float(v, -1.0)) and _safe_float(v, -1.0) >= 0
        },
        "alerted_history": {
            str(k): round(_safe_float(v, 0.0), 2)
            for k, v in alerted_history.items()
            if math.isfinite(float(v))
        },
        "known_pool_ids": sorted(list(known_pool_ids)),
        "active_pool_ids": sorted(list(active_pool_ids)),
        "offline_pool_ids": sorted(list(offline_pool_ids)),
        "sold_out_pool_ids": sorted(list(sold_out_pool_ids)),
        "last_prices": {
            str(k): round(_safe_float(v, 0.0), 2)
            for k, v in sorted(last_prices.items())
            if math.isfinite(_safe_float(v, 0.0)) and _safe_float(v, 0.0) > 0
        },
        "last_rems": {
            str(k): int(v)
            for k, v in sorted(last_rems.items())
            if int(v) >= 0
        },
        "pool_names": {
            str(k): str(v).strip()
            for k, v in sorted(pool_names.items())
            if str(v).strip()
        },
    }
    try:
        tmp_path = f"{STATE_FILE}.tmp"
        with open(tmp_path, "w", encoding="utf-8") as f:
            json.dump(state_data, f, indent=2, ensure_ascii=False, allow_nan=False)
        os.replace(tmp_path, STATE_FILE)
        _state_dirty = True
    except Exception as e:
        safe_print(f"[State] Local write failed: {type(e).__name__}")
        return

    if price_tracker.dirty or not os.path.exists(PRICE_HISTORY_FILE):
        if price_tracker.save():
            _state_dirty = True

    if not (sync_git and os.getenv("GITHUB_ACTIONS") == "true"):
        return
    now_ts = time.time()
    if not force_git and (now_ts - _last_git_sync_ts < STATE_GIT_SYNC_INTERVAL_SEC):
        return

    try:
        files_to_add = [STATE_FILE]
        if os.path.exists(PRICE_HISTORY_FILE):
            files_to_add.append(PRICE_HISTORY_FILE)
        subprocess.run(["git", "add"] + files_to_add, timeout=15, check=True, capture_output=True)
        status_res = subprocess.run(["git", "diff", "--staged", "--quiet"], timeout=10)
        if status_res.returncode == 0:
            _state_dirty = False
            _last_git_sync_ts = now_ts
            return
        commit_res = subprocess.run(
            ["git", "commit", "-m", "chore: sync state [skip ci]"],
            timeout=15,
            capture_output=True,
            text=True
        )
        if commit_res.returncode != 0 and "nothing to commit" in commit_res.stdout:
            _state_dirty = False
            _last_git_sync_ts = now_ts
            return
        for attempt in range(3):
            pull_res = subprocess.run(
                ["git", "pull", "--rebase", "--autostash", "origin", "main"],
                timeout=30,
                capture_output=True,
                text=True
            )
            if pull_res.returncode != 0:
                safe_print("[Git] pull --rebase failed")
                subprocess.run(["git", "rebase", "--abort"], timeout=10, capture_output=True)
                return
            push_res = subprocess.run(
                ["git", "push", "origin", "main"],
                timeout=30,
                capture_output=True,
                text=True
            )
            if push_res.returncode == 0:
                _state_dirty = False
                _last_git_sync_ts = time.time()
                safe_print(f"[Git] {STATE_FILE} synced")
                return
            if attempt < 2:
                time.sleep(2 * (attempt + 1))
            else:
                safe_print("[Git] push failed")
    except subprocess.TimeoutExpired:
        safe_print("[Git] sync timeout")
    except Exception as e:
        safe_print(f"[Git] sync error: {type(e).__name__}")


TG_PAIRED_TAGS = {
    "b", "strong", "i", "em", "u", "ins",
    "s", "strike", "del", "code", "pre", "a",
    "blockquote", "tg-spoiler",
}
_TAG_RE = re.compile(r"<\s*(/?)\s*([a-zA-Z0-9-]+)(?:\s+[^>]*)?\s*(/?)>", re.S)
_A_ELEM_RE = re.compile(r"<a\b[^>]*>.*?</a>", re.S | re.I)
_ATOM_RE = re.compile(r"<[^>]+>|&[a-zA-Z0-9#]+;|.", re.S)


def split_tg_html(text: str, limit: int = 3900) -> list[str]:
    """安全切分 Telegram HTML 長訊息，避免截斷標籤或實體並自動跨段閉合/重開成對標籤"""
    if len(text) <= limit:
        return [text]

    def update_stack(stack: list[tuple[str, str]], tok: str) -> None:
        m = _TAG_RE.fullmatch(tok)
        if not m or m.group(3) == "/":
            return
        is_close = m.group(1) == "/"
        tag = m.group(2).lower()
        if tag not in TG_PAIRED_TAGS:
            return
        if not is_close:
            stack.append((tag, tok))
        else:
            for idx in range(len(stack) - 1, -1, -1):
                if stack[idx][0] == tag:
                    del stack[idx]
                    break

    def apply_fragment(stack: list[tuple[str, str]], frag: str) -> list[tuple[str, str]]:
        s = list(stack)
        for m in re.finditer(r"<[^>]+>", frag):
            update_stack(s, m.group(0))
        return s

    def close_str(stack: list[tuple[str, str]]) -> str:
        return "".join(f"</{t}>" for t, _ in reversed(stack))

    def reopen_str(stack: list[tuple[str, str]]) -> str:
        return "".join(raw for _, raw in stack)

    def tokenize_line(line: str) -> list[str]:
        tokens: list[str] = []
        pos = 0
        for m in _A_ELEM_RE.finditer(line):
            if m.start() > pos:
                tokens.extend(_ATOM_RE.findall(line[pos:m.start()]))
            a_elem = m.group(0)
            if len(a_elem) <= limit - 64:
                tokens.append(a_elem)
            else:
                tokens.extend(_ATOM_RE.findall(a_elem))
            pos = m.end()
        if pos < len(line):
            tokens.extend(_ATOM_RE.findall(line[pos:]))
        return tokens

    chunks: list[str] = []
    stack: list[tuple[str, str]] = []
    cur = ""

    def flush_chunk() -> None:
        nonlocal cur
        if cur and cur != reopen_str(stack):
            chunks.append(cur + close_str(stack))
        cur = reopen_str(stack)

    def append_line(line: str, sep: str) -> None:
        nonlocal cur, stack
        cand_stack = apply_fragment(stack, line)
        if len(cur) + len(sep) + len(line) + len(close_str(cand_stack)) <= limit:
            cur += sep + line
            stack = cand_stack
            return

        if cur and cur != reopen_str(stack):
            flush_chunk()

        cand_stack = apply_fragment(stack, line)
        if len(cur) + len(line) + len(close_str(cand_stack)) <= limit:
            cur += line
            stack = cand_stack
            return

        raw_tokens = tokenize_line(line)
        i = 0
        while i < len(raw_tokens):
            tok = raw_tokens[i]
            tok_stack = apply_fragment(stack, tok)
            if len(cur) + len(tok) + len(close_str(tok_stack)) <= limit:
                cur += tok
                stack = tok_stack
                i += 1
            elif tok.lower().startswith("<a") and tok.lower().endswith("</a>") and len(tok) > 10:
                if cur != reopen_str(stack):
                    flush_chunk()
                    continue
                raw_tokens[i:i + 1] = _ATOM_RE.findall(tok)
            else:
                if cur and cur != reopen_str(stack):
                    flush_chunk()
                else:
                    cur += tok
                    stack = tok_stack
                    i += 1

    for block in text.split("\n\n"):
        b_sep = "\n\n" if (cur and cur != reopen_str(stack)) else ""
        cand_stack = apply_fragment(stack, block)
        if len(cur) + len(b_sep) + len(block) + len(close_str(cand_stack)) <= limit:
            cur += b_sep + block
            stack = cand_stack
        else:
            if cur and cur != reopen_str(stack):
                flush_chunk()
            cand_stack = apply_fragment(stack, block)
            if len(cur) + len(block) + len(close_str(cand_stack)) <= limit:
                cur += block
                stack = cand_stack
            else:
                for l_idx, line in enumerate(block.split("\n")):
                    l_sep = "\n" if (l_idx > 0 and cur and cur != reopen_str(stack)) else ""
                    append_line(line, l_sep)

    if cur and cur != reopen_str(stack):
        chunks.append(cur + close_str(stack))
    return chunks


def send_tg(text: str, reply_to_message_id: int = None):
    if not TG_BOT_TOKEN or not TG_CHAT_ID:
        safe_print("[Notify] Credentials not configured; skipping dispatch.")
        return
    url = f"https://api.telegram.org/bot{TG_BOT_TOKEN}/sendMessage"

    chunks = split_tg_html(text, 3900)

    for chunk in chunks:
        payload = {
            "chat_id": TG_CHAT_ID,
            "text": chunk,
            "parse_mode": "HTML",
            "disable_web_page_preview": True
        }
        if reply_to_message_id:
            payload["reply_to_message_id"] = reply_to_message_id
            reply_to_message_id = None
        try:
            r = requests.post(url, json=payload, timeout=10)
            if r.status_code != 200:
                safe_print(f"[Notify] HTTP {r.status_code}")
        except Exception as e:
            safe_print(f"[Notify] Error: {type(e).__name__}")


def send_tg_document(file_bytes: bytes, filename: str, caption: str = "", reply_to_message_id: int = None) -> bool:
    """透過 Telegram sendDocument 傳送檔案（如每日價格變更 Excel）"""
    if not TG_BOT_TOKEN or not TG_CHAT_ID:
        safe_print("[NotifyDoc] Credentials not configured; skipping dispatch.")
        return False
    url = f"https://api.telegram.org/bot{TG_BOT_TOKEN}/sendDocument"
    data = {
        "chat_id": TG_CHAT_ID,
        "parse_mode": "HTML",
    }
    if caption:
        data["caption"] = split_tg_html(caption, 1000)[0]
    if reply_to_message_id:
        data["reply_to_message_id"] = reply_to_message_id
    files = {
        "document": (
            filename,
            file_bytes,
            "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        )
    }
    try:
        r = requests.post(url, data=data, files=files, timeout=30)
        if r.status_code == 200:
            return True
        safe_print(f"[NotifyDoc] HTTP {r.status_code}")
    except Exception as e:
        safe_print(f"[NotifyDoc] Error: {type(e).__name__}")
    return False


def setup_tg_commands():
    """啟動時自動註冊指令選單"""
    if not TG_BOT_TOKEN:
        return
    url = f"https://api.telegram.org/bot{TG_BOT_TOKEN}/setMyCommands"
    commands = [
        {"command": "real", "description": "全站純實卡回本率 Top 10 (一眼揪出真神池)"},
        {"command": "xmas", "description": "🎄 聖誕活動、解鎖門檻與兩階段複利套利面板"},
        {"command": "buyout", "description": "尾盤掃尾包池試算 Top 10 (鎖定無風險價差)"},
        {"command": "snipe", "description": "查看實卡撿漏指數 ΔROI Top 5"},
        {"command": "top", "description": "全站帳面回本率 Top 10 (並列三軌指標)"},
        {"command": "daily", "description": "查看每日任務與限抽福利池狀態"},
        {"command": "excel", "description": "📊 下載每日單抽價格變更 Excel 報表"},
        {"command": "status", "description": "查看監控設定、狙擊清單、市價覆蓋率與狀態"},
        {"command": "help", "description": "完整指令說明 (/sim, /watch, /excel, /drop 等)"}
    ]
    try:
        r = requests.post(url, json={"commands": commands}, timeout=10)
        safe_print(f"[Init] Menu status: {r.status_code}")
    except Exception as e:
        safe_print(f"[Init] Menu error: {type(e).__name__}")


def init_tg_offset() -> int:
    """啟動時略過超過 30 分鐘前的陳舊訊息，但保留最近 30 分鐘內未回覆的指令"""
    if not TG_BOT_TOKEN:
        return 0
    url = f"https://api.telegram.org/bot{TG_BOT_TOKEN}/getUpdates"
    try:
        r = requests.get(url, params={"offset": -20, "timeout": 0}, timeout=5)
        if r.status_code == 200:
            res = r.json()
            if res.get("ok"):
                items = res.get("result", [])
                if not items:
                    return 0
                cutoff = time.time() - 1800
                for it in items:
                    msg = it.get("message") or {}
                    if int(msg.get("date") or 0) >= cutoff:
                        return it["update_id"]
                return items[-1]["update_id"] + 1
    except Exception as e:
        safe_print(f"[Init] Offset error: {type(e).__name__}")
    return 0


def get_tg_updates(offset: int = 0, timeout: int = 5) -> list:
    """長輪詢監聽"""
    if not TG_BOT_TOKEN:
        return []
    url = f"https://api.telegram.org/bot{TG_BOT_TOKEN}/getUpdates"
    params = {
        "timeout": timeout,
        "allowed_updates": json.dumps(["message"])
    }
    if offset:
        params["offset"] = offset
    try:
        r = requests.get(url, params=params, timeout=timeout + 5)
        if r.status_code == 200:
            res = r.json()
            if res.get("ok"):
                return res.get("result", [])
        elif r.status_code == 409:
            safe_print("[Poll] HTTP 409 Conflict, waiting 3s...")
            time.sleep(3)
    except Exception as e:
        safe_print(f"[Poll] {type(e).__name__}")
    return []


# ======================== 三軌價值核心引擎 ========================

def lookup_custom_price(cname: str):
    """查詢使用者自訂估值覆寫表 CUSTOM_PRICES（支援完全一致與最長子字串比對）"""
    if not CUSTOM_PRICES or not cname:
        return None
    if cname in CUSTOM_PRICES:
        return float(CUSTOM_PRICES[cname])
    low = cname.lower()
    best_len = 0
    best_val = None
    for k, v in CUSTOM_PRICES.items():
        kl = str(k).strip().lower()
        if kl and kl in low and len(kl) > best_len:
            best_len = len(kl)
            best_val = float(v)
    return best_val


def parse_pool_gates(info: dict, meta: dict) -> dict:
    """解析聖誕活動 / 每日充值 / 錢包餘額 / 簽到天數 / 會員等級等全新 API 門檻欄位"""
    src_info = info if isinstance(info, dict) else {}
    src_meta = meta if isinstance(meta, dict) else {}
    name = str(src_info.get("card_sort_name") or src_meta.get("card_sort_name") or "")

    unlock_conds = src_info.get("unlock_conditions") or src_meta.get("unlock_conditions") or []
    member_limits = src_info.get("member_level_limits") or src_meta.get("member_level_limits") or []
    member_name = str(src_info.get("member_level_limit_name") or src_meta.get("member_level_limit_name") or "").strip()
    if not member_name and isinstance(member_limits, list) and member_limits:
        member_name = str(member_limits[0].get("name") or "").strip()

    tags = []
    req_recharge = _safe_float(src_meta.get("unlock_daily_recharge") or src_info.get("unlock_daily_recharge"), 0.0)
    req_consume = _safe_float(src_meta.get("unlock_daily_consume") or src_info.get("unlock_daily_consume"), 0.0)
    req_wallet = _safe_float(src_meta.get("unlock_wallet_balance") or src_info.get("unlock_wallet_balance"), 0.0)
    req_checkin = int(_safe_float(src_meta.get("unlock_checkin_days") or src_info.get("unlock_checkin_days"), 0.0))

    if isinstance(unlock_conds, list):
        for cond in unlock_conds:
            if not isinstance(cond, dict):
                continue
            ctype = str(cond.get("type") or "").lower()
            req_val = _safe_float(cond.get("required"), 0.0)
            if ctype == "daily_recharge" and req_val > 0:
                req_recharge = max(req_recharge, req_val)
            elif ctype == "daily_consume" and req_val > 0:
                req_consume = max(req_consume, req_val)
            elif ctype == "wallet_balance" and req_val > 0:
                req_wallet = max(req_wallet, req_val)
            elif ctype == "checkin" and req_val > 0:
                req_checkin = max(req_checkin, int(req_val))

    if req_recharge > 0:
        tags.append(f"充${req_recharge:.0f}")
    if req_consume > 0:
        tags.append(f"消${req_consume:.0f}")
    if req_wallet > 0:
        tags.append(f"餘${req_wallet:.0f}")
    if req_checkin > 0:
        tags.append(f"簽{req_checkin}日")
    if member_name:
        tags.append(f"👑{member_name}")

    time_ranges = src_meta.get("unlock_time_ranges") or src_info.get("unlock_time_ranges")
    if time_ranges:
        tags.append("限時段")

    bonus_rules = src_info.get("bonus_rules") or src_meta.get("bonus_rules") or []
    is_locked = bool(tags)
    event_kws = ("聖誕", "圣诞", "Xmas", "Christmas", "感謝慶典", "每日任務", "每日任务", "新人", "福利", "活動")
    is_event = is_locked or any(k in name for k in event_kws)

    gate_str = ("🔒" + "+".join(tags)) if tags else ""
    return {
        "gate_str": gate_str,
        "is_locked": is_locked,
        "is_event": is_event,
        "req_recharge": req_recharge,
        "req_wallet": req_wallet,
        "req_checkin": req_checkin,
        "member_name": member_name,
        "bonus_rules": bonus_rules if isinstance(bonus_rules, list) else [],
    }


def resolve_card_values(card: dict) -> tuple:
    """
    針對單張卡片計算多軌價值：
    回傳 (p_nom, p_real, p_hybrid, is_verified, source, coin_val)
    - p_nom: 平台帳面標價
    - p_real: 真實港元市價（自訂估值 / SNKRDUNK 市價；未驗價暫維持原標價並標註 is_verified=False）
    - p_hybrid: 混合套利價值 = max(p_real, p_nom * DIAMOND_RATE)
    - coin_val: 站內淨得金幣值（兌換/兌現券為實際面額如 110/220/330/550；一般卡按 0.92 退幣）
    """
    p_nom = _safe_float(card.get("card_price"), 0.0)
    cname = clean_card_name(card.get("card_name") or "")

    # 優先套用使用者透過 /price 設定的自訂估值
    custom_val = lookup_custom_price(cname)
    if custom_val is not None:
        p_real = custom_val
        is_ver = True
        src = "custom"
        coin_val = parse_voucher_coins(cname, p_nom) if is_voucher_card(cname) else round(p_nom * 0.92, 2)
        p_hybrid = max(p_real, p_nom * DIAMOND_RATE)
        return p_nom, p_real, p_hybrid, is_ver, src, coin_val

    mp = market_cache.lookup(card)
    raw_real = mp.get("market_hkd") if mp else None
    parsed_real = _safe_float(raw_real, float("nan")) if raw_real is not None else float("nan")

    if is_voucher_card(cname):
        p_real = 0.0
        is_ver = True
        src = "voucher"
        coin_val = parse_voucher_coins(cname, p_nom)
    elif is_bulk_card(cname, p_nom):
        p_real = p_nom
        is_ver = True
        src = "bulk"
        coin_val = round(p_nom * 0.92, 2)
    elif mp and mp.get("verified") and math.isfinite(parsed_real):
        p_real = parsed_real
        is_ver = True
        src = mp.get("source") or "verified_mkt"
        coin_val = round(p_nom * 0.92, 2)
    else:
        # 查無市價：維持原標價但標記為未驗價警示
        p_real = p_nom
        is_ver = False
        src = (mp.get("source") if mp else "") or "unverified"
        coin_val = round(p_nom * 0.92, 2)

    p_hybrid = max(p_real, p_nom * DIAMOND_RATE)
    return p_nom, p_real, p_hybrid, is_ver, src, coin_val


def calc_pool_metrics(pool_id: int, info: dict, meta: dict) -> dict:
    price = _safe_float(info.get("card_draw_price"), 0.0)
    rem = int(_safe_float(info.get("total_remaining"), 0.0))
    stats = info.get("tag_stats") or {}
    data = info.get("data") or {}
    raw_order = info.get("card_tag_order")
    order = raw_order if (isinstance(raw_order, list) and len(raw_order) > 0) else list(stats.keys())

    std_sum, init_sum = 0.0, 0.0
    real_sum, init_real_sum = 0.0, 0.0
    hyb_sum, init_hyb_sum = 0.0, 0.0
    coin_sum, init_coin_sum = 0.0, 0.0
    cash_net_sum, hyb_net_sum = 0.0, 0.0
    unverified_nom_sum = 0.0
    voucher_nom_sum = 0.0
    unverified_keys = set()

    init_total, first_tag_rem, first_tag_total = 0, None, 0
    first_tag_name = ""
    min_unit = float("inf")
    top_prizes = []

    for tag in order:
        st = stats.get(tag)
        if not st:
            continue
        u, t = int(st.get("undrawn") or 0), int(st.get("total") or 0)
        if first_tag_rem is None:
            first_tag_rem = u
            first_tag_total = t
            first_tag_name = tag
        init_total += t

        items = data.get(tag) or []
        val_map = {id(c): resolve_card_values(c) for c in items}
        in_stock = [c for c in items if int(c.get("card_stock") or 0) > 0]
        stock_cnt = sum(int(c.get("card_stock") or 0) for c in in_stock)

        tag_lower = tag.lower()
        is_pc = "pc" in tag_lower
        is_filler = any(k in tag_lower for k in ["5等", "五等", "6等", "六等", "7等", "七等", "pc", "白卡", "末賞"])
        if not is_filler:
            top_prizes.append(f"{tag}:{u}/{t}")

        # 初始總價值（帳面 / 實卡 / 套利 / 站內金幣）
        if items:
            vals = [val_map[id(c)] for c in items]
            all_nom = [v[0] for v in vals]
            all_real = [v[1] for v in vals]
            all_hyb = [v[2] for v in vals]
            all_coin = [v[5] for v in vals]
            min_unit = min(min_unit, min(all_nom))
            if len(items) == t:
                v_init = sum(all_nom)
                v_real_init = sum(all_real)
                v_hyb_init = sum(all_hyb)
                v_coin_init = sum(all_coin)
            else:
                scale = t / len(items)
                v_init = sum(all_nom) * scale
                v_real_init = sum(all_real) * scale
                v_hyb_init = sum(all_hyb) * scale
                v_coin_init = sum(all_coin) * scale
        else:
            fb = PC_PACK_VALUE if is_pc else 0.0
            v_init = t * fb
            v_real_init = t * fb
            v_hyb_init = t * fb
            v_coin_init = t * fb * 0.92
            min_unit = min(min_unit, fb)
        init_sum += v_init
        init_real_sum += v_real_init
        init_hyb_sum += v_hyb_init
        init_coin_sum += v_coin_init

        # 當前剩餘價值（帳面 / 實卡 / 套利 / 站內金幣 / 掃尾實拿淨值 / 未驗價佔比）
        if u == 0:
            v_std = v_real = v_hyb = v_coin = v_cash_net = v_hyb_net = v_unv = v_vouch = 0.0
        elif items and stock_cnt == u:
            v_std = v_real = v_hyb = v_coin = v_cash_net = v_hyb_net = v_unv = v_vouch = 0.0
            for c in in_stock:
                stk = int(c.get("card_stock") or 0)
                p_nom, p_real, p_hyb, is_ver, src, c_val = val_map[id(c)]
                p_cash = 0.0 if src in ("bulk", "voucher") else (p_real * SELL_NET_RATE)
                p_hnet = max(p_cash, p_nom * DIAMOND_RATE)
                v_std += p_nom * stk
                v_real += p_real * stk
                v_hyb += p_hyb * stk
                v_coin += c_val * stk
                v_cash_net += p_cash * stk
                v_hyb_net += p_hnet * stk
                if src == "voucher":
                    v_vouch += p_nom * stk
                if not is_ver:
                    v_unv += p_nom * stk
                    unverified_keys.add(make_card_key(c.get("card_name") or "", c.get("deal_condition") or ""))
        elif in_stock and stock_cnt > 0:
            vals_s = [val_map[id(c)] for c in in_stock]
            stocks = [int(c.get("card_stock") or 0) for c in in_stock]
            v_std = u * (sum(v[0] * s for v, s in zip(vals_s, stocks)) / stock_cnt)
            v_real = u * (sum(v[1] * s for v, s in zip(vals_s, stocks)) / stock_cnt)
            v_hyb = u * (sum(v[2] * s for v, s in zip(vals_s, stocks)) / stock_cnt)
            v_coin = u * (sum(v[5] * s for v, s in zip(vals_s, stocks)) / stock_cnt)
            v_cash_net = u * (
                sum((0.0 if v[4] in ("bulk", "voucher") else v[1] * SELL_NET_RATE) * s for v, s in zip(vals_s, stocks))
                / stock_cnt
            )
            v_hyb_net = u * (
                sum(max(0.0 if v[4] in ("bulk", "voucher") else v[1] * SELL_NET_RATE, v[0] * DIAMOND_RATE) * s for v, s in zip(vals_s, stocks))
                / stock_cnt
            )
            v_vouch = u * (sum(v[0] * s for v, s in zip(vals_s, stocks) if v[4] == "voucher") / stock_cnt)
            v_unv = u * (sum(v[0] * s for v, s in zip(vals_s, stocks) if not v[3]) / stock_cnt)
            for c, v in zip(in_stock, vals_s):
                if not v[3]:
                    unverified_keys.add(make_card_key(c.get("card_name") or "", c.get("deal_condition") or ""))
        else:
            fb = PC_PACK_VALUE if is_pc else 0.0
            v_std = v_real = v_hyb = u * fb
            v_coin = u * fb * 0.92
            v_cash_net = u * (fb * SELL_NET_RATE if is_pc else 0.0)
            v_hyb_net = u * (fb * max(SELL_NET_RATE, DIAMOND_RATE) if is_pc else 0.0)
            v_unv = v_vouch = 0.0

        std_sum += v_std
        real_sum += v_real
        hyb_sum += v_hyb
        coin_sum += v_coin
        cash_net_sum += v_cash_net
        hyb_net_sum += v_hyb_net
        unverified_nom_sum += v_unv
        voucher_nom_sum += v_vouch

    # 1. 帳面指標
    init_ev = (init_sum / init_total) if init_total > 0 else 0.0
    init_roi = (init_ev / price * 100) if price > 0 else 0.0
    ev_std = (std_sum / rem) if rem > 0 else init_ev
    roi_std = (ev_std / price * 100) if (rem > 0 and price > 0) else init_roi
    delta_roi = (roi_std - init_roi) if rem > 0 else 0.0

    # 2. 純實卡指標
    init_real_ev = (init_real_sum / init_total) if init_total > 0 else 0.0
    init_real_roi = (init_real_ev / price * 100) if price > 0 else 0.0
    real_ev = (real_sum / rem) if rem > 0 else init_real_ev
    real_roi = (real_ev / price * 100) if (rem > 0 and price > 0) else init_real_roi
    real_delta_roi = (real_roi - init_real_roi) if rem > 0 else 0.0
    inflation_ratio = (ev_std / real_ev) if real_ev > 0 else 0.0

    # 3. 混合套利指標 (實價提貨 / 灌水退鑽)
    init_hyb_ev = (init_hyb_sum / init_total) if init_total > 0 else 0.0
    init_hyb_roi = (init_hyb_ev / price * 100) if price > 0 else 0.0
    hyb_ev = (hyb_sum / rem) if rem > 0 else init_hyb_ev
    hyb_roi = (hyb_ev / price * 100) if (rem > 0 and price > 0) else init_hyb_roi
    hyb_delta_roi = (hyb_roi - init_hyb_roi) if rem > 0 else 0.0

    # 4. 站內金幣增厚指標 (印幣池 / 活動池真實籌碼回報)
    init_coin_ev = (init_coin_sum / init_total) if init_total > 0 else 0.0
    coin_ev = (coin_sum / rem) if rem > 0 else init_coin_ev
    coin_roi = (coin_ev / price * 100) if price > 0 else 0.0
    eff_coin_cost = (price / coin_ev) if coin_ev > 0 else 0.0

    # 5. 尾盤掃尾包池淨利試算 (白卡/代金券現金計 $0，實卡乘 SELL_NET_RATE 扣除變現摩擦)
    buyout_cost = rem * price
    buyout_real_net = cash_net_sum
    buyout_real_profit = buyout_real_net - buyout_cost
    buyout_real_roi = (buyout_real_net / buyout_cost * 100) if buyout_cost > 0 else 0.0
    buyout_hyb_net = hyb_net_sum
    buyout_hyb_profit = buyout_hyb_net - buyout_cost
    buyout_hyb_roi = (buyout_hyb_net / buyout_cost * 100) if buyout_cost > 0 else 0.0
    eff_cash_roi = (buyout_real_roi / COIN_COST_RATE) if COIN_COST_RATE > 0 else buyout_real_roi

    # 6. 未驗價與兌換券佔比警示
    unverified_cnt = len(unverified_keys)
    unverified_pct = (unverified_nom_sum / std_sum * 100) if (rem > 0 and std_sum > 0) else 0.0
    voucher_pct = (voucher_nom_sum / std_sum * 100) if (rem > 0 and std_sum > 0) else 0.0

    lim_tags = []
    if int(info.get("daily_draw_limit") or 0) > 0:
        lim_tags.append(f"日限{info['daily_draw_limit']}抽")
    if int(info.get("draw_limit_per_user") or 0) > 0:
        lim_tags.append(f"人限{info['draw_limit_per_user']}抽")

    gates = parse_pool_gates(info, meta)
    if gates["gate_str"]:
        lim_tags.append(gates["gate_str"])

    updated_at = info.get("updated_at") or meta.get("updated_at") or ""

    return {
        "id": pool_id,
        "name": info.get("card_sort_name", f"Pool #{pool_id}"),
        "price": price,
        "rem": rem,
        "total": init_total,
        "ev": ev_std,
        "roi": roi_std,
        "init_roi": init_roi,
        "delta_roi": delta_roi,
        "real_ev": real_ev,
        "real_roi": real_roi,
        "init_real_roi": init_real_roi,
        "real_delta_roi": real_delta_roi,
        "inflation_ratio": inflation_ratio,
        "hybrid_ev": hyb_ev,
        "hybrid_roi": hyb_roi,
        "init_hybrid_roi": init_hyb_roi,
        "hybrid_delta_roi": hyb_delta_roi,
        "coin_ev": coin_ev,
        "coin_roi": coin_roi,
        "eff_coin_cost": eff_coin_cost,
        "eff_cash_roi": eff_cash_roi,
        "buyout_cost": buyout_cost,
        "buyout_real_net": buyout_real_net,
        "buyout_real_profit": buyout_real_profit,
        "buyout_real_roi": buyout_real_roi,
        "buyout_hyb_net": buyout_hyb_net,
        "buyout_hyb_profit": buyout_hyb_profit,
        "buyout_hyb_roi": buyout_hyb_roi,
        "unverified_cnt": unverified_cnt,
        "unverified_pct": unverified_pct,
        "voucher_pct": voucher_pct,
        "min_unit": 0.0 if min_unit == float("inf") else min_unit,
        "first_tag_rem": 0 if first_tag_rem is None else first_tag_rem,
        "first_tag_total": first_tag_total,
        "first_tag_name": first_tag_name,
        "limit_str": " ".join(lim_tags),
        "gate_str": gates["gate_str"],
        "is_locked": gates["is_locked"],
        "is_event": gates["is_event"],
        "req_recharge": gates["req_recharge"],
        "req_wallet": gates["req_wallet"],
        "req_checkin": gates["req_checkin"],
        "member_name": gates["member_name"],
        "top_str": " | ".join(top_prizes),
        "updated_at": updated_at
    }


def format_unverified_badge(p: dict) -> str:
    if p.get("unverified_cnt", 0) > 0:
        return f" | ⚠️未驗價:{p['unverified_cnt']}款({p['unverified_pct']:.0f}%)"
    return ""


def format_inflation_tag(ratio: float) -> str:
    if ratio <= 0:
        return ""
    if ratio >= 1.35:
        return f"灌水 <b>{ratio:.2f}x</b> 🔴"
    if ratio >= 1.15:
        return f"溢價 {ratio:.2f}x 🟡"
    return f"實價 {ratio:.2f}x 🟢"


def _extract_pool_sig(p_meta: dict) -> tuple[bool, int, tuple]:
    rem_raw = p_meta.get("undrawn_count")
    if rem_raw is None:
        rem_raw = p_meta.get("total_remaining")
    if rem_raw is None:
        rem_raw = p_meta.get("card_inventory")
    up_str = str(p_meta.get("updated_at") or "").strip()
    drawn_str = str(p_meta.get("total_drawn") if p_meta.get("total_drawn") is not None else "")
    price_str = str(p_meta.get("card_draw_price") if p_meta.get("card_draw_price") is not None else "")
    sig_valid = (rem_raw is not None) and bool(up_str)
    rem_int = int(_safe_float(rem_raw, -1.0)) if rem_raw is not None else -1
    return sig_valid, rem_int, (str(rem_raw), up_str, drawn_str, price_str)


def recalc_cached_pools() -> None:
    """當市價快取或 /pc、/diamond 參數更新時，直接利用記憶體明細快照即時重算 latest_pools"""
    global latest_pools
    if not _pool_snapshot_cache:
        return
    recomputed = []
    for pid_int, entry in list(_pool_snapshot_cache.items()):
        try:
            recomputed.append(calc_pool_metrics(pid_int, entry["info"], entry["meta"]))
        except Exception:
            pass
    if recomputed:
        recomputed.sort(key=lambda x: x["roi"], reverse=True)
        latest_pools = recomputed


def _is_soft_rate_limit_msg(res_json) -> bool:
    if not isinstance(res_json, dict):
        return False
    msg = str(res_json.get("msg") or "")
    return any(k in msg.lower() for k in ("頻繁", "频繁", "too many", "rate limit", "稍後再試", "稍后再试"))


def fetch_single_pool(p_meta: dict, abort_event: threading.Event = None):
    global _api_backoff_until
    if abort_event and abort_event.is_set():
        return None
    pid = p_meta.get("card_sort_id")
    try:
        pid_int = int(pid)
        r = get_session().post(
            EP["api_detail"],
            headers=API_HEADERS,
            json={"page": "1", "limit": "9999", "card_sort_id": str(pid_int)},
            timeout=15
        )
        time.sleep(0.25)
        if r.headers.get("x-maintenance-enabled") == "1" or r.status_code in (429, 503):
            _api_backoff_until = max(_api_backoff_until, time.time() + 60)
            if abort_event:
                abort_event.set()
            safe_print(f"[Backoff] Pool #{pid} HTTP {r.status_code}, pausing 60s")
            return None
        if r.status_code != 200:
            safe_print(f"[Fetch] Pool #{pid} HTTP {r.status_code}")
            return None
        res_json = r.json()
        if _is_soft_rate_limit_msg(res_json):
            _api_backoff_until = max(_api_backoff_until, time.time() + 45)
            if abort_event:
                abort_event.set()
            safe_print(f"[Backoff] Pool #{pid} soft rate-limit, pausing 45s")
            return None
        if res_json and isinstance(res_json.get("results"), dict):
            info = res_json["results"]
            _, _, sig = _extract_pool_sig(p_meta)
            return pid_int, sig, info, p_meta
    except Exception as e:
        safe_print(f"[Fetch] Pool #{pid} {type(e).__name__}")
    return None


def scan_all_pools() -> list:
    global last_scan_error, _api_backoff_until
    last_scan_error = ""
    _last_full_scan_meta["seen_pids"] = set()
    _last_full_scan_meta["all_count"] = 0
    now_ts = time.time()
    if now_ts < _api_backoff_until:
        wait_rem = int(_api_backoff_until - now_ts)
        last_scan_error = f"API 維護/限速退避中（尚餘 {wait_rem}s）"
        safe_print(f"[Scan] Backoff active ({wait_rem}s remaining)")
        return []

    status_code = None
    try:
        r = get_session().post(
            EP["api_list"],
            headers=API_HEADERS,
            json={"page": "1", "limit": "100", "brand": ""},
            timeout=15
        )
        status_code = r.status_code
        if r.headers.get("x-maintenance-enabled") == "1" or r.status_code in (429, 503):
            _api_backoff_until = max(_api_backoff_until, time.time() + 60)
            err = f"伺服器維護或限速中 [HTTP {r.status_code}, x-maintenance-enabled={r.headers.get('x-maintenance-enabled')}]"
            safe_print(f"[Scan] Maintenance/rate-limit HTTP {r.status_code}")
            last_scan_error = err
            return []
        if r.status_code != 200:
            err = f"HTTP 狀態碼異常 [{r.status_code}]"
            safe_print(f"[Scan] HTTP {r.status_code}")
            last_scan_error = err
            return []

        res_json = r.json()
        if _is_soft_rate_limit_msg(res_json):
            _api_backoff_until = max(_api_backoff_until, time.time() + 45)
            err = f"觸發平台軟限流退避 45s (msg: {res_json.get('msg', '')})"
            safe_print("[Scan] Soft rate-limit detected, pausing 45s")
            last_scan_error = err
            return []
        results_data = res_json.get("results")
        expected_all_count = 0
        if isinstance(results_data, dict):
            pools_meta = results_data.get("data", [])
            expected_all_count = int(_safe_float(results_data.get("AllCount"), 0.0))
        elif isinstance(results_data, list):
            pools_meta = results_data
        else:
            pools_meta = []

        if not pools_meta:
            err = f"API 未回傳任何卡池資料 (msg: {res_json.get('msg', '無')})"
            safe_print("[Scan] Empty list response")
            last_scan_error = err
            return []

    except Exception as e:
        status_info = f" [HTTP {status_code}]" if status_code is not None else ""
        err = redact_log(f"請求/解析異常{status_info}: {type(e).__name__}")
        safe_print(f"[Scan] Error{status_info}: {type(e).__name__}")
        last_scan_error = err
        return []

    results = []
    to_fetch = []
    seen_pids = set()

    for p in pools_meta:
        try:
            pid_int = int(p.get("card_sort_id"))
        except (TypeError, ValueError):
            continue
        seen_pids.add(pid_int)
        sig_valid, rem_int, sig = _extract_pool_sig(p)
        cached = _pool_snapshot_cache.get(pid_int)
        if cached and sig_valid and cached["sig"] == sig and (now_ts - cached["ts"] < 900 or rem_int == 0):
            cached["meta"] = p
            results.append(calc_pool_metrics(pid_int, cached["info"], p))
        else:
            to_fetch.append(p)

    _last_full_scan_meta["seen_pids"] = set(seen_pids)
    _last_full_scan_meta["all_count"] = expected_all_count

    # 僅在取得完整列表時清除已下架卡池之舊快照，避免短暫維護截斷誤清
    if len(seen_pids) >= MIN_FULL_LIST_POOLS and (expected_all_count <= 0 or len(seen_pids) >= min(expected_all_count, 100)):
        for old_pid in list(_pool_snapshot_cache.keys()):
            if old_pid not in seen_pids:
                _pool_snapshot_cache.pop(old_pid, None)

    if to_fetch:
        abort_event = threading.Event()
        with ThreadPoolExecutor(max_workers=3) as executor:
            futures = [executor.submit(fetch_single_pool, p, abort_event) for p in to_fetch]
            for f in as_completed(futures):
                try:
                    fetched = f.result()
                    if fetched:
                        pid_int, sig, info, p_meta = fetched
                        _pool_snapshot_cache[pid_int] = {
                            "sig": sig,
                            "info": info,
                            "meta": p_meta,
                            "ts": time.time(),
                        }
                        results.append(calc_pool_metrics(pid_int, info, p_meta))
                except Exception as e:
                    safe_print(f"[Parse] {type(e).__name__}")

    results.sort(key=lambda x: x["roi"], reverse=True)
    return results


def check_offline_pools(seen_pids: set, expected_all_count: int = 0, silent: bool = False) -> bool:
    """
    比對完整卡池列表與 active_pool_ids，偵測官方直接下架／隱藏之卡池：
    - 嚴格防誤報守衛：全站列表須 >= MIN_FULL_LIST_POOLS、未遭分頁截斷、且未單次蒸發 >40% 卡池。
    - 連續 OFFLINE_CONFIRM_STREAK 次完整列表未出現才確認下架，同時加入 offline_pool_ids 並重置 alerted_history，
      確保日後原 ID 重新上架時 20 秒內必定秒報；若為 WATCHED_POOL_IDS 則立即推播下架通知。
    """
    global latest_pools
    if not seen_pids or not active_pool_ids:
        return False
    if len(seen_pids) < MIN_FULL_LIST_POOLS:
        return False
    if expected_all_count > 0 and len(seen_pids) < min(expected_all_count, 100):
        return False
    if len(seen_pids) < int(len(active_pool_ids) * 0.6):
        safe_print(f"[Offline] Guard triggered: seen={len(seen_pids)} vs active={len(active_pool_ids)}, skipping")
        return False

    for pid in seen_pids:
        _missing_streak.pop(pid, None)

    missing = sorted(active_pool_ids - seen_pids)
    if not missing:
        return False

    state_changed = False
    confirmed_offline = []

    for pid in missing:
        streak = OFFLINE_CONFIRM_STREAK if silent else (_missing_streak.get(pid, 0) + 1)
        if streak < OFFLINE_CONFIRM_STREAK:
            _missing_streak[pid] = streak
            continue

        _missing_streak.pop(pid, None)
        active_pool_ids.discard(pid)
        offline_pool_ids.add(pid)
        alerted_history.pop(pid, None)
        _pool_snapshot_cache.pop(pid, None)
        confirmed_offline.append(pid)
        state_changed = True
        safe_print(f"[Offline] Pool #{pid} confirmed delisted/offline")

        if not silent and pid in WATCHED_POOL_IDS and pid not in MUTED_POOL_IDS:
            pname = pool_names.get(pid) or f"Pool #{pid}"
            prev_rem = last_rems.get(pid)
            prev_price = last_prices.get(pid, 0.0)
            rem_str = f"{prev_rem} 張" if prev_rem is not None else "未知"
            price_str = f"${prev_price:.2f}" if prev_price > 0 else "未知"
            msg = (
                f"⚠️ 📴 <b>關注池「已下架／隱藏」通知！</b>\n\n"
                f"🎯 <b>#{pid} {esc(pname)}</b> 🔭\n"
                f"💰 下架前單抽: <b>{price_str}</b> | 📦 下架前剩餘: <b>{rem_str}</b>\n"
                f"📊 全站目前在架卡池數: <b>{len(seen_pids)}</b> 池\n\n"
                f"🔄 <i>已自動標記為離線並重置推播鎖，若官方日後重新上架（原 ID 重開），{FAST_SCAN_INTERVAL_SEC} 秒狙擊手將第一時間秒報！</i>"
            )
            send_tg(msg)

    if confirmed_offline and latest_pools:
        off_set = set(confirmed_offline)
        latest_pools = [p for p in latest_pools if p["id"] not in off_set]

    return state_changed


def fast_snipe_check() -> list:
    """
    20 秒輕量級高頻狙擊：
    僅發送 1 次列表請求偵測所有池的 (rem, price, updated_at)：
    - 同步檢查是否有卡池從完整列表下架（確認後立即推播關注池下架並標記離線待重開）。
    - 若偵測到下架重開、0 -> >0 補貨重開、單抽降價、新上架 ID、關注池庫存變動（開抽/售罄）、
      或小池/高實卡池異動，才拉取異動池明細（優先處理關注池與重開池，閒置時 0 次詳情請求）。
    """
    global _api_backoff_until, latest_pools
    now_ts = time.time()
    if now_ts < _api_backoff_until:
        return []

    try:
        r = get_session().post(
            EP["api_list"],
            headers=API_HEADERS,
            json={"page": "1", "limit": "100", "brand": ""},
            timeout=12
        )
        if r.headers.get("x-maintenance-enabled") == "1" or r.status_code in (429, 503):
            _api_backoff_until = max(_api_backoff_until, time.time() + 60)
            return []
        if r.status_code != 200:
            return []
        res_json = r.json()
        if _is_soft_rate_limit_msg(res_json):
            _api_backoff_until = max(_api_backoff_until, time.time() + 45)
            safe_print("[FastSnipe] Soft rate-limit detected, pausing 45s")
            return []
        results_data = res_json.get("results")
        expected_all_count = int(_safe_float(results_data.get("AllCount"), 0.0)) if isinstance(results_data, dict) else 0
        pools_meta = (
            results_data.get("data", []) if isinstance(results_data, dict)
            else (results_data if isinstance(results_data, list) else [])
        )
        if not pools_meta:
            return []
    except Exception:
        return []

    # 先蒐集完整列表 ID（含靜音池）做下架偵測，避免靜音池被誤判為消失
    all_seen_pids = set()
    for p in pools_meta:
        try:
            all_seen_pids.add(int(p.get("card_sort_id")))
        except (TypeError, ValueError):
            continue
    if check_offline_pools(all_seen_pids, expected_all_count, silent=False):
        save_state(sync_git=True, force_git=False)

    prev_metrics = {p["id"]: p for p in latest_pools}
    urgent_candidates = []  # (priority, p_meta)

    for p in pools_meta:
        try:
            pid_int = int(p.get("card_sort_id"))
        except (TypeError, ValueError):
            continue
        if pid_int in MUTED_POOL_IDS:
            continue

        sig_valid, rem_int, sig = _extract_pool_sig(p)
        draw_price = _safe_float(p.get("card_draw_price"), 0.0)
        tot_int = int(_safe_float(p.get("total_cards"), 0.0))
        cached = _pool_snapshot_cache.get(pid_int)
        prev_m = prev_metrics.get(pid_int)
        prev_price = last_prices.get(pid_int, 0.0)
        prev_rem = last_rems.get(pid_int)

        is_new = (len(known_pool_ids) > 0 and pid_int not in known_pool_ids)
        is_relisted = (pid_int in offline_pool_ids)
        is_restock = (pid_int in sold_out_pool_ids and rem_int > 0)
        drop_preview = price_tracker.evaluate_drop_alert(
            pid_int,
            prev_price,
            draw_price,
            threshold_pct=PRICE_DROP_ALERT_PCT,
            dry_run=True,
        )
        is_price_drop = bool(drop_preview["should_alert"])
        watched_rem_changed = (pid_int in WATCHED_POOL_IDS and prev_rem is not None and rem_int >= 0 and rem_int != prev_rem)
        is_priority = (
            pid_int in WATCHED_POOL_IDS
            or (0 < tot_int <= 250)
            or (0 < rem_int <= 150)
            or (prev_m and prev_m.get("real_roi", 0.0) >= 85.0 and prev_m.get("voucher_pct", 0.0) < 50.0)
        )
        sig_changed = bool(cached and sig_valid and cached["sig"] != sig)

        if is_relisted or is_restock or watched_rem_changed or (pid_int in WATCHED_POOL_IDS and sig_changed):
            urgent_candidates.append((0, p))
        elif is_new or is_price_drop:
            urgent_candidates.append((1, p))
        elif is_priority and sig_changed:
            urgent_candidates.append((2, p))

    if not urgent_candidates:
        return []

    urgent_candidates.sort(key=lambda item: item[0])
    urgent_metas = [item[1] for item in urgent_candidates]

    # 單次高頻狙擊上限 3 個池（關注池與重開池優先），確保請求頻率安全溫和
    updated_pools = []
    abort_event = threading.Event()
    for p_meta in urgent_metas[:3]:
        fetched = fetch_single_pool(p_meta, abort_event)
        if not fetched:
            continue
        pid_int, sig, info, meta_obj = fetched
        _pool_snapshot_cache[pid_int] = {
            "sig": sig,
            "info": info,
            "meta": meta_obj,
            "ts": time.time(),
        }
        updated_pools.append(calc_pool_metrics(pid_int, info, meta_obj))

    if updated_pools:
        merged = {p["id"]: p for p in latest_pools}
        for up in updated_pools:
            merged[up["id"]] = up
        latest_pools = sorted(merged.values(), key=lambda x: x["roi"], reverse=True)
    return updated_pools


# ======================== 指令處理函式 ========================

def format_buyout_line(p: dict) -> str:
    cost = p["buyout_cost"]
    r_net = p["buyout_real_net"]
    r_prof = p["buyout_real_profit"]
    h_prof = p["buyout_hyb_profit"]
    badge = ""
    if p["rem"] > 0 and p.get("voucher_pct", 0.0) < 50.0:
        if r_prof > 0 and p["unverified_pct"] <= 15.0:
            badge = " 🟢<b>鎖利可包!</b>"
        elif h_prof > 0 and p["unverified_pct"] <= 15.0:
            badge = " 🟡套利可包"
    coin_extra = ""
    if COIN_COST_RATE < 0.995 and p["rem"] > 0 and p.get("voucher_pct", 0.0) < 50.0:
        coin_extra = f" | 折幣淨ROI <b>{p['eff_cash_roi']:.1f}%</b>"
    return (
        f"   🧹 掃尾全包: 成本 <b>${cost:,.0f}</b> → 實拿({SELL_NET_RATE*100:.0f}%) <b>${r_net:,.0f}</b> "
        f"(<b>{r_prof:+,.0f}</b>{badge} | 雙軌 <b>{h_prof:+,.0f}</b>{coin_extra})"
    )


def format_pool_summary_block(idx: int, p: dict, sort_mode: str = "nominal") -> str:
    lim = f" [{esc(p['limit_str'])}]" if p["limit_str"] else ""
    unv = format_unverified_badge(p)
    inf_tag = format_inflation_tag(p["inflation_ratio"])
    header = f"{idx}. <a href='{pool_url(p['id'])}'><b>#{p['id']} {esc(p['name'])}</b></a>{lim}"
    line_base = f"   💰 單抽: <b>{p['price']:.0f}</b> | 📦 剩: <b>{p['rem']}/{p['total']}</b>{unv}"
    line_nom = f"   📊 帳面: <b>{p['roi']:.1f}%</b> (EV {p['ev']:.1f}, Δ{p['delta_roi']:+.1f}%)"
    line_real = f"   💎 實卡: <b>{p['real_roi']:.1f}%</b> (EV {p['real_ev']:.1f}, Δ{p['real_delta_roi']:+.1f}%) | {inf_tag}"
    line_hyb = f"   ♻️ 套利: <b>{p['hybrid_roi']:.1f}%</b> (EV {p['hybrid_ev']:.1f}, 退鑽{DIAMOND_RATE:.2f})"
    line_buyout = format_buyout_line(p)
    line_top = f"   🎁 前排: {esc(p['top_str'])}"
    if sort_mode == "real":
        return "\n".join([header, line_base, line_real, line_hyb, line_buyout, line_nom, line_top])
    if sort_mode == "buyout":
        return "\n".join([header, line_base, line_buyout, line_real, line_hyb, line_top])
    return "\n".join([header, line_base, line_nom, line_real, line_hyb, line_buyout, line_top])


def handle_top() -> str:
    global latest_pools
    if not latest_pools:
        return "⚠️ 目前尚無快取資料，正在背景掃描中，請稍候重試。"
    active = [p for p in latest_pools if p["rem"] > 0 and p["first_tag_rem"] > 0 and p["id"] not in MUTED_POOL_IDS]
    if not active:
        return "ℹ️ 目前全站暫無「有貨且頭獎尚在」的卡池。"
    top10 = active[:10]
    lines = ["🏆 <b>全站帳面回本率 Top 10 (附實卡/套利/掃尾試算)：</b>"]
    for idx, p in enumerate(top10, 1):
        lines.append(format_pool_summary_block(idx, p, sort_mode="nominal"))
    return "\n\n".join(lines)


def handle_real() -> str:
    global latest_pools
    if not latest_pools:
        return "⚠️ 目前尚無快取資料，正在背景掃描中，請稍候重試。"
    active = [p for p in latest_pools if p["rem"] > 0 and p["first_tag_rem"] > 0 and p["id"] not in MUTED_POOL_IDS]
    if not active:
        return "ℹ️ 目前全站暫無「有貨且頭獎尚在」的卡池。"
    real_top10 = sorted(active, key=lambda x: x["real_roi"], reverse=True)[:10]
    lines = ["💎 <b>全站純實卡回本率 Top 10 (剔除灌水真實排名)：</b>"]
    for idx, p in enumerate(real_top10, 1):
        lines.append(format_pool_summary_block(idx, p, sort_mode="real"))
    return "\n\n".join(lines)


def handle_buyout() -> str:
    global latest_pools
    if not latest_pools:
        return "⚠️ 目前尚無快取資料，正在背景掃描中，請稍候重試。"
    active = [p for p in latest_pools if p["rem"] > 0 and p["first_tag_rem"] > 0 and p["id"] not in MUTED_POOL_IDS]
    if not active:
        return "ℹ️ 目前全站暫無「有貨且頭獎尚在」的卡池。"
    buyout_top10 = sorted(
        active,
        key=lambda x: (x["buyout_real_profit"] > 0, x["buyout_real_roi"], x["buyout_hyb_roi"]),
        reverse=True,
    )[:10]
    lines = [f"🧹 <b>尾盤掃尾包池試算 Top 10 (按實卡 {SELL_NET_RATE*100:.0f}% 變現淨率扣除白卡)：</b>"]
    for idx, p in enumerate(buyout_top10, 1):
        lines.append(format_pool_summary_block(idx, p, sort_mode="buyout"))
    return "\n\n".join(lines)


def handle_snipe() -> str:
    global latest_pools
    if not latest_pools:
        return "⚠️ 目前尚無快取資料，正在背景掃描中，請稍候重試。"
    active = [p for p in latest_pools if p["rem"] > 0 and p["first_tag_rem"] > 0 and p["id"] not in MUTED_POOL_IDS]
    if not active:
        return "ℹ️ 目前全站暫無「有貨且頭獎尚在」的卡池。"
    snipe_pools = sorted(active, key=lambda x: x["real_delta_roi"], reverse=True)[:5]
    lines = ["🎯 <b>實卡撿漏指數 ΔROI Top 5 (剔除灌水之真大獎沉底)：</b>"]
    for idx, p in enumerate(snipe_pools, 1):
        lim = f" [{esc(p['limit_str'])}]" if p["limit_str"] else ""
        unv = format_unverified_badge(p)
        inf_tag = format_inflation_tag(p["inflation_ratio"])
        lines.append(
            f"{idx}. <a href='{pool_url(p['id'])}'><b>#{p['id']} {esc(p['name'])}</b></a>{lim}\n"
            f"   🎯 實卡 ΔROI: <b>{p['real_delta_roi']:+.1f}%</b> (實卡 {p['real_roi']:.1f}% / 初 {p['init_real_roi']:.1f}%)\n"
            f"   ♻️ 套利: <b>{p['hybrid_roi']:.1f}%</b> (Δ{p['hybrid_delta_roi']:+.1f}%) | 📊 帳面: <b>{p['roi']:.1f}%</b> ({inf_tag})\n"
            f"   💰 單抽: <b>{p['price']:.0f}</b> | 📦 剩: <b>{p['rem']}/{p['total']}</b>{unv}\n"
            f"{format_buyout_line(p)}\n"
            f"   🎁 前排: {esc(p['top_str'])}"
        )
    return "\n\n".join(lines)


def handle_daily() -> str:
    global latest_pools
    if not latest_pools:
        return "⚠️ 目前尚無快取資料，正在背景掃描中，請稍候重試。"
    keywords = ["每日", "必賺", "新人", "福利", "聖誕", "圣诞", "感謝慶典"]
    daily_pools = [
        p for p in latest_pools
        if p.get("is_event") or bool(p.get("limit_str")) or any(k in p.get("name", "") for k in keywords)
    ]
    if not daily_pools:
        return "ℹ️ 目前全站未發現每日任務或福利限抽卡池。"

    lines = ["🎁 <b>每日任務 / 聖誕與福利限抽卡池狀態：</b>"]
    for p in sorted(daily_pools, key=lambda x: (x["rem"] > 0, x["id"]), reverse=True):
        stock_status = f"剩餘: <b>{p['rem']} / {p['total']}</b> 張" if p["rem"] > 0 else "<b>已售罄 (0 庫存)</b>"
        lim = f" [{esc(p['limit_str'])}]" if p["limit_str"] else ""
        up_time = p.get("updated_at") or "無"
        unv = format_unverified_badge(p)
        coin_line = (
            f"   🪙 印幣回報: <b>{p['coin_roi']:.1f}%</b> (單幣成本 <b>${p['eff_coin_cost']:.3f}</b>)"
            if p.get("voucher_pct", 0.0) >= 50.0 and p.get("coin_roi", 0.0) > 0
            else f"   📊 初始ROI: 帳面 <b>{p['init_roi']:.1f}%</b> / 實卡 <b>{p['init_real_roi']:.1f}%</b> / 套利 <b>{p['init_hybrid_roi']:.1f}%</b>{unv}"
        )
        lines.append(
            f"• <a href='{pool_url(p['id'])}'><b>#{p['id']} {esc(p['name'])}</b></a>{lim}\n"
            f"   📦 狀態: {stock_status} | 💰 單抽: <b>{p['price']:.2f}</b> | 🛡️ 保底: <b>{p['min_unit']:.1f}</b>\n"
            f"{coin_line}\n"
            f"   🕒 最後異動: <code>{esc(up_time)}</code>"
        )
    return "\n\n".join(lines)


def handle_xmas() -> str:
    """🎄 聖誕活動、每日任務解鎖門檻與「兩階段複利套利」作戰面板"""
    global latest_pools
    if not latest_pools:
        return "⚠️ 目前尚無快取資料，正在背景掃描中，請稍候重試。"

    xmas_pools = [p for p in latest_pools if any(k in p.get("name", "") for k in ("聖誕", "圣诞", "感謝慶典"))]
    recharge_daily = [p for p in latest_pools if p.get("req_recharge", 0) > 0 and p not in xmas_pools]
    member_daily = [p for p in latest_pools if p.get("member_name")]

    lines = ["🎄 <b>聖誕活動 & 每日印幣複利作戰面板：</b>"]

    if xmas_pools:
        lines.append("\n<b>① 聖誕簽到 & 感謝慶典池：</b>")
        for p in sorted(xmas_pools, key=lambda x: x["id"], reverse=True):
            gate = f" [{esc(p['gate_str'])}]" if p["gate_str"] else ""
            if p.get("voucher_pct", 0.0) >= 80.0:
                val_str = f"🪙 <b>+{p['coin_roi'] - 100:.1f}% 印幣</b> (成本 <b>${p['eff_coin_cost']:.3f}/幣</b>)"
            else:
                val_str = f"💎 實卡 <b>{p['real_roi']:.1f}%</b> | 掃尾 <b>{p['buyout_real_profit']:+,.0f}</b>"
            lines.append(
                f"• <a href='{pool_url(p['id'])}'><b>#{p['id']} {esc(p['name'])}</b></a>{gate}\n"
                f"  💰 ${p['price']:.2f} | 剩 {p['rem']}/{p['total']} | {val_str}"
            )

    if recharge_daily:
        lines.append("\n<b>② 新版每日充值任務池：</b>")
        for p in sorted(recharge_daily, key=lambda x: x["id"], reverse=True):
            gate = f" [{esc(p['gate_str'])}]" if p["gate_str"] else ""
            lines.append(
                f"• <a href='{pool_url(p['id'])}'><b>#{p['id']} {esc(p['name'])}</b></a>{gate}\n"
                f"  💰 ${p['price']:.0f} | 剩 {p['rem']}/{p['total']} | 🪙 印幣 <b>{p['coin_roi']:.1f}%</b> (成本 ${p['eff_coin_cost']:.3f}/幣) | 實卡 {p['real_roi']:.1f}%"
            )

    if member_daily:
        lines.append("\n<b>③ 會員等級每日任務（⚠️注意結束日期）：</b>")
        for p in sorted(member_daily, key=lambda x: x["id"], reverse=True):
            gate = f" [{esc(p['gate_str'])}]" if p["gate_str"] else ""
            lines.append(
                f"• <a href='{pool_url(p['id'])}'><b>#{p['id']} {esc(p['name'])}</b></a>{gate}\n"
                f"  💰 ${p['price']:.0f} | 剩 {p['rem']}/{p['total']} | 🪙 印幣 <b>{p['coin_roi']:.1f}%</b> (成本 ${p['eff_coin_cost']:.3f}/幣)"
            )

    # 兩階段複利套利試算：僅篩選純兌換券印幣池 (voucher_pct >= 80%) 計算真實無風險進幣成本
    mint_pools = [
        p for p in (xmas_pools + recharge_daily + member_daily)
        if p["rem"] > 0 and p.get("voucher_pct", 0.0) >= 80.0
        and p.get("coin_roi", 0) >= 104.0 and 0.5 <= p.get("eff_coin_cost", 0) <= 1.0
    ]
    best_coin_cost = min((p["eff_coin_cost"] for p in mint_pools), default=0.909)
    phys_candidates = [
        p for p in latest_pools
        if p["rem"] > 0 and p["first_tag_rem"] > 0 and p["id"] not in MUTED_POOL_IDS
        and p.get("voucher_pct", 0.0) < 30.0 and p.get("unverified_pct", 100.0) <= 35.0
    ]
    phys_top3 = sorted(phys_candidates, key=lambda x: x["buyout_real_roi"], reverse=True)[:3]

    if phys_top3:
        lines.append(f"\n💡 <b>兩階段複利試算（以印幣成本 ${best_coin_cost:.3f}/幣 × {SELL_NET_RATE*100:.0f}% 變現）：</b>")
        for p in phys_top3:
            comp_roi = p["buyout_real_roi"] / best_coin_cost
            tag = " 🟢<b>正期望套利!</b>" if comp_roi >= 100.0 else ""
            lines.append(
                f"• <b>#{p['id']} {esc(p['name'])}</b> (剩 {p['rem']}/{p['total']})\n"
                f"  原現金淨ROI {p['buyout_real_roi']:.1f}% → 折幣實戰 <b>{comp_roi:.1f}%</b>{tag}"
            )
        lines.append(f"\n<i>可輸入 <code>/coincost {best_coin_cost:.2f}</code> 套用至全站試算，或 <code>/sim 74 10</code> 模擬抽數勝率。</i>")

    return "\n".join(lines)


def handle_sim(arg: str) -> str:
    """🧮 超幾何分布抽卡模擬器：精算勝率、回本張數、VaR 90% 回撤與動態止盈線"""
    global _api_backoff_until
    parts = arg.strip().split()
    if not parts or not (parts[0].isascii() and parts[0].isdigit()):
        return "⚠️ 請輸入卡池 ID 與抽數，例如：<code>/sim 74 10</code> 或 <code>/sim 68 11</code>"
    pid = int(parts[0])
    n_draws = 10
    if len(parts) >= 2:
        if parts[1].isascii() and parts[1].isdigit():
            n_draws = int(parts[1])
        else:
            return "⚠️ 抽數必須為正整數，例如：<code>/sim 74 10</code>"
    if n_draws <= 0:
        return "⚠️ 抽數必須大於 0。"

    try:
        r = get_session().post(
            EP["api_detail"],
            headers=API_HEADERS,
            json={"page": "1", "limit": "9999", "card_sort_id": str(pid)},
            timeout=15
        )
        if r.headers.get("x-maintenance-enabled") == "1" or r.status_code in (429, 503):
            _api_backoff_until = max(_api_backoff_until, time.time() + 60)
            return f"⚠️ 伺服器維護或限流中 (HTTP {r.status_code})，請稍候再試。"
        if r.status_code != 200:
            return f"❌ 查詢卡池 #{pid} 失敗 (HTTP {r.status_code})"
        info = (r.json() or {}).get("results")
        if not info or not isinstance(info, dict):
            return f"❌ 找不到卡池 #{pid}。"

        m = calc_pool_metrics(pid, info, {})
        N = m["rem"]
        price = m["price"]
        if N <= 0 or price <= 0:
            return f"ℹ️ 卡池 <b>#{pid} {esc(m['name'])}</b> 目前已售罄（剩 0 張），無法模擬。可使用 <code>/watch {pid}</code> 監控補貨重開！"

        n = min(n_draws, N)
        stats = info.get("tag_stats") or {}
        data = info.get("data") or {}
        raw_order = info.get("card_tag_order")
        order = raw_order if (isinstance(raw_order, list) and len(raw_order) > 0) else list(stats.keys())

        # 建立精確的剩餘每張卡「扣摩擦後實拿淨值 (cash_net)」與「原始實卡值 (real)」陣列
        slot_cash = []
        slot_real = []
        tier_summaries = []
        first_tag_u = 0
        first_tag_cash = 0.0
        first_tag_real = 0.0

        for idx_t, tag in enumerate(order):
            st = stats.get(tag)
            if not st:
                continue
            u = int(st.get("undrawn") or 0)
            if u <= 0:
                continue
            items = data.get(tag) or []
            in_stock = [c for c in items if int(c.get("card_stock") or 0) > 0]
            stock_cnt = sum(int(c.get("card_stock") or 0) for c in in_stock)
            is_pc = "pc" in tag.lower()

            tier_vals_cash = []
            tier_vals_real = []
            if items and stock_cnt == u:
                for c in in_stock:
                    stk = int(c.get("card_stock") or 0)
                    _pn, p_real, _ph, _ver, src, _cv = resolve_card_values(c)
                    c_net = 0.0 if src in ("bulk", "voucher") else (p_real * SELL_NET_RATE)
                    tier_vals_cash.extend([c_net] * stk)
                    tier_vals_real.extend([p_real] * stk)
            elif in_stock and stock_cnt > 0:
                vals_s = [resolve_card_values(c) for c in in_stock]
                stocks = [int(c.get("card_stock") or 0) for c in in_stock]
                avg_r = sum(v[1] * s for v, s in zip(vals_s, stocks)) / stock_cnt
                avg_c = sum((0.0 if v[4] in ("bulk", "voucher") else v[1] * SELL_NET_RATE) * s for v, s in zip(vals_s, stocks)) / stock_cnt
                tier_vals_cash = [avg_c] * u
                tier_vals_real = [avg_r] * u
            else:
                fb = PC_PACK_VALUE if is_pc else 0.0
                avg_c = fb * SELL_NET_RATE if is_pc else 0.0
                tier_vals_cash = [avg_c] * u
                tier_vals_real = [fb] * u

            if idx_t == 0:
                first_tag_u = u
                first_tag_cash = sum(tier_vals_cash) / len(tier_vals_cash) if tier_vals_cash else 0.0
                first_tag_real = sum(tier_vals_real) / len(tier_vals_real) if tier_vals_real else 0.0
            slot_cash.extend(tier_vals_cash)
            slot_real.extend(tier_vals_real)
            tier_summaries.append((tag, u, sum(tier_vals_cash) / len(tier_vals_cash)))

        # 若總槽位與 N 略有偏差（防呆），補齊或截斷
        actual_N = len(slot_cash)
        if actual_N == 0:
            return f"❌ 卡池 #{pid} 無有效剩餘卡片資料。"
        n = min(n, actual_N)
        total_cost = n * price
        eff_cost = total_cost * COIN_COST_RATE

        # 判斷是否為純 2 層結構（例如 #68 糖超真2份1 / #74 月伊真2份1），可用 100% 精準超幾何解析解！
        unique_vals = sorted(set(round(x, 2) for x in slot_cash))
        stop_line_str = ""
        exact_mode = False

        if len(tier_summaries) == 2 and len(unique_vals) <= 2 and first_tag_u > 0:
            exact_mode = True
            K = first_tag_u
            other_cash = tier_summaries[1][2]
            other_real = (sum(slot_real) - first_tag_u * first_tag_real) / max(1, actual_N - K)
            denom = math.comb(actual_N, n)
            dist = []
            for k in range(max(0, n - (actual_N - K)), min(n, K) + 1):
                prob = math.comb(K, k) * math.comb(actual_N - K, n - k) / denom
                net_val = k * first_tag_cash + (n - k) * other_cash
                pnl = net_val - total_cost
                pnl_eff = net_val - eff_cost
                dist.append((k, prob, net_val, pnl, pnl_eff))

            mean_pnl = sum(p * pnl for _, p, _, pnl, _ in dist)
            mean_pnl_eff = sum(p * pe for _, p, _, _, pe in dist)
            win_prob = sum(p for _, p, _, pnl, _ in dist if pnl > 0) * 100.0
            win_prob_eff = sum(p for _, p, _, _, pe in dist if pe > 0) * 100.0
            be_hits = next((k for k, _, _, pnl, _ in dist if pnl >= 0), None)
            be_hits_eff = next((k for k, _, _, _, pe in dist if pe >= 0), None)

            # 計算分位數 (10%, 50%, 90%)
            def _quantile(q: float) -> float:
                acc = 0.0
                for _, p, _, pnl, _ in dist:
                    acc += p
                    if acc >= q:
                        return pnl
                return dist[-1][3]

            var90 = _quantile(0.10)
            med_pnl = _quantile(0.50)
            top10 = _quantile(0.90)

            # 動態止盈線：計算抽完 n 抽拿走 k 張大獎後，剩餘池子的 9 折實卡淨 ROI
            rem_after = actual_N - n
            if rem_after > 0:
                stop_k = None
                for k, _, _, _, _ in dist:
                    rem_k = K - k
                    rem_ev_net = (rem_k * first_tag_cash + (rem_after - rem_k) * other_cash) / rem_after
                    rem_roi_net = (rem_ev_net / (price * COIN_COST_RATE)) * 100.0
                    if rem_roi_net < 95.0:
                        stop_k = (k, rem_k, rem_after, rem_roi_net)
                        break
                if stop_k:
                    sk, rk, ra, rroi = stop_k
                    stop_line_str = (
                        f"🛑 <b>動態止盈線：</b> 若 {n} 抽中 ≥ <b>{sk} 張</b>頭獎，"
                        f"剩餘池僅剩 {rk}/{ra} 張（折幣淨ROI跌至 <b>{rroi:.1f}%</b>），建議立刻止盈收手！"
                    )
                else:
                    stop_line_str = f"🟢 <b>尾盤優勢：</b> 抽完 {n} 抽後剩餘池實卡淨值仍具優勢，可視剩餘張數決定是否續抽。"
            be_str = f"≥ <b>{be_hits} 張</b>頭獎" if be_hits is not None else "無法靠單次大獎回本"
            if COIN_COST_RATE < 0.995 and be_hits_eff is not None and be_hits_eff != be_hits:
                be_str += f"（折幣進場僅需 ≥ <b>{be_hits_eff} 張</b>）"
        else:
            # 多賞別卡池：精準頭獎命中率 + 6,000 次不放回精確抽樣分佈
            rng = random.Random(42)
            trials = 6000
            pnls = []
            pnls_eff = []
            if n == actual_N:
                s_val = sum(slot_cash)
                pnls = [s_val - total_cost]
                pnls_eff = [s_val - eff_cost]
            else:
                for _ in range(trials):
                    picked = rng.sample(slot_cash, n)
                    s_val = sum(picked)
                    pnls.append(s_val - total_cost)
                    pnls_eff.append(s_val - eff_cost)
            pnls.sort()
            mean_pnl = sum(pnls) / len(pnls)
            mean_pnl_eff = sum(pnls_eff) / len(pnls_eff)
            win_prob = sum(1 for x in pnls if x > 0) / len(pnls) * 100.0
            win_prob_eff = sum(1 for x in pnls_eff if x > 0) / len(pnls_eff) * 100.0
            var90 = pnls[int(0.10 * (len(pnls) - 1))]
            med_pnl = pnls[len(pnls) // 2]
            top10 = pnls[int(0.90 * (len(pnls) - 1))]
            p_hit1 = (1.0 - math.comb(actual_N - first_tag_u, n) / math.comb(actual_N, n)) * 100.0 if (first_tag_u > 0 and actual_N - first_tag_u >= n) else (100.0 if first_tag_u > 0 else 0.0)
            be_str = f"中 ≥1 張「{esc(m['first_tag_name'])}」機率 <b>{p_hit1:.2f}%</b>（餘 {first_tag_u}/{actual_N}）"

        mode_label = "精確超幾何解析" if exact_mode else "不放回蒙地卡羅 6,000 次"
        lines = [
            f"🧮 <b>抽卡量化模擬：#{pid} {esc(m['name'])}</b>",
            f"🎯 模擬抽數: <b>{n} 抽</b>（目前餘 {actual_N} 張）| 方式: <i>{mode_label}</i>",
            f"💰 總投入: <b>${total_cost:,.0f}</b>（實卡按 {SELL_NET_RATE*100:.0f}% 變現淨得計）",
            f"📊 <b>期望現金淨利：</b> <b>{mean_pnl:+,.0f}</b>（淨ROI <b>{(total_cost + mean_pnl) / total_cost * 100:.1f}%</b>）",
            f"🏆 <b>獲利勝率 P(&gt;0)：</b> <b>{win_prob:.1f}%</b> | {be_str}",
            f"📉 <b>風險分佈：</b> 最差10%(VaR90) <b>{var90:+,.0f}</b> | 中位數 <b>{med_pnl:+,.0f}</b> | 前10% <b>{top10:+,.0f}</b>",
        ]
        if COIN_COST_RATE < 0.995:
            lines.append(
                f"🪙 <b>折價進幣 ({COIN_COST_RATE:.2f})：</b> 實投 ${eff_cost:,.0f} → 期望淨利 <b>{mean_pnl_eff:+,.0f}</b>（勝率 <b>{win_prob_eff:.1f}%</b>）"
            )
        if stop_line_str:
            lines.append(stop_line_str)
        if m["unverified_cnt"] > 0:
            lines.append(f"⚠️ <i>本池含 {m['unverified_cnt']} 款未驗價卡（佔 {m['unverified_pct']:.0f}%），可用 /price 自訂估值校準。</i>")
        return "\n".join(lines)
    except Exception as e:
        return f"❌ 模擬卡池 #{pid} 時發生例外：{esc(redact_log(e))}"


def get_pool_detail(pid: int) -> str:
    """即時抓取單池完整明細，並列帳面與真實市價"""
    global _api_backoff_until
    try:
        r = get_session().post(
            EP["api_detail"],
            headers=API_HEADERS,
            json={"page": "1", "limit": "9999", "card_sort_id": str(pid)},
            timeout=15
        )
        if r.headers.get("x-maintenance-enabled") == "1" or r.status_code in (429, 503):
            _api_backoff_until = max(_api_backoff_until, time.time() + 60)
            return f"⚠️ 伺服器目前維護或觸發限流保護 (HTTP {r.status_code})，請稍候再試。"
        if r.status_code != 200:
            return f"❌ 查詢卡池 #{pid} 失敗 (HTTP {r.status_code})"
        res_json = r.json()
        info = res_json.get("results")
        if not info or not isinstance(info, dict):
            return f"❌ 找不到卡池 #{pid}，請確認卡池編號是否正確。"

        name = info.get("card_sort_name", f"Pool #{pid}")
        price = _safe_float(info.get("card_draw_price"), 0.0)
        rem = int(_safe_float(info.get("total_remaining"), 0.0))
        stats = info.get("tag_stats") or {}
        data = info.get("data") or {}
        raw_order = info.get("card_tag_order")
        order = raw_order if (isinstance(raw_order, list) and len(raw_order) > 0) else list(stats.keys())

        m = calc_pool_metrics(pid, info, {})
        inf_tag = format_inflation_tag(m["inflation_ratio"])
        unv_line = (
            f"⚠️ <b>未驗價警示：</b> 含 {m['unverified_cnt']} 款未驗價卡（佔剩餘帳面價值 {m['unverified_pct']:.1f}%，可用 /price 自訂估值）"
            if m["unverified_cnt"] > 0 else "✅ <b>驗價完整度：</b> 100% 在庫卡片均已驗價"
        )
        gate_line = f"🔐 <b>解鎖/限抽條件：</b> {esc(m['limit_str'])}" if m["limit_str"] else ""
        coin_line = (
            f"🪙 <b>印幣回報：</b> <b>{m['coin_roi']:.1f}%</b>（單幣成本 <b>${m['eff_coin_cost']:.3f}</b>）"
            if m.get("voucher_pct", 0.0) >= 50.0 and m.get("coin_roi", 0.0) > 0 else ""
        )

        lines = [
            f"🔍 <b>卡池詳情：#{pid} {esc(name)}</b>",
            f"💰 單抽: <b>{price:.2f}</b> | 📦 總剩餘: <b>{rem} / {m['total']}</b> 張 | 🛡️ 保底: <b>{m['min_unit']:.1f}</b>",
        ]
        if gate_line:
            lines.append(gate_line)
        lines.extend([
            f"📊 <b>帳面</b>: ROI <b>{m['roi']:.1f}%</b> (Δ{m['delta_roi']:+.1f}%) | EV <b>{m['ev']:.1f}</b>",
            f"💎 <b>實卡</b>: ROI <b>{m['real_roi']:.1f}%</b> (Δ{m['real_delta_roi']:+.1f}%) | EV <b>{m['real_ev']:.1f}</b> | {inf_tag}",
            f"♻️ <b>套利</b>: ROI <b>{m['hybrid_roi']:.1f}%</b> (Δ{m['hybrid_delta_roi']:+.1f}%) | EV <b>{m['hybrid_ev']:.1f}</b> (退鑽{DIAMOND_RATE:.2f})",
        ])
        if coin_line:
            lines.append(coin_line)
        lines.extend([
            format_buyout_line(m).strip(),
            unv_line,
            "",
            "<b>📋 各賞別即時明細 (帳面 vs SNKRDUNK實價)：</b>"
        ])

        for tag in order:
            st = stats.get(tag)
            if not st:
                continue
            u, t = int(st.get("undrawn") or 0), int(st.get("total") or 0)
            prob = (u / rem * 100) if rem > 0 else 0.0

            items = data.get(tag) or []
            val_map = {id(c): resolve_card_values(c) for c in items}
            in_stock = [c for c in items if int(c.get("card_stock") or 0) > 0]
            if in_stock:
                total_nom = sum(val_map[id(c)][0] * int(c.get("card_stock") or 0) for c in in_stock)
                total_real = sum(val_map[id(c)][1] * int(c.get("card_stock") or 0) for c in in_stock)
                total_cnt = sum(int(c.get("card_stock") or 0) for c in in_stock)
                avg_nom = total_nom / total_cnt if total_cnt > 0 else 0.0
                avg_real = total_real / total_cnt if total_cnt > 0 else 0.0
            elif items:
                vals = [val_map[id(c)] for c in items]
                avg_nom = sum(v[0] for v in vals) / len(vals)
                avg_real = sum(v[1] for v in vals) / len(vals)
            else:
                avg_nom = avg_real = PC_PACK_VALUE if "pc" in tag.lower() else 0.0

            tag_line = f"• <b>{esc(tag)}</b>: 剩 <b>{u}/{t}</b> ({prob:.2f}%) | 帳均<b>${avg_nom:.0f}</b> / 實均<b>${avg_real:.0f}</b>"
            lines.append(tag_line)

            tag_lower = tag.lower()
            is_filler = any(k in tag_lower for k in ["5等", "五等", "6等", "六等", "7等", "七等", "pc", "白卡", "末賞"])
            if not is_filler and in_stock:
                for c in sorted(in_stock, key=lambda x: _safe_float(x.get("card_price"), 0.0), reverse=True)[:4]:
                    c_name = clean_card_name(c.get("card_name") or "卡片")
                    c_stk = int(c.get("card_stock") or 0)
                    p_nom, p_real, _p_hyb, is_ver, src, c_val = val_map[id(c)]
                    mp_item = market_cache.lookup(c)
                    sold_hkd = mp_item.get("sold_hkd") if mp_item else None
                    sold_hint = f"/成${sold_hkd:.0f}" if sold_hkd else ""
                    if src == "voucher":
                        price_info = f"🪙 面額{c_val:.0f}幣 (帳${p_nom:.0f})"
                    elif is_ver:
                        ratio = (p_nom / p_real) if p_real > 0 else 0.0
                        action = "📦提貨" if p_real >= p_nom * DIAMOND_RATE else "💎退鑽"
                        tag_src = "🏷️自訂" if src == "custom" else ""
                        ratio_str = f" {ratio:.2f}x" if ratio > 0 else ""
                        price_info = f"帳${p_nom:.0f}→實<b>${p_real:.0f}</b>{sold_hint}{ratio_str} {tag_src}{action}"
                    else:
                        price_info = f"帳${p_nom:.0f} ⚠️未驗價"
                    lines.append(f"  └ <code>{esc(c_name[:38])}</code> ({price_info} x{c_stk})")
                if len(in_stock) > 4:
                    lines.append(f"  └ ... 其餘 {len(in_stock) - 4} 款")

        lines.append(f"\n💡 <i>可用 <code>/sim {pid} 10</code> 模擬 10 抽勝率與止盈線，或 <code>/watch {pid}</code> 加入 {FAST_SCAN_INTERVAL_SEC}s 狙擊追蹤</i>")
        lines.append(f"👉 <a href='{pool_url(pid)}'>點擊打開網頁抽卡</a>")
        return "\n".join(lines)
    except Exception as e:
        return f"❌ 獲取卡池 #{pid} 明細時發生例外：{esc(redact_log(e))}"


def handle_mute(arg: str) -> str:
    arg_s = arg.strip()
    if not (arg_s.isascii() and arg_s.isdigit()):
        return "⚠️ 請輸入正確的卡池 ID，例如：<code>/mute 40</code>"
    pid = int(arg_s)
    MUTED_POOL_IDS.add(pid)
    save_state(sync_git=True, force_git=True)
    muted_list = sorted(list(MUTED_POOL_IDS))
    return f"🔇 已將卡池 <b>#{pid}</b> 加入靜音名單。\n目前靜音卡池：<code>{muted_list}</code>\n<i>(已同步至 GitHub 永久記憶)</i>"


def handle_unmute(arg: str) -> str:
    arg_s = arg.strip()
    if not (arg_s.isascii() and arg_s.isdigit()):
        return "⚠️ 請輸入正確的卡池 ID，例如：<code>/unmute 40</code>"
    pid = int(arg_s)
    MUTED_POOL_IDS.discard(pid)
    save_state(sync_git=True, force_git=True)
    muted_list = sorted(list(MUTED_POOL_IDS))
    return f"🔊 已將卡池 <b>#{pid}</b> 移出靜音名單。\n目前靜音卡池：<code>{muted_list}</code>\n<i>(已同步至 GitHub 永久記憶)</i>"


def _format_watched_status_list() -> str:
    if not WATCHED_POOL_IDS:
        return "無"
    live_map = {p["id"]: p for p in latest_pools}
    parts = []
    for x in sorted(WATCHED_POOL_IDS):
        if x in live_map:
            p = live_map[x]
            st = "售罄" if p["rem"] == 0 else f"{p['rem']}/{p['total']}"
            parts.append(f"#{x}({st})")
        elif x in offline_pool_ids:
            parts.append(f"#{x}(下架待重開)")
        elif x in sold_out_pool_ids:
            parts.append(f"#{x}(售罄)")
        else:
            parts.append(f"#{x}")
    return ", ".join(parts)


def handle_watch(arg: str) -> str:
    arg_s = arg.strip()
    if not arg_s:
        wl = _format_watched_status_list()
        return (
            f"🔭 <b>目前 {FAST_SCAN_INTERVAL_SEC} 秒高頻狙擊 & 異動追蹤清單：</b> {wl}\n"
            f"<i>監測項目：下架重開、補貨重開、滿池開抽、售罄歸零、下架消失。</i>\n"
            f"<i>輸入 <code>/watch 74</code> 新增，或 <code>/unwatch 74</code> 移除。</i>"
        )
    added = []
    for tok in re.split(r"[\s,]+", arg_s):
        if tok.isascii() and tok.isdigit():
            pid = int(tok)
            WATCHED_POOL_IDS.add(pid)
            added.append(pid)
    if not added:
        return "⚠️ 請輸入正確的卡池 ID，例如：<code>/watch 68 74</code>"
    save_state(sync_git=True, force_git=True)
    wl = _format_watched_status_list()
    return f"🔭 已將 <b>{', '.join(f'#{x}' for x in added)}</b> 加入 {FAST_SCAN_INTERVAL_SEC} 秒高頻狙擊與異動追蹤！\n目前追蹤清單：{wl}\n<i>(已同步至 GitHub 永久記憶)</i>"


def handle_unwatch(arg: str) -> str:
    arg_s = arg.strip()
    if not (arg_s.isascii() and arg_s.isdigit()):
        return "⚠️ 請輸入正確的卡池 ID，例如：<code>/unwatch 74</code>"
    pid = int(arg_s)
    WATCHED_POOL_IDS.discard(pid)
    save_state(sync_git=True, force_git=True)
    wl = sorted(list(WATCHED_POOL_IDS))
    return f"🔭 已將 <b>#{pid}</b> 移出高頻狙擊清單。\n目前追蹤清單：<code>{wl}</code>\n<i>(已同步至 GitHub 永久記憶)</i>"


def handle_price(arg: str) -> str:
    """自訂卡片港元估值覆寫表：/price 隨機PSA10 115 | /price del 隨機PSA10 | /price"""
    arg_s = arg.strip()
    if not arg_s or arg_s.lower() == "list":
        if not CUSTOM_PRICES:
            return (
                "🏷️ <b>目前尚未設定任何自訂卡片估值。</b>\n\n"
                "範例：\n"
                "• <code>/price 隨機PSA10 115</code>（覆寫神秘 PSA10 實值）\n"
                "• <code>/price 2份1專用 516</code>（覆寫專用獎項實值）\n"
                "• <code>/price del 隨機PSA10</code>（刪除自訂估值）"
            )
        rows = [f"• <code>{esc(k)}</code> → <b>HK${v:,.1f}</b>" for k, v in sorted(CUSTOM_PRICES.items())]
        return "🏷️ <b>目前自訂實卡估值表 (優先於市價快取)：</b>\n\n" + "\n".join(rows) + "\n\n<i>輸入 <code>/price del 關鍵詞</code> 可移除。</i>"

    parts = arg_s.split()
    if len(parts) >= 2 and parts[0].lower() in ("del", "rm", "remove", "delete"):
        key = " ".join(parts[1:]).strip()
        if key in CUSTOM_PRICES:
            CUSTOM_PRICES.pop(key, None)
            recalc_cached_pools()
            save_state(sync_git=True, force_git=True)
            return f"🗑️ 已刪除自訂估值 <code>{esc(key)}</code>，全站指標已即時重算！\n<i>(已同步至 GitHub 永久記憶)</i>"
        return f"⚠️ 找不到自訂估值鍵值：<code>{esc(key)}</code>"

    if len(parts) < 2:
        return "⚠️ 格式錯誤，請輸入：<code>/price 隨機PSA10 115</code> 或 <code>/price del 隨機PSA10</code>"

    val_str = parts[-1]
    key = " ".join(parts[:-1]).strip()
    try:
        val = float(val_str)
        if not math.isfinite(val) or val < 0:
            raise ValueError()
    except ValueError:
        return "⚠️ 價格必須為有效的非負數字，例如：<code>/price 隨機PSA10 115</code>"

    CUSTOM_PRICES[key] = round(val, 2)
    recalc_cached_pools()
    save_state(sync_git=True, force_git=True)
    return f"🏷️ 已將包含 <code>{esc(key)}</code> 的卡片自訂實值設為 <b>HK${val:,.1f}</b>，全站實卡與掃尾指標已即時重算！\n<i>(已同步至 GitHub 永久記憶)</i>"


def handle_coincost(arg: str) -> str:
    global COIN_COST_RATE
    try:
        val = float(arg)
        if not math.isfinite(val) or not (0.5 <= val <= 1.0):
            return "⚠️ 進幣成本係數請介於 0.50 至 1.00 之間（例如透過聖誕 +10% 印幣池進幣填 <code>/coincost 0.91</code>，原價填 <code>1.00</code>）"
        COIN_COST_RATE = val
        recalc_cached_pools()
        save_state(sync_git=True, force_git=True)
        return f"🪙 已將有效進幣成本係數修改為：<b>{COIN_COST_RATE:.3f}</b>（相當於 {COIN_COST_RATE*10:.2f} 折進幣，全站模擬與掃尾已即時重算）\n<i>(已同步至 GitHub 永久記憶)</i>"
    except Exception:
        return "⚠️ 請輸入有效的數值，例如：<code>/coincost 0.91</code>"


def handle_roi(arg: str) -> str:
    global ALARM_ROI_THRESHOLD
    try:
        val = float(arg)
        if not math.isfinite(val) or val < 0:
            return "⚠️ 請輸入有效的非負數字，例如：<code>/roi 95</code>"
        ALARM_ROI_THRESHOLD = val
        save_state(sync_git=True, force_git=True)
        return f"⚙️ 已將警報回本率門檻修改為：<b>{ALARM_ROI_THRESHOLD:.1f}%</b>\n<i>(已同步至 GitHub 永久記憶)</i>"
    except Exception:
        return "⚠️ 請輸入有效的非負數字，例如：<code>/roi 95</code>"


def handle_delta(arg: str) -> str:
    global ALARM_DELTA_ROI
    try:
        val = float(arg)
        if not math.isfinite(val) or val < 0:
            return "⚠️ 請輸入有效的非負數字，例如：<code>/delta 6.0</code>"
        ALARM_DELTA_ROI = val
        save_state(sync_git=True, force_git=True)
        return f"⚡ 已將警報撿漏指數 (ΔROI) 門檻修改為：<b>+{ALARM_DELTA_ROI:.1f}%</b>\n<i>(已同步至 GitHub 永久記憶)</i>"
    except Exception:
        return "⚠️ 請輸入有效的非負數字，例如：<code>/delta 6.0</code>"


def handle_pc(arg: str) -> str:
    global PC_PACK_VALUE
    try:
        val = float(arg)
        if not math.isfinite(val) or val < 0:
            return "⚠️ 請輸入有效的非負數字，例如：<code>/pc 15.0</code>"
        PC_PACK_VALUE = val
        recalc_cached_pools()
        save_state(sync_git=True, force_git=True)
        return f"📦 已將 PC 散包預設估值修改為：<b>${PC_PACK_VALUE:.1f}</b>\n<i>(已同步至 GitHub 永久記憶)</i>"
    except Exception:
        return "⚠️ 請輸入有效的非負數字，例如：<code>/pc 15.0</code>"


def handle_diamond(arg: str) -> str:
    global DIAMOND_RATE
    try:
        val = float(arg)
        if not math.isfinite(val) or not (0.1 <= val <= 1.0):
            return "⚠️ 退鑽折算率請介於 0.10 至 1.00 之間，例如：<code>/diamond 0.80</code>"
        DIAMOND_RATE = val
        recalc_cached_pools()
        save_state(sync_git=True, force_git=True)
        return f"♻️ 已將退鑽變現折算率修改為：<b>{DIAMOND_RATE:.2f}</b>（快取排行與詳情查詢已立即生效）\n<i>(已同步至 GitHub 永久記憶)</i>"
    except Exception:
        return "⚠️ 請輸入有效的數值，例如：<code>/diamond 0.80</code>"


def handle_net(arg: str) -> str:
    global SELL_NET_RATE
    try:
        val = float(arg)
        if not math.isfinite(val) or not (0.5 <= val <= 1.0):
            return "⚠️ 實卡變現淨得率請介於 0.50 至 1.00 之間（例如扣除 10% 手續費填 <code>/net 0.90</code>）"
        SELL_NET_RATE = val
        recalc_cached_pools()
        save_state(sync_git=True, force_git=True)
        return f"🧹 已將掃尾包池之實卡變現淨得率修改為：<b>{SELL_NET_RATE:.2f}</b>（扣除 {(1 - SELL_NET_RATE) * 100:.0f}% 摩擦成本）\n<i>(已同步至 GitHub 永久記憶)</i>"
    except Exception:
        return "⚠️ 請輸入有效的數值，例如：<code>/net 0.90</code>"


def handle_refresh() -> str:
    ok = market_cache.reload_from_remote()
    if ok:
        recalc_cached_pools()
    st = market_cache.data.get("stats") or {}
    up = market_cache.data.get("updated_at") or "未知"
    status_str = "✅ 已從 GitHub 熱更新最新市價表" if ok else "⚠️ 遠端抓取失敗，維持本地快取"
    return (
        f"{status_str}\n"
        f"💎 已驗價：<b>{st.get('verified', 0)} / {st.get('total', 0)}</b> 款（未驗價 {st.get('unverified', 0)} 款）\n"
        f"🕒 快取更新時間：<code>{esc(up)}</code>"
    )


def handle_drop(arg: str) -> str:
    global PRICE_DROP_ALERT_PCT
    if not arg:
        return (
            f"📉 目前單抽降價即時通知門檻：<b>≥ {PRICE_DROP_ALERT_PCT:.1f}%</b>\n"
            f"（同時涵蓋單次跌幅或當日累積跌幅，其餘微小調價皆靜默記錄進每日 Excel）\n"
            f"💡 修改方式：輸入 <code>/drop 30</code>"
        )
    try:
        val = float(arg.replace("%", "").strip())
        if not math.isfinite(val) or not (1.0 <= val <= 95.0):
            return "⚠️ 降價通知門檻請介於 1% 至 95% 之間（例如 <code>/drop 30</code>）"
        PRICE_DROP_ALERT_PCT = round(val, 1)
        save_state(sync_git=True, force_git=True)
        return (
            f"📉 已將單抽降價即時通知門檻修改為：<b>≥ {PRICE_DROP_ALERT_PCT:.1f}%</b>\n"
            f"（未達門檻之價格變動仍會完整記錄於每日 Excel 報表）\n"
            f"<i>(已同步至 GitHub 永久記憶)</i>"
        )
    except Exception:
        return "⚠️ 請輸入有效的百分比數值，例如：<code>/drop 30</code>"


def send_price_excel_report(
    date_str: str,
    *,
    is_scheduled: bool = False,
    reply_to_message_id: int = None,
) -> tuple[bool, str]:
    """
    產出並發送指定日期的單抽價格變更 Excel 報表。
    回傳 (sent_ok, fallback_text)。
    """
    xlsx_bytes, summary = price_tracker.build_daily_excel(
        date_str,
        alert_threshold_pct=PRICE_DROP_ALERT_PCT,
    )
    total_ch = summary["total_changes"]

    if total_ch == 0:
        if is_scheduled:
            msg = (
                f"📊 <b>每日價格變更彙整 ({date_str})</b>\n\n"
                f"昨日全站共記錄 <b>0 筆</b>單抽價格變動，無需產生 Excel 檔案。\n"
                f"💡 <i>即時降價警報門檻維持 ≥ {PRICE_DROP_ALERT_PCT:.0f}%，隨時可輸入 <code>/excel</code> 查看當日最新紀錄。</i>"
            )
            send_tg(msg)
            return True, ""
        avail = price_tracker.get_available_dates()[:7]
        avail_str = "、".join(f"<code>{d}</code>" for d in avail) if avail else "尚無紀錄"
        return False, (
            f"📊 <b>{date_str}</b> 目前沒有單抽價格變動紀錄。\n"
            f"📅 近期有紀錄之日期：{avail_str}\n"
            f"💡 可輸入 <code>/excel today</code>、<code>/excel yesterday</code> 或 <code>/excel YYYY-MM-DD</code>"
        )

    max_drop = summary.get("max_drop_pool")
    max_drop_line = ""
    if max_drop:
        max_drop_line = (
            f"\n🏆 最大累積跌幅：<b>#{max_drop['pool_id']} {esc(max_drop['pool_name'])}</b> "
            f"(${max_drop['open_price']:.0f} → ${max_drop['close_price']:.0f}，<b>{max_drop['day_cum_pct']:+.1f}%</b>)"
        )

    title_prefix = "📊 <b>每日單抽價格變更結算報表</b>" if is_scheduled else "📊 <b>單抽價格變更 Excel 報表</b>"
    caption = (
        f"{title_prefix} (<code>{date_str}</code>)\n"
        f"• 變動總筆數：<b>{total_ch}</b> 筆（涉及 <b>{summary['pool_count']}</b> 池：降價 {summary['dropped_pool_count']} 池 / 漲價 {summary['risen_pool_count']} 池）\n"
        f"• 觸發 ≥{PRICE_DROP_ALERT_PCT:.0f}% 即時降價警報：<b>{summary['alert_events']}</b> 次"
        f"{max_drop_line}\n"
        f"📎 內含「每日彙整」與「變更明細」兩個工作表。"
    )
    filename = f"lucku_price_changes_{date_str}.xlsx"
    ok = send_tg_document(xlsx_bytes, filename, caption=caption, reply_to_message_id=reply_to_message_id)
    if ok:
        return True, ""
    return False, f"⚠️ 傳送 <code>{filename}</code> 至 Telegram 失敗，請稍後再試。"


def check_and_send_daily_price_excel(now_hk: datetime = None) -> bool:
    """每日 00:05 HKT 後自動結算前一日單抽價格變更並發送 Excel（跨班次防重不漏寄）"""
    pending_date = price_tracker.get_pending_report_date(now_hk=now_hk)
    if not pending_date:
        return False
    safe_print(f"[PriceExcel] Sending scheduled daily report for {pending_date}...")
    sent_ok, _ = send_price_excel_report(pending_date, is_scheduled=True)
    if sent_ok:
        price_tracker.mark_report_sent(pending_date)
        save_state(sync_git=True, force_git=True)
        safe_print(f"[PriceExcel] Daily report for {pending_date} sent and recorded.")
        return True
    safe_print(f"[PriceExcel] Failed to send daily report for {pending_date}; will retry.")
    return False


def handle_excel(arg: str, reply_to_message_id: int = None) -> str:
    now_hk = datetime.now(HK_TZ)
    raw = (arg or "").strip().lower()
    if not raw or raw in ("today", "今日", "今天"):
        target_date = now_hk.strftime("%Y-%m-%d")
    elif raw in ("yesterday", "昨日", "昨天", "y"):
        target_date = (now_hk - timedelta(days=1)).strftime("%Y-%m-%d")
    elif re.fullmatch(r"\d{4}-\d{2}-\d{2}", raw):
        target_date = raw
    else:
        return (
            "⚠️ 日期格式錯誤！請使用：\n"
            "• <code>/excel</code>（下載今日價格變更表）\n"
            "• <code>/excel yesterday</code>（下載昨日價格變更表）\n"
            "• <code>/excel 2026-12-26</code>（下載指定日期）"
        )

    sent_ok, err_msg = send_price_excel_report(
        target_date,
        is_scheduled=False,
        reply_to_message_id=reply_to_message_id,
    )
    if sent_ok:
        return ""
    return err_msg


def handle_status(start_ts: float, end_ts: float) -> str:
    remaining_sec = max(0, int(end_ts - time.time()))
    rem_min = remaining_sec // 60
    rem_sec = remaining_sec % 60
    muted_str = ", ".join(f"#{x}" for x in sorted(MUTED_POOL_IDS)) if MUTED_POOL_IDS else "無"
    watch_str = _format_watched_status_list()
    custom_str = f"{len(CUSTOM_PRICES)} 項" if CUSTOM_PRICES else "無"
    pools_cnt = len(latest_pools)
    active_cnt = len([p for p in latest_pools if p["rem"] > 0 and p["first_tag_rem"] > 0])
    alerted_cnt = len(alerted_history)
    offline_cnt = len(offline_pool_ids)
    today_str = datetime.now(HK_TZ).strftime("%Y-%m-%d")
    today_price_changes = len(price_tracker.get_changes_for_date(today_str))

    m_stats = market_cache.data.get("stats") or {}
    m_ver = m_stats.get("verified", 0)
    m_tot = m_stats.get("total", 0)
    m_upd = market_cache.data.get("updated_at") or "尚未建立"

    return (
        f"📊 <b>雲端監控運行狀態與記憶設定：</b>\n\n"
        f"⏱️ <b>本輪剩餘時間：</b> {rem_min} 分 {rem_sec} 秒\n"
        f"⚡ <b>雙層掃描頻率：</b> 狙擊/補貨每 {FAST_SCAN_INTERVAL_SEC}s ｜ 全站每 {SCAN_INTERVAL_SEC}s\n"
        f"🔭 <b>高頻狙擊清單：</b> {watch_str}\n"
        f"🎯 <b>實卡高回本警報門檻：</b> 實卡 ROI >= {ALARM_ROI_THRESHOLD:.1f}% (或套利 ROI >= {max(ALARM_ROI_THRESHOLD + 5.0, 100.0):.1f}%)\n"
        f"⚡ <b>實卡撿漏警報門檻：</b> 實卡 ΔROI >= +{ALARM_DELTA_ROI:.1f}% (且實卡 ROI >= 85%)\n"
        f"📉 <b>單抽降價警報門檻：</b> ≥ {PRICE_DROP_ALERT_PCT:.1f}% (單次或當日累積) ｜ 今日已記 <b>{today_price_changes}</b> 筆變動 (00:05 HKT 寄 Excel)\n"
        f"🧹 <b>掃尾實卡變現淨得率：</b> {SELL_NET_RATE:.2f} (扣 {(1 - SELL_NET_RATE)*100:.0f}% 手續費/折價)\n"
        f"🪙 <b>有效進幣成本係數：</b> {COIN_COST_RATE:.3f} | ♻️ <b>退鑽率：</b> {DIAMOND_RATE:.2f} | 📦 <b>散包：</b> ${PC_PACK_VALUE:.1f}\n"
        f"🏷️ <b>自訂估值覆寫：</b> {custom_str} | 🔇 <b>靜音名單：</b> {muted_str}\n"
        f"🗃️ <b>當前快取卡池：</b> 共 {pools_cnt} 池 (有貨且頭獎在: {active_cnt} 池 | 離線待重開: {offline_cnt} 池)\n"
        f"📝 <b>記憶已推播池：</b> {alerted_cnt} 池 (跨班次無縫記憶)\n"
        f"💎 <b>SNKRDUNK 市價表：</b> {m_ver}/{m_tot} 款已驗價\n"
        f"🕒 <b>市價表更新時間：</b> <code>{esc(m_upd)}</code>"
    )


def handle_help() -> str:
    return (
        "🤖 <b>雲端實價雷達 雙向互動指令說明：</b>\n\n"
        "💎 <code>/real</code> - 全站純實卡回本率 Top 10 (按二級市場真實市價排序)\n"
        "🎄 <code>/xmas</code> - 聖誕活動、每日解鎖門檻與兩階段複利套利面板\n"
        "🧮 <code>/sim &lt;ID&gt; [抽數]</code> - 超幾何勝率、回撤風險與動態止盈線模擬 (如 <code>/sim 74 10</code>)\n"
        "🧹 <code>/buyout</code> - 尾盤掃尾包池試算 Top 10 (計算買斷全池鎖定淨利)\n"
        "🎯 <code>/snipe</code> - 實卡撿漏指數 ΔROI Top 5 (剔除灌水之真大獎沉底)\n"
        "🏆 <code>/top</code> - 全站帳面回本率 Top 10 (並列三軌與包池指標)\n"
        "🎁 <code>/daily</code> - 每日任務 / 福利限抽卡池狀態\n"
        "📊 <code>/excel [today|yesterday|YYYY-MM-DD]</code> - 立即下載單抽價格變更 Excel (每日 00:05 HKT 自動寄送昨日彙整)\n"
        "📉 <code>/drop &lt;百分比&gt;</code> - 設定單抽降價即時警報門檻 (預設 30%，涵蓋單次與當日累積)\n"
        "🔍 <code>/pool &lt;ID&gt;</code> (或直接傳數字如 <code>71</code>) - 單池庫存、解鎖門檻與提貨/退鑽建議\n"
        f"🔭 <code>/watch &lt;ID&gt;</code> / <code>/unwatch &lt;ID&gt;</code> - {FAST_SCAN_INTERVAL_SEC} 秒高頻狙擊與補貨追蹤名單\n"
        "🏷️ <code>/price &lt;關鍵詞&gt; &lt;港元&gt;</code> - 自訂卡片實值 (如 <code>/price 隨機PSA10 115</code>)\n"
        "🪙 <code>/coincost &lt;數值&gt;</code> - 設定折價進幣係數 (如聖誕 10% 印幣設 <code>/coincost 0.91</code>)\n"
        "🔇 <code>/mute &lt;ID&gt;</code> / <code>/unmute &lt;ID&gt;</code> - 靜音設定 (永久同步)\n"
        "⚙️ <code>/roi</code> / <code>/delta</code> / <code>/pc</code> / <code>/diamond</code> / <code>/net</code> - 動態調參\n"
        "🔄 <code>/refresh</code> - 立即從 GitHub 熱更新最新市價表\n"
        "📊 <code>/status</code> - 檢視監控設定、市價覆蓋率與剩餘時間"
    )


def dispatch_tg_command(raw_text: str, start_ts: float, end_ts: float, reply_to_message_id: int = None) -> str:
    text = raw_text.strip()
    if not text:
        return ""

    if text.isascii() and text.isdigit():
        return get_pool_detail(int(text))

    parts = text.split(maxsplit=1)
    cmd = parts[0].lower()
    if "@" in cmd:
        cmd = cmd.split("@")[0]

    arg = parts[1].strip() if len(parts) > 1 else ""

    if cmd == "/top":
        return handle_top()
    elif cmd == "/real":
        return handle_real()
    elif cmd == "/xmas":
        return handle_xmas()
    elif cmd == "/sim":
        return handle_sim(arg)
    elif cmd == "/buyout":
        return handle_buyout()
    elif cmd == "/snipe":
        return handle_snipe()
    elif cmd == "/daily":
        return handle_daily()
    elif cmd == "/excel":
        return handle_excel(arg, reply_to_message_id=reply_to_message_id)
    elif cmd == "/drop":
        return handle_drop(arg)
    elif cmd == "/pool":
        if arg.isascii() and arg.isdigit():
            return get_pool_detail(int(arg))
        else:
            return "⚠️ 請提供卡池 ID，例如：<code>/pool 71</code> 或直接輸入 <code>71</code>"
    elif cmd == "/watch":
        return handle_watch(arg)
    elif cmd == "/unwatch":
        return handle_unwatch(arg)
    elif cmd == "/price":
        return handle_price(arg)
    elif cmd == "/coincost":
        return handle_coincost(arg)
    elif cmd == "/mute":
        return handle_mute(arg)
    elif cmd == "/unmute":
        return handle_unmute(arg)
    elif cmd == "/roi":
        return handle_roi(arg)
    elif cmd == "/delta":
        return handle_delta(arg)
    elif cmd == "/pc":
        return handle_pc(arg)
    elif cmd == "/diamond":
        return handle_diamond(arg)
    elif cmd == "/net":
        return handle_net(arg)
    elif cmd == "/refresh":
        return handle_refresh()
    elif cmd == "/status":
        return handle_status(start_ts, end_ts)
    elif cmd in ["/help", "/start"]:
        return handle_help()
    return ""


def evaluate_pool_alerts(pools: list) -> bool:
    """
    統一評估所有異動或掃描到的卡池：
    支援 10 種警報：下架重開、補貨重開 (0->N)、關注池售罄歸零 (>0->0)、關注池滿池開抽、
    單抽降價、正淨利掃尾包池、純實卡高回本、雙軌套利、實卡撿漏飆升、全新上架。
    （關注池下架消失由 check_offline_pools 負責。）
    回傳 state_changed (bool)。
    """
    state_changed = False
    for p in pools:
        pid = p["id"]
        is_watched = (pid in WATCHED_POOL_IDS)
        is_muted = (pid in MUTED_POOL_IDS)

        is_brand_new = (len(known_pool_ids) > 0 and pid not in known_pool_ids)
        if pid not in known_pool_ids:
            known_pool_ids.add(pid)
            state_changed = True

        if pid not in active_pool_ids:
            active_pool_ids.add(pid)
            state_changed = True
        _missing_streak.pop(pid, None)

        cur_name = str(p.get("name") or "").strip()
        if cur_name and pool_names.get(pid) != cur_name:
            pool_names[pid] = cur_name
            state_changed = True

        # 追蹤離線重開、售罄歸零 (>0 -> 0)、補貨重開 (0 -> >0) 與滿池開抽
        was_offline = (pid in offline_pool_ids)
        was_sold_out = (pid in sold_out_pool_ids)
        prev_rem = last_rems.get(pid)
        cur_rem = int(p["rem"])

        if was_offline:
            offline_pool_ids.discard(pid)
            state_changed = True

        is_relisted = (was_offline and cur_rem > 0)
        is_restock = (was_sold_out and not was_offline and cur_rem > 0)
        just_sold_out = (cur_rem == 0 and not was_sold_out and not was_offline and prev_rem is not None and prev_rem > 0)

        if cur_rem == 0:
            if not was_sold_out:
                sold_out_pool_ids.add(pid)
                state_changed = True
        else:
            if was_sold_out:
                sold_out_pool_ids.discard(pid)
                state_changed = True

        is_watched_started = (
            is_watched
            and not is_muted
            and not is_relisted
            and not is_restock
            and not is_brand_new
            and p["total"] > 0
            and 0 < cur_rem < p["total"]
            and prev_rem is not None
            and prev_rem >= p["total"]
        )

        if prev_rem != cur_rem:
            last_rems[pid] = cur_rem
            state_changed = True

        # 追蹤單抽價格變動：全量寫入每日 Excel 紀錄，僅降幅 >= PRICE_DROP_ALERT_PCT (單次或當日累積) 才即時通知
        now_hk = datetime.now(HK_TZ)
        today_str = now_hk.strftime("%Y-%m-%d")
        prev_price = last_prices.get(pid, 0.0)
        cur_price = p["price"]
        if cur_price > 0:
            price_tracker.ensure_day_open(today_str, pid, prev_price if prev_price > 0 else cur_price)

        drop_eval = {"should_alert": False, "reason": "", "single_drop_pct": 0.0, "cum_drop_pct": 0.0, "day_open": prev_price}
        is_price_drop = False
        if cur_price > 0 and abs(cur_price - prev_price) >= 0.01:
            if prev_price > 0:
                drop_eval = price_tracker.evaluate_drop_alert(
                    pid,
                    prev_price,
                    cur_price,
                    threshold_pct=PRICE_DROP_ALERT_PCT,
                    date_str=today_str,
                    dry_run=False,
                )
                can_notify_pool = (not is_muted) and (cur_rem > 0) and (p["first_tag_rem"] > 0)
                is_price_drop = bool(drop_eval["should_alert"]) and can_notify_pool
                price_tracker.record_price_change(
                    pool_id=pid,
                    pool_name=p.get("name") or f"Pool #{pid}",
                    old_price=prev_price,
                    new_price=cur_price,
                    rem=cur_rem,
                    total=int(p.get("total") or 0),
                    real_roi=p.get("real_roi", 0.0),
                    hybrid_roi=p.get("hybrid_roi", 0.0),
                    nominal_roi=p.get("roi", 0.0),
                    muted=is_muted,
                    alerted=is_price_drop,
                    alert_reason=drop_eval.get("reason", "") if is_price_drop else "",
                    now_hk=now_hk,
                )
            last_prices[pid] = cur_price
            state_changed = True

        if is_muted:
            continue

        if cur_rem == 0:
            if just_sold_out and is_watched:
                msg = (
                    f"🚨 🚫 <b>關注池「已售罄歸零」通知！</b>\n\n"
                    f"🎯 <b>#{pid} {esc(p['name'])}</b> 🔭\n"
                    f"📦 庫存變化: <b>{prev_rem} → 0 / {p['total']}</b> 張\n"
                    f"💰 單抽: <b>{p['price']:.2f}</b>\n\n"
                    f"🔄 <i>已標記為售罄追蹤，一旦補貨重開 (0 → &gt;0) 將 {FAST_SCAN_INTERVAL_SEC} 秒內秒報！</i>\n"
                    f"👉 <a href='{pool_url(pid)}'>查看卡池頁面</a>"
                )
                send_tg(msg)
            if pid in alerted_history:
                alerted_history.pop(pid, None)
                state_changed = True
            continue

        if p["first_tag_rem"] == 0:
            if pid in alerted_history:
                alerted_history.pop(pid, None)
                state_changed = True
            continue

        is_voucher_pool = (p.get("voucher_pct", 0.0) >= 80.0)

        cond_buyout = (not is_voucher_pool and p["buyout_real_profit"] > 0 and p["unverified_pct"] <= 20.0)
        cond_high_real = (not is_voucher_pool and p["real_roi"] >= ALARM_ROI_THRESHOLD)
        cond_high_hyb = (not is_voucher_pool and p["hybrid_roi"] >= max(ALARM_ROI_THRESHOLD + 5.0, 100.0) and p["real_roi"] >= 75.0)
        cond_snipe = (
            not is_voucher_pool
            and (
                (p["real_delta_roi"] >= ALARM_DELTA_ROI and p["real_roi"] >= 85.0)
                or (p["hybrid_delta_roi"] >= ALARM_DELTA_ROI and p["hybrid_roi"] >= 95.0)
                or (is_watched and p["real_delta_roi"] >= 3.0 and p["real_roi"] >= 95.0)
            )
        )

        # 下架重開、補貨重開、降價、全新上架、關注池滿池開抽為即時事件（無視 last_roi 鎖直接推播）
        immediate_event = is_relisted or is_restock or is_price_drop or is_brand_new or is_watched_started

        if immediate_event or cond_buyout or cond_high_real or cond_high_hyb or cond_snipe:
            trigger_roi = max(p["real_roi"], p["hybrid_roi"])
            last_roi = alerted_history.get(pid)
            if immediate_event or last_roi is None or (trigger_roi - last_roi >= 2.0):
                alerted_history[pid] = trigger_roi
                state_changed = True
                extra_draw_line = ""
                if is_relisted:
                    title = f"🚨 🔓 <b>卡池「下架重開」秒報！(重新上架 {p['rem']}/{p['total']} 張 | 實卡 {p['real_roi']:.1f}%)</b>"
                elif is_restock:
                    title = f"🚨 🔄 <b>卡池「補貨重開」秒報！(0 → {p['rem']} 張 | 實卡 {p['real_roi']:.1f}%)</b>"
                elif is_price_drop:
                    s_pct = drop_eval.get("single_drop_pct", 0.0)
                    c_pct = drop_eval.get("cum_drop_pct", 0.0)
                    d_open = drop_eval.get("day_open", prev_price)
                    if drop_eval.get("reason") == "cumulative":
                        drop_detail = f"今開 ${d_open:.0f} → ${cur_price:.0f}，當日累降 -{c_pct:.1f}%"
                    else:
                        drop_detail = f"${prev_price:.0f} → ${cur_price:.0f}，單次 -{s_pct:.1f}% / 當日 -{c_pct:.1f}%"
                    title = f"📉 🚨 <b>卡池「大降價 ≥{PRICE_DROP_ALERT_PCT:.0f}%」警報！({drop_detail} | 實卡 {p['real_roi']:.1f}%)</b>"
                elif is_watched_started:
                    drawn_now = prev_rem - cur_rem
                    bonus_tag = ""
                    if cond_buyout:
                        bonus_tag = " | 🟢鎖利可包!"
                    elif cond_snipe:
                        bonus_tag = f" | ⚡Δ{p['real_delta_roi']:+.1f}%飆升!"
                    title = f"👀 🔥 <b>關注池「有人開抽」提示！({prev_rem} → {cur_rem}/{p['total']} 張，剛抽 {drawn_now} 抽{bonus_tag})</b>"
                    extra_draw_line = f"\n🏆 <b>頭獎剩餘:</b> <b>{p['first_tag_rem']} / {p['first_tag_total']}</b> 張 ({esc(p['first_tag_name'])})"
                elif cond_buyout:
                    title = f"🧹 💰 <b>發現「正淨利可掃尾包池」目標！(鎖利 +${p['buyout_real_profit']:,.0f})</b>"
                elif cond_high_real:
                    title = f"💎 🔥 <b>發現「純實卡」高回本神池！(實卡 {p['real_roi']:.1f}% / 套利 {p['hybrid_roi']:.1f}%)</b>"
                elif cond_high_hyb:
                    title = f"♻️ 🔥 <b>發現「雙軌退鑽套利」高價值池！(套利 {p['hybrid_roi']:.1f}% / 實卡 {p['real_roi']:.1f}%)</b>"
                elif cond_snipe:
                    title = f"🎯 ⚡ <b>發現「大獎沉底撿漏」飆升池！(實卡Δ{p['real_delta_roi']:+.1f}% → {p['real_roi']:.1f}%)</b>"
                else:
                    title = "🆕 <b>發現全新上架卡池！</b>"

                lim_badge = f" [{esc(p['limit_str'])}]" if p["limit_str"] else ""
                watch_badge = " 🔭" if is_watched else ""
                inf_tag = format_inflation_tag(p["inflation_ratio"])
                unv_line = f"\n⚠️ 未驗價: {p['unverified_cnt']} 款 (佔剩餘價值 {p['unverified_pct']:.0f}%)" if p["unverified_cnt"] > 0 else ""
                coin_line = (
                    f"\n🪙 <b>印幣</b>: <b>{p['coin_roi']:.1f}%</b> (成本 ${p['eff_coin_cost']:.3f}/幣)"
                    if is_voucher_pool and p.get("coin_roi", 0.0) > 0 else ""
                )
                msg = (
                    f"{title}\n\n"
                    f"🎯 <b>#{pid} {esc(p['name'])}</b>{watch_badge}{lim_badge}\n"
                    f"💰 單抽: <b>{p['price']:.2f}</b> | 📦 剩餘: <b>{p['rem']} / {p['total']}</b> 張 (保底: <b>{p['min_unit']:.1f}</b>){extra_draw_line}\n"
                    f"💎 <b>實卡</b>: ROI <b>{p['real_roi']:.1f}%</b> (Δ{p['real_delta_roi']:+.1f}%) | EV <b>{p['real_ev']:.1f}</b> ({inf_tag})\n"
                    f"♻️ <b>套利</b>: ROI <b>{p['hybrid_roi']:.1f}%</b> (Δ{p['hybrid_delta_roi']:+.1f}%) | EV <b>{p['hybrid_ev']:.1f}</b> (退鑽{DIAMOND_RATE:.2f})\n"
                    f"📊 <b>帳面</b>: ROI <b>{p['roi']:.1f}%</b> (Δ{p['delta_roi']:+.1f}%) | EV <b>{p['ev']:.1f}</b>{coin_line}\n"
                    f"{format_buyout_line(p).strip()}{unv_line}\n"
                    f"🎁 前排: {esc(p['top_str'])}\n\n"
                    f"💡 <i>輸入 <code>/sim {pid} 10</code> 模擬 10 抽勝率與止盈線</i>\n"
                    f"👉 <a href='{pool_url(pid)}'>點擊直接打開該卡池</a>"
                )
                send_tg(msg)
    return state_changed


# ======================== 主程式 ========================

_stop_requested = False


def _handle_sigterm(_signum, _frame):
    global _stop_requested
    _stop_requested = True


def main():
    global latest_pools
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, _handle_sigterm)
    if hasattr(signal, "SIGINT"):
        signal.signal(signal.SIGINT, _handle_sigterm)
    start_ts = time.time()
    end_ts = start_ts + (RUN_DURATION_MINUTES * 60)

    # 1. 註冊 Telegram 選單指令
    setup_tg_commands()

    # 2. 啟動時略過 30 分鐘前的陳舊訊息
    last_update_id = init_tg_offset()

    # 3. 嘗試從 GitHub 載入最新市價快取表（僅更新記憶體，不寫髒 Git 工作樹）
    market_cache.reload_from_remote()
    last_market_reload_ts = time.time()

    # 4. 初始掃描卡池並初始化在架/離線/售罄/庫存/價格基準
    try:
        pools = scan_all_pools()
        latest_pools = pools
        initial_state_dirty = False
        seen_init = set(_last_full_scan_meta.get("seen_pids") or [])
        all_cnt_init = int(_last_full_scan_meta.get("all_count") or 0)
        was_uninitialized_active = (len(active_pool_ids) == 0)

        if was_uninitialized_active and len(seen_init) >= MIN_FULL_LIST_POOLS:
            # 首次啟動或升級遷移：靜默初始化所有基準狀態，將已知但目前不在架上的卡池（如 #68/#74）歸入 offline_pool_ids 並清推播鎖
            active_pool_ids.update(seen_init)
            for off_pid in (known_pool_ids - seen_init):
                offline_pool_ids.add(off_pid)
                alerted_history.pop(off_pid, None)
            today_init_str = datetime.now(HK_TZ).strftime("%Y-%m-%d")
            for p in pools:
                pid = p["id"]
                known_pool_ids.add(pid)
                cur_name = str(p.get("name") or "").strip()
                if cur_name:
                    pool_names[pid] = cur_name
                if p["rem"] == 0:
                    sold_out_pool_ids.add(pid)
                if p["price"] > 0 and pid not in last_prices:
                    last_prices[pid] = p["price"]
                if p["price"] > 0:
                    price_tracker.ensure_day_open(today_init_str, pid, p["price"])
                if pid not in last_rems:
                    last_rems[pid] = int(p["rem"])
            initial_state_dirty = True
        elif not was_uninitialized_active and pools:
            # 正常跨班次接力：直接評估換班空檔內發生的下架、重開、補貨、開抽、售罄與新上架事件
            if seen_init and check_offline_pools(seen_init, all_cnt_init, silent=False):
                initial_state_dirty = True
            if evaluate_pool_alerts(pools):
                initial_state_dirty = True

        if initial_state_dirty or price_tracker.dirty:
            save_state(sync_git=True, force_git=True)
        check_and_send_daily_price_excel()

        active = [
            p for p in pools
            if p["rem"] > 0 and p["first_tag_rem"] > 0
            and p["id"] not in MUTED_POOL_IDS
            and p.get("voucher_pct", 0.0) < 80.0
        ]

        if os.getenv("GITHUB_EVENT_NAME") == "workflow_dispatch" and os.getenv("IS_RELAY", "").lower() != "true":
            m_st = market_cache.data.get("stats") or {}
            if len(pools) == 0:
                err_detail = last_scan_error if last_scan_error else "未知原因 (回傳 0 池)"
                msg = (
                    f"⚠️ <b>GitHub 雲端監控手動啟動 - 抓取卡池為 0！</b>\n"
                    f"將在雲端連續監控 {RUN_DURATION_MINUTES} 分鐘。\n\n"
                    f"❌ <b>錯誤原因：</b>\n<code>{esc(err_detail)}</code>"
                )
            elif active:
                top3_real = sorted(active, key=lambda x: x["real_roi"], reverse=True)[:3]
                top3 = "\n".join([
                    f"• <b>#{p['id']} {esc(p['name'])}</b>\n"
                    f"  實卡 <b>{p['real_roi']:.1f}%</b> ({p['inflation_ratio']:.2f}x) | 套利 <b>{p['hybrid_roi']:.1f}%</b> | 帳面 {p['roi']:.1f}%{format_unverified_badge(p)}"
                    for p in top3_real
                ])
                wl_str = _format_watched_status_list()
                msg = (
                    f"✅ <b>雲端實價雷達已手動啟動！(關注池下架/售罄/開抽/重開追蹤版)</b>\n"
                    f"將在雲端連續監控 {RUN_DURATION_MINUTES} 分鐘。\n"
                    f"💎 市價表：已驗價 <b>{m_st.get('verified', 0)}/{m_st.get('total', 0)}</b> 款 | 🔭 {FAST_SCAN_INTERVAL_SEC}s追蹤: {wl_str}\n\n"
                    f"🏆 <b>目前有貨「純實卡 ROI」Top 3：</b>\n{top3}\n\n"
                    f"💡 <i>輸入 /xmas 看聖誕複利面板、/watch 查看關注池即時狀態！</i>"
                )
            else:
                msg = (
                    f"✅ <b>雲端監控已手動啟動！</b>\n"
                    f"將在雲端連續監控 {RUN_DURATION_MINUTES} 分鐘。\n\n"
                    f"🏆 <b>目前共抓取 {len(pools)} 池，但尚無有貨卡池</b>"
                )
            send_tg(msg)
    except Exception as e:
        err_msg = redact_log(f"[Init] {type(e).__name__}")
        safe_print(err_msg)
        send_tg(f"⚠️ <b>雲端監控啟動初期掃描異常：</b>\n<code>{esc(err_msg)}</code>\n將繼續進入主監控迴圈。")

    last_scan_ts = time.time()
    last_fast_ts = time.time()

    # 主輪詢與指令監聽迴圈
    while time.time() < end_ts and not _stop_requested:
        try:
            now = time.time()

            # 每 15 分鐘自動熱更新一次最新市價快取表
            if now - last_market_reload_ts >= MARKET_RELOAD_INTERVAL_SEC:
                last_market_reload_ts = now
                if market_cache.reload_from_remote():
                    recalc_cached_pools()

            # A. 每 60 秒定期全站掃描
            if now - last_scan_ts >= SCAN_INTERVAL_SEC:
                last_scan_ts = now
                last_fast_ts = now
                now_hk = datetime.now(HK_TZ).strftime("%H:%M:%S")
                pools = scan_all_pools()
                if pools:
                    latest_pools = pools
                safe_print(f"[{now_hk} HKT] Sync ok ({len(pools)} groups)")
                off_changed = False
                if pools and _last_full_scan_meta.get("seen_pids"):
                    off_changed = check_offline_pools(
                        _last_full_scan_meta.get("seen_pids") or set(),
                        int(_last_full_scan_meta.get("all_count") or 0),
                        silent=False,
                    )
                al_changed = evaluate_pool_alerts(pools) if pools else False
                if off_changed or al_changed or price_tracker.dirty:
                    save_state(sync_git=True, force_git=False)
                check_and_send_daily_price_excel()

            # B. 每 20 秒輕量級高頻狙擊（1 次列表請求偵測下架/重開/補貨/開抽/降價/小池異動）
            elif now - last_fast_ts >= FAST_SCAN_INTERVAL_SEC:
                last_fast_ts = now
                changed_pools = fast_snipe_check()
                if changed_pools:
                    safe_print(f"[FastSnipe] Updated {[p['id'] for p in changed_pools]}")
                    if evaluate_pool_alerts(changed_pools) or price_tracker.dirty:
                        save_state(sync_git=True, force_git=False)

            # C. 若有待推送之節流 state.json / price_changes.json 變更且已過 5 分鐘冷卻，背景同步一次
            if (_state_dirty or price_tracker.dirty) and (time.time() - _last_git_sync_ts >= STATE_GIT_SYNC_INTERVAL_SEC):
                save_state(sync_git=True, force_git=True)

            # D. 在空檔進行 Telegram getUpdates 長輪詢 (timeout <= 5s)
            next_wake = min(
                SCAN_INTERVAL_SEC - (time.time() - last_scan_ts),
                FAST_SCAN_INTERVAL_SEC - (time.time() - last_fast_ts),
            )
            poll_timeout = max(1, min(5, int(next_wake)))

            updates = get_tg_updates(offset=last_update_id, timeout=poll_timeout)
            for u in updates:
                u_id = u["update_id"]
                last_update_id = max(last_update_id, u_id + 1)

                msg = u.get("message")
                if not msg:
                    continue
                chat = msg.get("chat", {})
                chat_id = str(chat.get("id", "")).strip()
                allowed_chat_id = str(TG_CHAT_ID or "").strip()
                if not allowed_chat_id or chat_id != allowed_chat_id:
                    continue

                text = msg.get("text", "").strip()
                if not text:
                    continue

                msg_id = msg.get("message_id")
                reply = dispatch_tg_command(text, start_ts, end_ts, reply_to_message_id=msg_id)
                if reply:
                    send_tg(reply, reply_to_message_id=msg_id)

        except Exception as e:
            safe_print(f"[Loop] {type(e).__name__}")
            time.sleep(2)

    # 結束班次或收到 SIGTERM 前，確保所有待寫入之狀態必同步回 GitHub
    if _state_dirty or price_tracker.dirty or _stop_requested:
        safe_print("[Shutdown] Flushing state before exit...")
        save_state(sync_git=True, force_git=True)


if __name__ == "__main__":
    try:
        main()
    except Exception as e:
        safe_print(f"[Fatal] {type(e).__name__}")
        raise SystemExit(1)
