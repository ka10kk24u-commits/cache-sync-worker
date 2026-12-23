import os
import re
import sys
import time
import json
import base64
import threading
import html as html_lib
import argparse
import subprocess
import urllib.parse
from datetime import datetime, timezone, timedelta
from concurrent.futures import ThreadPoolExecutor
from curl_cffi import requests as cffi_requests
import requests

HK_TZ = timezone(timedelta(hours=8))
MARKET_FILE = "market_prices.json"

_EP_B64 = (
    "eyJ3ZWJfYmFzZSI6Imh0dHBzOi8vd3d3Lmx1Y2t1dGNnLmNvbSIsImFwaV9saXN0IjoiaHR0cHM6Ly9hcGkubHVja3V0Y2cuY29tL2FwaS9nZXRDYXJkU29ydEJ5QnJhbmQiLC"
    "JhcGlfZGV0YWlsIjoiaHR0cHM6Ly9hcGkubHVja3V0Y2cuY29tL2FwaS9nZXRDYXJkc0J5U29ydCIsInBvb2xfbGluayI6Imh0dHBzOi8vd3d3Lmx1Y2t1dGNnLmNvbS8jL2NhcmRzL3twaWR9Iiw"
    "ibWt0X2Jhc2UiOiJodHRwczovL3Nua3JkdW5rLmNvbSJ9"
)
EP = json.loads(base64.b64decode(_EP_B64).decode("utf-8"))


def resolve_raw_market_url() -> str:
    custom = os.getenv("RAW_MARKET_URL", "").strip()
    if custom:
        return custom
    repo = os.getenv("GITHUB_REPOSITORY", "").strip()
    if not repo:
        try:
            out = subprocess.check_output(
                ["git", "config", "--get", "remote.origin.url"],
                stderr=subprocess.DEVNULL,
                text=True,
                timeout=3,
            ).strip()
            m = re.search(r"github\.com[:/]([^/]+/[^/.]+?)(?:\.git)?$", out)
            if m:
                repo = m.group(1)
        except Exception:
            pass
    if repo:
        return f"https://raw.githubusercontent.com/{repo}/main/{MARKET_FILE}"
    return ""


TARGET_HEADERS = {
    "accept": "application/json, text/plain, */*",
    "content-type": "application/json",
    "language": "zh-Hant",
    "origin": EP["web_base"],
    "referer": f"{EP['web_base']}/",
    "user-agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
}

DEFAULT_FX_TO_HKD = {
    "HKD": 1.0,
    "USD": 7.78,
    "JPY": 0.050,
    "EUR": 8.40,
    "GBP": 9.90,
    "SGD": 5.80,
    "AUD": 5.10,
    "CAD": 5.60,
    "TWD": 0.242,
    "CNY": 1.08,
    "KRW": 0.0056,
}

# 英文關鍵詞過濾：用來區分商品形態與語系版本
FOREIGN_EDITIONS = ["[CN]", "[IDN]", "[KR]", "[TC]", "[TH]"]
JUNK_TITLE_PATTERNS = ["campaign ended", "【campaign", "キャンペーン", "抽選", "プレゼント"]
NO_SHRINK_PATTERNS = ["[no shrink]", "no shrink", "without shrink", "シュリンクなし", "シュリンク無"]


def normalize_condition(cond: str) -> str:
    c = (cond or "").strip()
    if not c or c.lower() == "none":
        return ""
    up = re.sub(r"\s+", " ", c.upper())
    m = re.fullmatch(r"(PSA|BGS|ARS|SGC|CGC)\s*(\d+(?:\.\d+)?)", up)
    if m:
        return f"{m.group(1)} {m.group(2)}"
    return up


def clean_card_name(name: str) -> str:
    return re.sub(r"\s+", " ", html_lib.unescape((name or "").strip()))


def make_card_key(name: str, cond: str) -> str:
    return f"{clean_card_name(name)}||{normalize_condition(cond)}"


def extract_img_stem(url: str) -> str:
    if not url:
        return ""
    m = re.search(r"/([^/?]+?)(?:\.[a-zA-Z0-9]+)?(?:\?|$)", url)
    return m.group(1).lower() if m else ""


def fetch_fx_rates() -> dict:
    """取得即時外幣轉港幣匯率表 (以 open.er-api.com 為主，失敗回退預設值)"""
    rates = DEFAULT_FX_TO_HKD.copy()
    try:
        r = requests.get("https://open.er-api.com/v6/latest/HKD", timeout=10)
        if r.status_code == 200:
            data = r.json()
            raw_rates = data.get("rates") or {}
            for cur in list(rates.keys()):
                if cur == "HKD":
                    rates["HKD"] = 1.0
                elif cur in raw_rates and float(raw_rates[cur]) > 0:
                    rates[cur] = round(1.0 / float(raw_rates[cur]), 6)
            print(f"[FX] 即時匯率載入成功: USD->HKD={rates['USD']}, JPY->HKD={rates['JPY']}")
    except Exception as e:
        print(f"[FX] 即時匯率載入失敗，使用預設值: {e}")
    return rates


def to_hkd(amount: float, currency: str, fx_rates: dict) -> float:
    cur = (currency or "HKD").upper()
    rate = fx_rates.get(cur) or DEFAULT_FX_TO_HKD.get(cur, 1.0)
    return round(float(amount) * float(rate), 2)


def is_voucher_card(name: str) -> bool:
    return any(
        k in (name or "")
        for k in ["兌換卷", "兌換券", "兌現卷", "兌現券", "兑换卷", "兑换券", "兑现卷", "兑现券", "代金券", "金幣券", "金幣卷"]
    )


def parse_voucher_coins(name: str, fallback_price: float = 0.0) -> float:
    """從金幣兌換/兌現券名稱提取實際面額金幣，如 '550兌現卷' -> 550.0, '330金幣兌換卷' -> 330.0"""
    m = re.search(r"(\d+(?:\.\d+)?)\s*(?:金幣|金币)?(?:兌換|兌現|兑换|兑现|代金)?[卷券]", str(name or ""))
    if m:
        try:
            v = float(m.group(1))
            if v > 0:
                return v
        except ValueError:
            pass
    # 若名稱未寫數字，按平台 0.92 退幣係數估算
    return round(float(fallback_price) * 0.92, 2) if fallback_price > 0 else 0.0


def is_bulk_card(name: str, price: float) -> bool:
    return price <= 1.0 or "純白卡" in name


def is_mystery_card(name: str, img: str) -> bool:
    if any(k in name for k in ["隨機", "2份1專用", "二份一", "神秘", "福袋"]):
        return True
    return False


def classify_product_kind(name: str) -> str:
    """區分商品型態：pack / box / deck / tin / card"""
    low = name.lower()
    if extract_card_code(name):
        return "card"
    if any(k in low for k in ["ミニティン", "mini tin", " tin"]):
        return "tin"
    if any(k in low for k in ["デッキ", "deck"]):
        return "deck"
    if any(k in low for k in ["ボックス", "box", "carton", "カートン", "case"]):
        return "box"
    if any(k in low for k in ["パック", "pack"]):
        return "pack"
    if re.search(r"\[[^\]]+\]", name):
        return "card"
    return "other"


def extract_card_code(name: str) -> str:
    """取出方括號內卡號，例如 [SM9 102/095] 或 [M6a B/RGB]"""
    codes = re.findall(r"\[([^\]]+)\]", name)
    for c in codes:
        cu = c.strip().upper()
        if cu in ("EN", "CN", "JP", "KR", "IDN", "TC", "TH", "PROMO", "ENGLISH VER."):
            continue
        if "/" in cu or "-" in cu or " " in cu:
            return c.strip()
    return ""


def norm_code(code: str) -> str:
    return re.sub(r"\s+", " ", (code or "").strip().upper())


def extract_en_title_from_desc(desc: str) -> str:
    """從雙語描述取出英文標題"""
    if not desc:
        return ""
    text = html_lib.unescape(desc)
    m = re.search(r"（([^）]+)）の在庫あり", text)
    if m:
        return re.sub(r"\s+", " ", m.group(1)).strip()
    return ""


def sanitize_query(q: str) -> str:
    """清除會導致 SNKRDUNK 搜尋回傳 0 筆的標點符號"""
    q = html_lib.unescape(q or "")
    q = re.sub(r'["「」『』（）()【】\[\]:：&＆,，]', " ", q)
    q = re.sub(r"\s+", " ", q).strip()
    return q


def build_search_queries(name: str, desc: str) -> list:
    queries = []
    name_clean = clean_card_name(name)
    en_title = extract_en_title_from_desc(desc)
    code = extract_card_code(name_clean) or extract_card_code(en_title)
    kind = classify_product_kind(name_clean)

    # 1. 有卡號時：卡號是最精準且短的檢索鍵
    if code:
        # 完整卡號（標準數字卡號如 SM9 102/095）
        if re.search(r"\d+/\d+", code):
            queries.append(code)
            short_code = re.sub(r"/\d+", "", code).strip()
            if short_code != code:
                queries.append(short_code)
        else:
            # 特殊卡號如 M6a B/RGB、SV-P 等：把斜線換空白並搭配英文名稱
            code_space = re.sub(r"[/\\]", " ", code).strip()
            set_part = code.split()[0] if " " in code else code_space
            if en_title:
                en_head = re.split(r"[\[\(]", en_title)[0].strip()
                en_head = re.sub(r"\b(ex|GX|V|VMAX|VSTAR|SAR|SR|UR|AR|HR|CSR|CHR|RR|RRR|MUR|FUR|SA)\b", "", en_head, flags=re.I).strip()
                if en_head:
                    queries.append(f"{en_head} {set_part}".strip())
            queries.append(code_space)
            queries.append(code)

    # 2. 有英文原標題時：去掉括號與引號後搜尋（對卡盒、禮盒、單包極準）
    if en_title:
        en_no_paren = re.sub(r"\([^)]*\)", " ", en_title)
        en_q = sanitize_query(en_no_paren)
        if en_q:
            queries.append(en_q)
        # 若為 Box/Pack/Deck/Tin，取引號內主題名 + 類型（長標題同時加短詞前綴防 SNKRDUNK 過濾）
        m_en_q = re.search(r'"([^"]+)"', en_title)
        if m_en_q:
            sub = sanitize_query(m_en_q.group(1))
            sub_words = sub.split()
            if len(sub_words) > 3:
                queries.append(" ".join(sub_words[:3]))
            if len(sub_words) > 2:
                queries.append(" ".join(sub_words[:2]))
            if kind == "box":
                queries.append(f"{sub} Box")
            elif kind == "pack":
                queries.append(f"{sub} Pack")
            elif kind == "deck":
                queries.append(f"{sub} Deck")
            elif kind == "tin":
                queries.append(f"{sub} Tin")
            queries.append(sub)

    # 3. 從主標題引號「...」或 "..." 提取
    m_q = re.search(r'[「"]([^」"]+)[」"]', name_clean)
    if m_q:
        sub = sanitize_query(m_q.group(1))
        if sub:
            # 若引號內含英數前綴（例如 "30th CELEBRATION プレミアム..."），提取英數短詞
            ascii_words = re.findall(r"[A-Za-z0-9][A-Za-z0-9'\-]*", sub)
            if len(ascii_words) >= 2:
                # 若詞尾為 ex (如 "Terastal Festival ex")，額外生成去掉 ex 的詞組提高搜尋命中率
                no_ex = [w for w in ascii_words if w.lower() != "ex"]
                short_core = " ".join((no_ex if len(no_ex) >= 2 else ascii_words)[:3])
                if kind == "box":
                    queries.append(f"{short_core} Box")
                elif kind == "pack":
                    queries.append(f"{short_core} Pack")
                queries.append(short_core)
            if kind == "box":
                queries.append(f"{sub} Box")
            elif kind == "pack":
                queries.append(f"{sub} Pack")
            elif kind == "deck":
                queries.append(f"{sub} Deck")
            elif kind == "tin":
                queries.append(f"{sub} Tin")
            queries.append(sub)

    # 4. 清理過的主標題（去掉括號與前綴）
    no_paren = re.sub(r"\([^)]*\)", " ", name_clean)
    no_prefix = re.sub(r"^(Pokemon Card Game|ポケモンカードゲーム)\s*(MEGA|Scarlet & Violet|Sword & Shield)?\s*", "", no_paren, flags=re.I)
    sq = sanitize_query(no_prefix)
    if sq:
        queries.append(sq)

    # 去重保序
    dedup = []
    seen = set()
    for q in queries:
        q = q.strip()
        if q and q.lower() not in seen:
            seen.add(q.lower())
            dedup.append(q)
    return dedup[:5]


def is_junk_candidate(cand_name: str, target_name: str, target_desc: str) -> bool:
    low = (cand_name or "").lower()
    if any(j in low for j in JUNK_TITLE_PATTERNS):
        return True
    target_all = f"{target_name} {target_desc}".upper()
    target_low = f"{target_name} {target_desc}".lower()
    # 過濾掉「無原膜 [No shrink]」盒裝，除非原卡片本身標示無膜
    cand_no_shrink = any(p in low for p in NO_SHRINK_PATTERNS)
    target_no_shrink = any(p in target_low for p in NO_SHRINK_PATTERNS)
    if cand_no_shrink and not target_no_shrink:
        return True
    # 過濾掉非目標語系版本（如中文/印尼/韓文/英文版），除非原卡片本身就是該語系
    for ed in FOREIGN_EDITIONS:
        if ed in cand_name.upper() and ed not in target_all:
            return True
    target_is_en = ("英語版" in target_name) or ("[EN]" in target_all) or ("(EN)" in target_all) or ("ENGLISH VER" in target_all)
    cand_is_en = ("[EN]" in cand_name.upper()) or ("ENGLISH" in low)
    if cand_is_en and not target_is_en:
        return True
    if target_is_en and not cand_is_en:
        return True
    return False


def parse_v2_search_candidates(payload: dict) -> list:
    """從 SNKRDUNK /en/v2/search 回應抽取標準目錄候選（優先 rankingProducts，過濾二手個體列表並抽取數值 ID）"""
    if not isinstance(payload, dict):
        return []
    search_obj = payload.get("search") or {}
    raw_list = []
    if isinstance(search_obj, dict):
        raw_list.extend(search_obj.get("rankingProducts") or [])
        raw_list.extend(search_obj.get("products") or [])
    # 相容舊版 v1 欄位
    raw_list.extend(payload.get("streetwears") or [])
    raw_list.extend(payload.get("sneakers") or [])

    cands = []
    seen_ids = set()
    for it in raw_list:
        if not isinstance(it, dict):
            continue
        if it.get("isUsed") or it.get("productType") == "secondHandUsedListing":
            continue
        link = str(it.get("link") or "")
        if "/used/" in link:
            continue
        cid = it.get("id")
        if cid is None:
            m_link = re.search(r"/(?:trading-cards|apparels|products)/(\d+)", link)
            if m_link:
                cid = int(m_link.group(1))
            else:
                pcode = str(it.get("productCode") or "")
                m_code = re.search(r"(\d+)$", pcode)
                if m_code:
                    cid = int(m_code.group(1))
        if cid is None:
            continue
        try:
            cid_int = int(cid)
        except (TypeError, ValueError):
            continue
        if cid_int in seen_ids:
            continue
        seen_ids.add(cid_int)
        norm_item = dict(it)
        norm_item["id"] = cid_int
        cands.append(norm_item)
    return cands


def match_candidate(cands: list, name: str, desc: str, img_stem: str) -> tuple:
    """
    3 層精準比對：
    Tier 1: 圖床檔名 UUID 完全一致
    Tier 2: 卡號 [SET NUM/DEN] 完全一致（且排除活動/異語系）
    Tier 3: 正規化英文標題 / 商品型態一致
    回傳 (candidate_dict, match_via) 或 (None, "")
    """
    name_clean = clean_card_name(name)
    en_title = extract_en_title_from_desc(desc)
    target_code = norm_code(extract_card_code(name_clean) or extract_card_code(en_title))
    target_kind = classify_product_kind(name_clean)

    # 過濾雜訊候選
    valid = [c for c in cands if not is_junk_candidate(c.get("name", ""), name_clean, desc)]

    # Tier 1: UUID 精準比對 (最高優先，不受語系/標題細微變化影響)
    if img_stem:
        for c in valid:
            if extract_img_stem(c.get("thumbnailUrl") or "") == img_stem:
                return c, "uuid"

    # Tier 2: 卡號精準比對
    if target_code:
        for c in valid:
            cname = clean_card_name(c.get("name", ""))
            cand_code = norm_code(extract_card_code(cname))
            if cand_code and cand_code == target_code:
                # 避免如 SV2a 025/165 的普通版 vs Master Ball Mirror 混配：若有鏡面字樣檢查一致
                t_master = ("マスターボール" in name_clean) or ("master ball" in (name_clean + " " + en_title).lower())
                c_master = "master ball" in cname.lower()
                t_poke = ("モンスターボール" in name_clean) or ("poke ball" in (name_clean + " " + en_title).lower())
                c_poke = "poke ball" in cname.lower()
                if t_master != c_master or t_poke != c_poke:
                    continue
                return c, "code"

    # Tier 3: 正規化標題比對（對無卡號原膜卡盒、禮盒、單包、構築牌組）
    target_norm_set = set()
    if en_title:
        target_norm_set.add(sanitize_query(en_title).lower())
    target_norm_set.add(sanitize_query(name_clean).lower())

    for c in valid:
        cname = clean_card_name(c.get("name", ""))
        cand_kind = classify_product_kind(cname)
        # 型態防呆：Box 不能配到 Pack，Card 不能配到 Box
        if target_kind in ("box", "pack", "deck", "tin") and cand_kind != target_kind:
            continue
        cnorm = sanitize_query(cname).lower()
        if cnorm in target_norm_set:
            return c, "title_exact"

    # Tier 3b: 高重疊詞彙比對（針對卡盒/牌組/單包等無卡號商品，需所有核心字皆命中且型態吻合）
    if not target_code and target_kind in ("box", "pack", "deck", "tin"):
        ref_str = en_title or name_clean
        # 取出關鍵識別詞（去除通用字）
        stop_words = {"pokemon", "card", "game", "mega", "expansion", "enhanced", "high", "class", "pack", "box", "constructed", "deck", "set", "mini", "tin", "scarlet", "violet", "sword", "shield", "the"}
        tokens = [w for w in sanitize_query(ref_str).lower().split() if len(w) >= 2 and w not in stop_words]
        if tokens:
            best_c = None
            best_score = 0.0
            for c in valid:
                cname = clean_card_name(c.get("name", ""))
                if classify_product_kind(cname) != target_kind:
                    continue
                cnorm = sanitize_query(cname).lower()
                c_words = set(cnorm.split())
                hits = sum(1 for tok in tokens if tok in c_words)
                score = hits / len(tokens)
                if score >= 0.8 and score > best_score:
                    best_score = score
                    best_c = c
            if best_c:
                return best_c, "title_fuzzy"

    return None, ""


def extract_initial_min_prices(page_html: str) -> dict:
    key = '"initialMinPrices":'
    pos = page_html.find(key)
    if pos == -1:
        return {}
    try:
        obj, _ = json.JSONDecoder().raw_decode(page_html, pos + len(key))
        return obj if isinstance(obj, dict) else {}
    except Exception:
        return {}


def parse_snkr_price(initial_prices: dict, norm_cond: str, product_kind: str, fx_rates: dict) -> dict:
    """
    從 SNKRDUNK 詳情頁 initialMinPrices 解析最準確的單件港幣市價：
    - 單卡 (type=Conditions)：按 deal_condition 對應 psa_10 / psa_9 / like_new (A) 等。
    - 單包 (product_kind=pack)：排除 ¥1,000 (~HK$50) 最低下單門檻，計算多包組合最低單包價。
    - 卡盒/牌組/鐵盒 (type=Sizes)：取 1 box / 單件最低價。
    """
    if not initial_prices:
        return {}

    ptype = initial_prices.get("type") or ""
    entries = initial_prices.get("entries") or []
    top_min = initial_prices.get("minPrice") or {}
    top_cnt = str(initial_prices.get("listingCount") or "0")

    def make_result(val, cur, cond_label, cnt):
        if val is None or float(val) <= 0:
            return {}
        return {
            "market_hkd": to_hkd(float(val), cur, fx_rates),
            "raw_currency": (cur or "HKD").upper(),
            "raw_value": float(val),
            "snkr_cond": cond_label,
            "listing_count": str(cnt),
        }

    # Case 1: Single Card Conditions
    if ptype == "Conditions" or product_kind == "card":
        cond_map = {
            "PSA 10": ["psa_10"],
            "PSA 9": ["psa_9"],
            "PSA 8": ["psa_8_below"],
            "BGS 10": ["bgs_10_gold", "bgs_10_black"],
            "BGS 9.5": ["bgs_9_5"],
            "ARS 10": ["ars_10", "ars_10_plus"],
            "A": ["like_new"],
            "S": ["like_new"],
            "B": ["minor_scratches"],
            "C": ["moderate_scratches"],
            "": ["like_new"],
        }
        target_ids = cond_map.get(norm_cond, ["like_new"])
        for tid in target_ids:
            for e in entries:
                if e.get("id") == tid:
                    mp = e.get("minPrice") or {}
                    val = mp.get("value")
                    if val is not None and float(val) > 0:
                        return make_result(val, mp.get("currencyCode"), e.get("name") or tid, e.get("listingCount") or top_cnt)
        # 若為非鑑定卡且未指定條件，可用 top_min
        if not norm_cond and top_min.get("value"):
            return make_result(top_min["value"], top_min.get("currencyCode"), "min", top_cnt)
        return {}

    # Case 2: Booster Pack (Sizes) — 處理 ¥1,000 地板價，優先計算多包組合單包價
    if product_kind == "pack" and ptype == "Sizes":
        unit_candidates = []
        for e in entries:
            ename = (e.get("name") or "").lower()
            mp = e.get("minPrice") or {}
            val = mp.get("value")
            if val is None or float(val) <= 0:
                continue
            m_qty = re.search(r"(\d+)\s*(?:packs?|パック)", ename)
            if m_qty:
                qty = int(m_qty.group(1))
            elif "pack" in ename or "パック" in ename:
                qty = 1
            else:
                continue
            hkd_unit = to_hkd(float(val), mp.get("currencyCode"), fx_rates) / max(1, qty)
            unit_candidates.append((qty, hkd_unit, float(val), mp.get("currencyCode"), ename, e.get("listingCount")))

        if unit_candidates:
            # 優先挑選 qty >= 3 中單包最便宜者（避開 1~2 包的 ¥1,000 地板價）
            multi = [x for x in unit_candidates if x[0] >= 3]
            pool = multi if multi else unit_candidates
            best = min(pool, key=lambda x: x[1])
            qty, hkd_unit, raw_v, raw_c, ename, cnt = best
            return {
                "market_hkd": round(hkd_unit, 2),
                "raw_currency": (raw_c or "HKD").upper(),
                "raw_value": round(raw_v / qty, 2),
                "snkr_cond": f"1 pack (from {ename})",
                "listing_count": str(cnt or top_cnt),
            }

    # Case 3: Sealed Box / Deck / Tin (Sizes)
    if ptype == "Sizes" and entries:
        # 優先尋找 "1 box" / "1個" / "1 pack" 等單件規格
        for e in entries:
            ename = (e.get("name") or "").lower().strip()
            if re.match(r"^1(?:\s*(?:box|pack|tin|set|deck)\b|\s*個|$)", ename):
                mp = e.get("minPrice") or {}
                if mp.get("value"):
                    return make_result(mp["value"], mp.get("currencyCode"), e.get("name"), e.get("listingCount") or top_cnt)
        # 否則取第一個有價格的 entry
        for e in entries:
            mp = e.get("minPrice") or {}
            if mp.get("value"):
                return make_result(mp["value"], mp.get("currencyCode"), e.get("name") or "1 unit", e.get("listingCount") or top_cnt)

    if top_min.get("value"):
        return make_result(top_min["value"], top_min.get("currencyCode"), "min", top_cnt)

    return {}


class MarketPriceCache:
    """管理 market_prices.json 的載入、查詢、增量補價與持久化"""

    def __init__(self, filepath: str = MARKET_FILE):
        self.filepath = filepath
        self.data = {
            "schema_version": 1,
            "updated_at": "",
            "fx_rates": DEFAULT_FX_TO_HKD.copy(),
            "stats": {"total": 0, "verified": 0, "unverified": 0},
            "items": {},
            "img_index": {},
        }
        self.load_local()

    def load_local(self) -> bool:
        if os.path.exists(self.filepath):
            try:
                with open(self.filepath, "r", encoding="utf-8") as f:
                    obj = json.load(f)
                if isinstance(obj, dict) and isinstance(obj.get("items"), dict):
                    self.data = obj
                    return True
            except Exception as e:
                print(f"[市價快取] 讀取本地 {self.filepath} 失敗: {e}")
        return False

    def reload_from_remote(self, save_to_disk: bool = False) -> bool:
        """從遠端下載最新快取表（預設僅更新記憶體，不寫髒工作樹）"""
        raw_url = resolve_raw_market_url()
        if not raw_url:
            return False
        try:
            r = requests.get(f"{raw_url}?t={int(time.time())}", timeout=12)
            if r.status_code == 200:
                obj = r.json()
                if isinstance(obj, dict) and isinstance(obj.get("items"), dict):
                    self.data = obj
                    if save_to_disk and os.getenv("GITHUB_ACTIONS") != "true":
                        try:
                            tmp_path = f"{self.filepath}.tmp"
                            with open(tmp_path, "w", encoding="utf-8") as f:
                                json.dump(obj, f, indent=2, ensure_ascii=False, allow_nan=False)
                            os.replace(tmp_path, self.filepath)
                        except Exception:
                            pass
                    return True
        except Exception as e:
            print(f"[市價快取] 遠端熱更新失敗: {e}")
        return False

    def save_local(self):
        items = self.data.get("items") or {}
        verified_cnt = sum(1 for v in items.values() if v.get("verified"))
        self.data["updated_at"] = datetime.now(HK_TZ).isoformat(timespec="seconds")
        self.data["stats"] = {
            "total": len(items),
            "verified": verified_cnt,
            "unverified": len(items) - verified_cnt,
        }
        # 重建 img_index 供桌面篡改猴快速索引
        img_idx = {}
        for k, v in items.items():
            stem = v.get("img_stem") or ""
            cond = v.get("cond") or ""
            if stem:
                img_idx[f"{stem}||{cond}"] = k
        self.data["img_index"] = img_idx

        tmp_path = f"{self.filepath}.tmp"
        with open(tmp_path, "w", encoding="utf-8") as f:
            json.dump(self.data, f, indent=2, ensure_ascii=False, allow_nan=False)
        os.replace(tmp_path, self.filepath)

    def lookup(self, card: dict) -> dict:
        """依卡片字典查詢快取市價，支援 card_key 與 img_stem 雙重索引"""
        name = clean_card_name(card.get("card_name") or "")
        cond = normalize_condition(card.get("deal_condition") or "")
        items = self.data.get("items") or {}

        key = f"{name}||{cond}"
        if key in items:
            return items[key]

        stem = extract_img_stem(card.get("card_img") or "")
        if stem:
            img_idx = self.data.get("img_index") or {}
            mapped = img_idx.get(f"{stem}||{cond}")
            if mapped and mapped in items:
                return items[mapped]

        # 寬鬆名稱退回（不限條件）
        alt_key = f"{name}||"
        if alt_key in items:
            return items[alt_key]
        return {}


def lookup_single_card_live(session, card: dict, fx_rates: dict, existing: dict = None) -> dict:
    """針對單張項目查詢即時港幣市價"""
    name = clean_card_name(card.get("card_name") or "")
    cond = normalize_condition(card.get("deal_condition") or "")
    desc = html_lib.unescape(card.get("card_describe") or "")
    img = (card.get("card_img") or "").strip()
    img_stem = extract_img_stem(img)
    ref_price = float(card.get("card_price") or 0)
    now_str = datetime.now(HK_TZ).isoformat(timespec="seconds")

    # 只要既有記錄曾成功配對 snkr_id（即便當下暫無掛單），保留 snkr_id 免除重複搜尋浪費額度（僅 404 時清除重搜）
    use_cached_id = bool(existing and existing.get("snkr_id"))
    base = {
        "name": name,
        "cond": cond,
        "img_stem": img_stem,
        "ref_price": round(ref_price, 2),
        "market_hkd": None,
        "sold_hkd": existing.get("sold_hkd") if existing else None,
        "source": "unverified",
        "snkr_id": existing.get("snkr_id") if use_cached_id else None,
        "snkr_name": existing.get("snkr_name", "") if use_cached_id else "",
        "snkr_cond": "",
        "match_via": existing.get("match_via", "") if use_cached_id else "",
        "raw_currency": "",
        "raw_value": None,
        "listing_count": "",
        "verified": False,
        "low_liq": False,
        "updated_at": now_str,
    }

    # 1. 純白卡 / 極低價填充物
    if is_bulk_card(name, ref_price):
        base.update({"market_hkd": round(ref_price, 2), "source": "bulk", "verified": True})
        return base

    # 2. 平台金幣兌換/兌現券（實物市值 0，面額金幣記錄於 voucher_coins 供雙階段套利模型計算）
    if is_voucher_card(name):
        base.update({
            "market_hkd": 0.0,
            "voucher_coins": parse_voucher_coins(name, ref_price),
            "source": "voucher",
            "verified": True,
        })
        return base

    # 3. 隨機神秘獎項 / 福袋佔位符 -> 標註未驗價
    if is_mystery_card(name, img):
        base.update({"source": "mystery", "verified": False})
        return base

    product_kind = classify_product_kind(name)
    snkr_id = base["snkr_id"]
    match_via = base["match_via"]
    snkr_name = base["snkr_name"]

    def _search_snkr() -> tuple:
        queries = build_search_queries(name, desc)
        for q in queries:
            try:
                url = f"{EP['mkt_base']}/en/v2/search?keyword={urllib.parse.quote(q)}&perPage=20&page=1"
                r = session.get(url, timeout=12)
                if r.status_code in (403, 429):
                    return None, "", "", f"mkt_http_{r.status_code}"
                if r.status_code != 200:
                    continue
                d = r.json()
                cands = parse_v2_search_candidates(d)
                hit, via = match_candidate(cands, name, desc, img_stem)
                if hit:
                    return int(hit["id"]), hit.get("name") or "", via, ""
            except Exception:
                continue
            time.sleep(0.35)
        return None, "", "", ""

    # 若尚未綁定已驗證之 snkr_id，透過搜尋進行 3 層精準配對
    if not snkr_id:
        snkr_id, snkr_name, match_via, err_src = _search_snkr()
        if err_src:
            base["source"] = err_src
            return base

    if not snkr_id:
        return base

    base["snkr_id"] = snkr_id
    base["snkr_name"] = snkr_name
    base["match_via"] = match_via

    # 取得詳情頁 JSON（含各鑑定等級與規格精準報價）
    try:
        r_page = session.get(f"{EP['mkt_base']}/en/trading-cards/{snkr_id}", timeout=15)
        # 若既有 snkr_id 已失效 (404)，清除後重新搜尋一次避免永久鎖死
        if r_page.status_code == 404 and use_cached_id:
            snkr_id, snkr_name, match_via, err_src = _search_snkr()
            if err_src:
                base["snkr_id"] = None
                base["source"] = err_src
                return base
            if not snkr_id:
                base["snkr_id"] = None
                base["snkr_name"] = ""
                base["match_via"] = ""
                return base
            base["snkr_id"] = snkr_id
            base["snkr_name"] = snkr_name
            base["match_via"] = match_via
            r_page = session.get(f"{EP['mkt_base']}/en/trading-cards/{snkr_id}", timeout=15)
        if r_page.status_code in (403, 429):
            base["source"] = f"mkt_http_{r_page.status_code}"
            return base
        if r_page.status_code == 200:
            init_prices = extract_initial_min_prices(r_page.text)
            parsed = parse_snkr_price(init_prices, cond, product_kind, fx_rates)
            if parsed and parsed.get("market_hkd") is not None:
                mk = parsed["market_hkd"]
                cnt_str = str(parsed.get("listing_count") or "")
                # 低流動性異常防呆：僅 1 個掛單且開價超過參考標價 2.2 倍，查驗歷史成交避免異常掛單灌水
                if cnt_str == "1" and ref_price > 0 and mk > ref_price * 2.2:
                    has_sales = False
                    try:
                        r_hist = session.get(f"{EP['mkt_base']}/v1/apparels/{snkr_id}/sales-history", timeout=10)
                        if r_hist.status_code == 200 and (r_hist.json().get("history") or []):
                            has_sales = True
                    except Exception:
                        pass
                    if not has_sales:
                        base.update(parsed)
                        base["source"] = "mkt_low_liq"
                        base["low_liq"] = True
                        base["verified"] = False
                        return base

                base.update(parsed)
                base["source"] = "verified_mkt"
                base["verified"] = True
                # 對高價卡盒/單卡 (>= HK$1,000) 順手讀取近期成交紀錄中位數作為掛單溢價參考
                if mk >= 1000.0 and product_kind in ("box", "deck", "tin"):
                    try:
                        r_hist = session.get(f"{EP['mkt_base']}/v1/apparels/{snkr_id}/sales-history", timeout=8)
                        if r_hist.status_code == 200:
                            hist = r_hist.json().get("history") or []
                            jpy_prices = [
                                float(h.get("price"))
                                for h in hist[:5]
                                if isinstance(h, dict) and h.get("price") and float(h.get("price")) > 0
                                and (not h.get("size") or str(h.get("size")).startswith("1"))
                            ]
                            if jpy_prices:
                                jpy_prices.sort()
                                med_jpy = jpy_prices[len(jpy_prices) // 2]
                                base["sold_hkd"] = to_hkd(med_jpy, "JPY", fx_rates)
                    except Exception:
                        pass
                return base
    except Exception as e:
        base["source"] = f"mkt_err:{type(e).__name__}"

    return base


def collect_all_target_cards(session) -> dict:
    """掃描所有不重複項目 (key -> card_dict)"""
    r = session.post(
        EP["api_list"],
        headers=TARGET_HEADERS,
        json={"page": "1", "limit": "100", "brand": ""},
        timeout=15,
    )
    r.raise_for_status()
    res_obj = r.json().get("results")
    pools = res_obj.get("data", []) if isinstance(res_obj, dict) else (res_obj if isinstance(res_obj, list) else [])
    catalog = {}
    tls_pool = threading.local()

    def fetch_pool(p):
        pid = p["card_sort_id"]
        try:
            if not hasattr(tls_pool, "s"):
                tls_pool.s = cffi_requests.Session(impersonate="chrome120")
            r2 = tls_pool.s.post(
                EP["api_detail"],
                headers=TARGET_HEADERS,
                json={"page": "1", "limit": "9999", "card_sort_id": str(pid)},
                timeout=15,
            )
            time.sleep(0.15)
            if r2.status_code != 200 or r2.headers.get("x-maintenance-enabled") == "1":
                return {}
            return r2.json().get("results") or {}
        except Exception:
            return {}

    with ThreadPoolExecutor(max_workers=3) as ex:
        for info in ex.map(fetch_pool, pools):
            if not isinstance(info, dict):
                continue
            for _tag, items in (info.get("data") or {}).items():
                for c in (items or []):
                    key = make_card_key(c.get("card_name") or "", c.get("deal_condition") or "")
                    if key not in catalog:
                        catalog[key] = c
    return catalog


def is_stale(entry: dict, max_age_hours: float) -> bool:
    if not entry:
        return True
    ts = entry.get("updated_at")
    if not ts:
        return True
    try:
        dt = datetime.fromisoformat(ts)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=HK_TZ)
        age_hours = (datetime.now(HK_TZ) - dt).total_seconds() / 3600.0
        # 未驗價卡片 6 小時重試一次；已驗價卡片依 max_age_hours 刷新
        limit = min(6.0, max_age_hours) if not entry.get("verified") else max_age_hours
        return age_hours >= limit
    except Exception:
        return True


def sync_market_file_to_git() -> bool:
    try:
        subprocess.run(["git", "add", MARKET_FILE], timeout=15, check=True, capture_output=True)
        diff_res = subprocess.run(["git", "diff", "--staged", "--quiet"], timeout=10)
        if diff_res.returncode == 0:
            print(f"[Git] {MARKET_FILE} 無實質變更，略過推送")
            return True
        subprocess.run(
            ["git", "commit", "-m", "chore: update market prices cache [skip ci]"],
            timeout=15,
            check=True,
            capture_output=True,
        )
        for attempt in range(3):
            pull_res = subprocess.run(
                ["git", "pull", "--rebase", "--autostash", "origin", "main"],
                timeout=30,
                capture_output=True,
                text=True,
            )
            if pull_res.returncode != 0:
                print(f"[Git] pull --rebase 失敗: {pull_res.stderr}")
                subprocess.run(["git", "rebase", "--abort"], timeout=10, capture_output=True)
                return False
            push_res = subprocess.run(
                ["git", "push", "origin", "main"],
                timeout=30,
                capture_output=True,
                text=True,
            )
            if push_res.returncode == 0:
                print(f"[Git] {MARKET_FILE} 已成功推送至 GitHub")
                return True
            if attempt < 2:
                time.sleep(2 * (attempt + 1))
            else:
                print(f"[Git] push 失敗: {push_res.stderr}")
                return False
    except Exception as e:
        print(f"[Git] 同步 {MARKET_FILE} 異常: {e}")
    return False


def run_price_update(
    max_age_hours: float = 20.0,
    force: bool = False,
    retry_unverified: bool = False,
    limit: int = 0,
    workers: int = 1,
    delay: float = 0.75,
    push: bool = False,
):
    session = cffi_requests.Session(impersonate="chrome120")
    fx_rates = fetch_fx_rates()
    cache = MarketPriceCache(MARKET_FILE)
    cache.data["fx_rates"] = fx_rates

    # 先快速探測 /en/v2/search 連通性與 API 有效性（404 也會立刻警示而非靜默跳過）
    try:
        probe = session.get(f"{EP['mkt_base']}/en/v2/search?keyword=SV8a+217&perPage=1&page=1", timeout=12)
        print(f"[Probe] HTTP {probe.status_code}")
        if probe.status_code in (403, 429):
            print("[Probe] Rate limited (403/429), aborting update.")
            raise SystemExit(1)
        if probe.status_code != 200:
            print(f"[Probe] Unexpected HTTP {probe.status_code} on search endpoint, aborting update.")
            raise SystemExit(1)
    except SystemExit:
        raise
    except Exception as e:
        print(f"[Probe] Error: {type(e).__name__}")
        raise SystemExit(1)

    print("[Scan] Collecting catalog...")
    catalog = collect_all_target_cards(session)
    print(f"[Scan] Total unique items: {len(catalog)}")

    items = cache.data.setdefault("items", {})
    to_fetch = []
    for key, card in catalog.items():
        existing = items.get(key)
        if force or is_stale(existing, max_age_hours) or (retry_unverified and existing and not existing.get("verified")):
            to_fetch.append((key, card, existing))

    if limit > 0:
        to_fetch = to_fetch[:limit]

    print(f"[Update] Pending items: {len(to_fetch)} (workers={workers}, delay={delay}s)")
    lock = threading.Lock()
    tls = threading.local()
    stop_event = threading.Event()
    blocked_streak = [0]
    done = [0]

    def worker_fn(task):
        key, card, existing = task
        if stop_event.is_set():
            return
        if not hasattr(tls, "session"):
            tls.session = cffi_requests.Session(impersonate="chrome120")

        # 遇到 429 最多指數退避重試 2 次 (25s -> 50s)
        res = None
        for attempt in range(3):
            res = lookup_single_card_live(tls.session, card, fx_rates, existing=existing)
            src = res.get("source") or ""
            if src == "mkt_http_429" and attempt < 2 and not stop_event.is_set():
                wait_s = 25 * (attempt + 1)
                print(f"[429 Backoff] Waiting {wait_s}s before retry...")
                time.sleep(wait_s)
                continue
            break

        src = (res or {}).get("source") or ""
        try:
            with lock:
                if src.startswith("mkt_http_403") or src.startswith("mkt_http_429"):
                    blocked_streak[0] += 1
                    print(f"[Guard] Blocked streak {blocked_streak[0]} ({src})")
                    if blocked_streak[0] >= 3:
                        print("[Guard] Stopping early and saving completed items.")
                        stop_event.set()
                    return
                blocked_streak[0] = 0
                if not res.get("verified") and existing and existing.get("verified"):
                    existing["ref_price"] = res["ref_price"]
                    existing["updated_at"] = res["updated_at"]
                    items[key] = existing
                else:
                    items[key] = res
                done[0] += 1
                if done[0] % 25 == 0 or done[0] == len(to_fetch):
                    v_cnt = sum(1 for v in items.values() if v.get("verified"))
                    print(f"  Progress {done[0]}/{len(to_fetch)} | Verified {v_cnt}/{len(items)}")
                    cache.save_local()
        finally:
            time.sleep(delay)

    if workers <= 1:
        for task in to_fetch:
            worker_fn(task)
            if stop_event.is_set():
                break
    else:
        with ThreadPoolExecutor(max_workers=workers) as ex:
            list(ex.map(worker_fn, to_fetch))

    cache.save_local()
    st = cache.data["stats"]
    print(f"[Done] Total {st['total']} | Verified {st['verified']} | Unverified {st['unverified']}")

    if push or os.getenv("GITHUB_ACTIONS") == "true":
        if not sync_market_file_to_git():
            raise SystemExit(1)
    if blocked_streak[0] >= 3:
        raise SystemExit(1)


if __name__ == "__main__":
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")
    parser = argparse.ArgumentParser(description="Price Index Cache Updater")
    parser.add_argument("--max-age", type=float, default=20.0, help="快取過期小時數 (預設 20h)")
    parser.add_argument("--force", action="store_true", help="強制重抓所有項目")
    parser.add_argument("--retry-unverified", action="store_true", help="重新嘗試未驗價的項目")
    parser.add_argument("--limit", type=int, default=0, help="限制單輪最多查價筆數 (0=不限)")
    parser.add_argument("--workers", type=int, default=1, help="並發數 (預設 1 避免觸發 429)")
    parser.add_argument("--delay", type=float, default=0.75, help="每次查價間隔秒數 (預設 0.75s)")
    parser.add_argument("--push", action="store_true", help="完成後自動 commit & push 到 GitHub")
    args = parser.parse_args()
    run_price_update(
        max_age_hours=args.max_age,
        force=args.force,
        retry_unverified=args.retry_unverified,
        limit=args.limit,
        workers=args.workers,
        delay=args.delay,
        push=args.push,
    )
