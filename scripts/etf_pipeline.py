#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""ETF 每周净申购数据管线（沪深全市场 ETF）。

数据源（全部公开、无需登录）：
  1. 上交所 ETF 规模（按日）：query.sse.com.cn  commonQuery.do
     sqlId=COMMON_SSE_ZQPZ_ETFZL_XXPL_ETFGM_SEARCH_L   TOT_VOL 单位：万份
  2. 深交所 基金规模（按基金 + 日期区间）：www.szse.cn/api/report/ShowReport/data
     CATALOGID=scsj_fund_jjgm   current_size 单位：万份
  3. 天天基金 pingzhongdata：单位净值历史 + 持有人结构（机构/个人持有比例）
  4. 天天基金 jbgk 基本概况页：“跟踪标的”即标的指数名称
  5. 天天基金 fundcode_search.js：全部基金代码 -> 基金全称

用法：
    python scripts/etf_pipeline.py --full      # 全量回溯（首次 / 补历史）
    python scripts/etf_pipeline.py --weekly    # 每周增量更新
    python scripts/etf_pipeline.py --offline   # 只用本地缓存重算 payload
"""
from __future__ import annotations

import argparse
import bisect
import json
import os
import random
import re
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta
from pathlib import Path

import requests
from curl_cffi import requests as cffi_requests

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8")

ROOT = Path(__file__).resolve().parent.parent
CACHE = ROOT / "data" / "cache"
CACHE.mkdir(parents=True, exist_ok=True)
META_FILE = ROOT / "data" / "etf_meta.json"
PANEL_FILE = ROOT / "data" / "panel_shares.json"   # 累计份额面板（入库存档，保证增量更新不断档）
OUT_JS = ROOT / "data" / "etf_data.js"
OUT_JSON = ROOT / "data" / "etf_data.json"

UA = {
    "User-Agent": ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                   "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"),
    "Accept": "*/*",
    "Accept-Language": "zh-CN,zh;q=0.9",
}
# 使用 curl_cffi 伪装 TLS 指纹
SESSION = cffi_requests.Session(impersonate="chrome120")
SESSION.headers.update(UA)

HISTORY_START = "2025-09-01"   # 数据面板起点（机构/个人图从 2025-11 起）
CHART_START = "2025-11-01"
MIN_SCALE_YI = 10.0            # 样本 ETF 规模门槛（亿元）
INST_HIGH = 60.0               # 机构占比 >= 60% 全部计入机构
INST_LOW = 40.0                # 机构占比 <  40% 全部计入个人

# ---------------------------------------------------------------- 数据完整性阈值
SSE_MIN_ROWS = 200        # 上交所单日有效条数绝对下限（正常 ~900，历史早期 ~600）
SSE_MIN_RATIO = 0.85      # 相对上一有效日的下限，抓“只返回部分页”的截断
SSE_RETRIES = 5           # 单个交易日的重试次数（指数退避）
SSE_LOOKBACK_DAYS = 5     # “最新交易日”最多回退几个交易日
PANEL_MAX_DRIFT = 0.20    # 面板累计净申购相对上一版允许的最大偏差
PANEL_MIN_CODES = 0.95    # 面板代码数不得低于上一版的 95%
PAYLOAD_MIN_KEEP = 0.90   # 新 payload 样本数不得低于上一版的 90%


class DataIntegrityError(RuntimeError):
    """数据完整性问题：必须让 Actions 变红，绝不允许写入残缺数据。"""

# ---------------------------------------------------------------- 分组配置
GROUPS = [
    {"key": "hs300", "name": "沪深300", "order": 1,
     "track_kw": ["沪深300"], "name_kw": ["沪深300"],
     "exclude": ["增强", "价值", "红利", "低波", "成长", "ESG", "等权", "优选", "非银", "医药",
                 "全收益", "自由现金流", "A500", "300质量"]},
    {"key": "sse50", "name": "上证50", "order": 2,
     "track_kw": ["上证50"], "name_kw": ["上证50"],
     "exclude": ["500", "1000", "A50", "MSCI", "科创", "双创", "增强", "红利", "价值", "恒生",
                 "上证180", "上证380", "中证50", "180", "380"]},
    {"key": "csi500", "name": "中证500", "order": 3,
     "track_kw": ["中证500"], "name_kw": ["中证500"],
     "exclude": ["增强", "价值", "红利", "低波", "成长", "A500", "质量", "标普"]},
    {"key": "a500", "name": "中证A500", "order": 4,
     "track_kw": ["中证A500", "A500"], "name_kw": ["A500"],
     "exclude": ["增强", "红利", "价值", "成长", "低波", "质量", "A50指数", "A50ETF"]},
    {"key": "csi1000", "name": "中证1000", "order": 5,
     "track_kw": ["中证1000"], "name_kw": ["中证1000"],
     "exclude": ["增强", "价值", "红利", "低波", "成长", "2000", "科创", "质量"]},
    {"key": "csi2000", "name": "中证2000", "order": 6,
     "track_kw": ["中证2000"], "name_kw": ["中证2000"],
     "exclude": ["增强", "价值", "红利", "低波", "成长", "1000", "质量"]},
    {"key": "kc50", "name": "科创50", "order": 7,
     "track_kw": ["科创板50", "科创50"], "name_kw": ["科创50", "科创板50"],
     "exclude": ["增强", "芯片", "半导体", "100", "200", "科创100", "科创200", "双创", "创业"]},
    {"key": "cyb", "name": "创业板指", "order": 8,
     "track_kw": ["创业板指数", "创业板指"], "name_kw": ["创业板指数", "创业板ETF", "创业板指"],
     "exclude": ["50", "增强", "价值", "红利", "成长", "低波", "科创", "200", "双创", "人工智能"]},
    {"key": "kccy50", "name": "科创创业50", "order": 9,
     "track_kw": ["科创创业50", "双创50"], "name_kw": ["科创创业50", "双创50", "科创创业ETF", "双创ETF"],
     "exclude": ["增强", "人工智能", "AI", "100", "200"]},
    {"key": "dividend", "name": "红利", "order": 10,
     "track_kw": ["红利", "股息"], "name_kw": ["红利", "股息"],
     "exclude": ["增强", "港股", "恒生", "香港", "港通", "海外", "美国", "日本", "印度",
                 "该基金无", "质量", "主动", "自由现金流"]},
    {"key": "semi", "name": "半导体", "order": 11,
     "track_kw": ["半导体", "芯片", "集成电路"], "name_kw": ["半导体", "芯片", "集成电路"],
     "exclude": ["增强", "港股", "海外", "美国", "韩国", "中韩", "韩交所", "全球"]},
    {"key": "telecom", "name": "通信", "order": 12,
     "track_kw": ["通信设备", "5G", "通信主题", "电信"], "name_kw": ["通信ETF", "通信设备", "5G"],
     "exclude": ["增强", "港股", "海外", "美国", "物联网", "卫星", "电子", "信息技术", "央企"]},
]

# 交易简称被截断、需人工归类的个例（按需增补）
OVERRIDES = {
    "510330": "hs300",   # 华夏300
    "510350": "hs300",   # 工银300
    "515660": "hs300",   # 沪深300E
    "530000": "sse50",   # 50ETF基
    "588170": "semi",    # 科创半导
    "588080": "kc50",    # 科创板50
}

# 候选池粗筛关键词（在全称 + 交易简称中匹配，宁可多不可漏）
CAND_KW = ["沪深300", "上证50", "中证500", "A500", "中证1000", "中证2000", "科创50", "科创板50",
           "创业板", "科创创业", "双创", "红利", "股息", "半导", "芯片", "集成", "通信", "5G",
           "300ETF", "50ETF", "500ETF", "1000ETF", "2000ETF"]


# ---------------------------------------------------------------- 工具
def log(msg: str) -> None:
    print(msg, flush=True)


def cache_path(*parts: str) -> Path:
    p = CACHE.joinpath(*parts)
    p.parent.mkdir(parents=True, exist_ok=True)
    return p


def fetch(url: str, params: dict | None = None, referer: str = "", retries: int = 4,
          timeout: int = 40, headers: dict | None = None) -> str:
    hdr = dict(headers or {})
    if referer:
        hdr["Referer"] = referer
    last = None
    for i in range(retries):
        try:
            r = SESSION.get(url, params=params, headers=hdr, timeout=timeout)
            if r.status_code == 200:
                r.encoding = r.encoding or "utf-8"
                return r.text
            last = f"HTTP {r.status_code}"
        except Exception as exc:  # noqa: BLE001
            last = repr(exc)[:100]
        if i + 1 < retries:
            time.sleep(0.8 * (i + 1))
    raise RuntimeError(f"{url} {last}")


def atomic_write_text(path: Path, text: str) -> None:
    """先写同目录临时文件再原子替换，避免中断留下半截 JSON。"""
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(text, "utf-8")
    os.replace(tmp, path)


def num(v):
    if v is None:
        return None
    s = str(v).replace(",", "").strip()
    if not s or s in {"-", "--", "—"}:
        return None
    try:
        return float(s)
    except ValueError:
        return None


# 深交所对并发较敏感：全局最小间隔，避免连接被重置
_SZSE_LOCK = __import__("threading").Lock()
_SZSE_LAST = [0.0]


def _throttle(min_gap: float = 0.4) -> None:
    with _SZSE_LOCK:
        wait = min_gap - (time.time() - _SZSE_LAST[0])
        if wait > 0:
            time.sleep(wait)
        _SZSE_LAST[0] = time.time()


# ---------------------------------------------------------------- 交易所份额
SSE_URL = "https://query.sse.com.cn/commonQuery.do"
SSE_PARAMS = {
    "isPagination": "true",
    "pageHelp.pageSize": "10000",
    "pageHelp.pageNo": "1",
    "pageHelp.beginPage": "1",
    "pageHelp.cacheSize": "1",
    "pageHelp.endPage": "1",
    "sqlId": "COMMON_SSE_ZQPZ_ETFZL_XXPL_ETFGM_SEARCH_L",
}
SSE_REF = "https://www.sse.com.cn/"
SSE_HEADERS = {
    "Referer": "https://www.sse.com.cn/",
    "Origin": "https://www.sse.com.cn",
    "Accept": "application/json, text/javascript, */*; q=0.01",
    "Accept-Language": "zh-CN,zh;q=0.9,en;q=0.8",
    "X-Requested-With": "XMLHttpRequest",
    "Connection": "keep-alive",
    "User-Agent": ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                   "(KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"),
}
SZSE_URL = "https://www.szse.cn/api/report/ShowReport/data"
SZSE_REF = "https://fund.szse.cn/marketdata/fundslist/index.html"


def sse_day(day: str, use_cache: bool = True, strict: bool = True,
            ref_count: int | None = None) -> dict:
    """上交所某交易日全部 ETF 份额（万份）。{code: {name, shares_wan}}

    strict=True（默认）：抓不到、条数为 0、条数明显偏少 → raise DataIntegrityError，
    绝不返回空字典，也绝不把空结果写进缓存（历史上就是这一点把数据清空的）。
    """
    if os.environ.get("ETF_DISABLE_SSE") == "1":
        raise DataIntegrityError(f"ETF_DISABLE_SSE=1（演练模式）：上交所 {day} 视为不可用")

    fp = cache_path("sse", f"{day}.json")
    if use_cache and fp.exists():
        cached = None
        try:
            cached = json.loads(fp.read_text("utf-8"))
        except Exception:  # noqa: BLE001
            cached = None
        if isinstance(cached, dict) and len(cached) >= SSE_MIN_ROWS:
            return cached
        # 空/残缺缓存视为脏数据，删除后重新抓取
        try:
            fp.unlink()
        except OSError:
            pass
        log(f"      丢弃脏缓存 sse/{day}.json")

    last = ""
    for attempt in range(SSE_RETRIES):
        try:
            js = json.loads(fetch(SSE_URL, dict(SSE_PARAMS, STAT_DATE=day),
                                  headers=SSE_HEADERS, retries=1, timeout=45))
            rows = (js.get("pageHelp") or {}).get("data") or js.get("result") or []
            out = {}
            for r in rows:
                if r.get("STAT_DATE") != day:
                    continue
                code = (r.get("SEC_CODE") or "").strip()
                vol = num(r.get("TOT_VOL"))
                if code and vol is not None:
                    out[code] = {"name": (r.get("SEC_NAME") or "").strip(), "shares_wan": vol}
            n = len(out)
            if n < SSE_MIN_ROWS:
                last = f"仅 {n} 条（绝对下限 {SSE_MIN_ROWS}）"
            elif ref_count and n < ref_count * SSE_MIN_RATIO:
                last = f"仅 {n} 条（低于前一日 {ref_count} 条的 {SSE_MIN_RATIO:.0%}）"
            else:
                atomic_write_text(fp, json.dumps(out, ensure_ascii=False))
                return out
        except Exception as exc:  # noqa: BLE001
            last = str(exc)[:120]
        if attempt + 1 < SSE_RETRIES:
            delay = min(2 ** attempt, 16) + random.random()
            log(f"      SSE {day} 第 {attempt + 1} 次失败（{last}），{delay:.0f}s 后重试")
            time.sleep(delay)

    try:
        fp.unlink()
    except OSError:
        pass
    msg = f"上交所 {day} 抓取失败：{last}"
    if strict:
        raise DataIntegrityError(msg)
    log(f"  ! {msg}")
    return {}


def resolve_latest(trade_days: list, panel: dict | None = None) -> tuple:
    """确定“最新可用交易日”：从最新交易日往前最多 SSE_LOOKBACK_DAYS 天，

    取第一个上交所数据通过校验的日子。全都不行则 raise（历史数据保持不变）。
    返回 (latest_day, sse_day_map)。
    """
    panel = panel or {}
    ref = None
    if panel:
        last_d = max((max(v) for v in panel.values() if v), default=None)
        if last_d:
            ref = sum(1 for v in panel.values() if last_d in v)
    for d in reversed(trade_days[-SSE_LOOKBACK_DAYS:]):
        try:
            day_map = sse_day(d, use_cache=False, strict=True, ref_count=ref)
        except DataIntegrityError as exc:
            log(f"      最新日 {d} 不可用：{exc}")
            continue
        if ref is None:
            ref = len(day_map)
        log(f"      最新可用交易日 {d}（上交所 {len(day_map)} 只）")
        return d, day_map
    raise DataIntegrityError(
        f"上交所连续 {SSE_LOOKBACK_DAYS} 个交易日不可用，终止运行（历史数据未改动）")


def szse_chunk(start: str, end: str, code: str = "", use_cache: bool = True) -> list:
    """深交所基金规模（日期区间，自动翻页）。失败时不落缓存。"""
    tag = f"{start}_{end}" + (f"_{code}" if code else "_all")
    fp = cache_path("szse", f"{tag}.json")
    if use_cache and fp.exists():
        try:
            return json.loads(fp.read_text("utf-8"))
        except Exception:  # noqa: BLE001
            pass
    rows: list = []
    page = 1
    failed = False
    while True:
        params = {
            "SHOWTYPE": "JSON", "CATALOGID": "scsj_fund_jjgm", "TABKEY": "tab1",
            "jjlb": "ETF", "txtStart": start, "txtEnd": end, "random": "0.137",
            "tab1PAGENO": str(page),
        }
        if code:
            params["txtDm"] = code
        try:
            _throttle(1.0)
            js = json.loads(fetch(SZSE_URL, params, referer=SZSE_REF, retries=3))
        except Exception as exc:  # noqa: BLE001
            log(f"  ! SZSE {tag} p{page} {str(exc)[:60]}")
            failed = True
            break
        block = js[0] if js else {}
        md = block.get("metadata") or {}
        data = block.get("data") or []
        rows.extend(data)
        if page >= int(md.get("pagecount") or 0) or not data:
            break
        page += 1
        if page > 60:
            break
    if failed:
        return rows
    fp.write_text(json.dumps(rows, ensure_ascii=False), "utf-8")
    return rows


# ---------------------------------------------------------------- 净值 / 持有人 / 全称
def pingzhong(code: str, use_cache: bool = True) -> dict:
    """天天基金 pingzhongdata：净值历史 + 持有人结构。"""
    fp = cache_path("pz", f"{code}.js")
    if not (use_cache and fp.exists()):
        try:
            txt = fetch(f"https://fund.eastmoney.com/pingzhongdata/{code}.js",
                        referer=f"https://fund.eastmoney.com/{code}.html")
            fp.write_text(txt, "utf-8")
        except Exception as exc:  # noqa: BLE001
            log(f"  ! pingzhong {code} {str(exc)[:50]}")
            return {}
    txt = fp.read_text("utf-8", "ignore")
    out: dict = {"nav": {}, "holder": [], "name": ""}
    m = re.search(r'fS_name\s*=\s*"(.*?)"', txt)
    if m:
        out["name"] = m.group(1)
    m = re.search(r"Data_netWorthTrend\s*=\s*(\[.*?\])\s*;", txt, re.S)
    if m:
        try:
            for pt in json.loads(m.group(1)):
                # 东财时间戳为北京时间当日 0 点（= UTC 前一日 16 点），+8h 还原
                d = datetime.utcfromtimestamp(pt["x"] / 1000 + 8 * 3600).strftime("%Y-%m-%d")
                if pt.get("y") is not None:
                    out["nav"][d] = float(pt["y"])
        except Exception:  # noqa: BLE001
            pass
    m = re.search(r"Data_holderStructure\s*=\s*(\{.*?\})\s*;", txt, re.S)
    if m:
        try:
            hs = json.loads(m.group(1))
            cats = hs.get("categories") or []
            ser = {s["name"]: s["data"] for s in hs.get("series") or []}
            inst = next((v for k, v in ser.items() if "机构" in k), None)
            ret = next((v for k, v in ser.items() if "个人" in k), None)
            if inst is not None:
                for i, cat in enumerate(cats):
                    iv = inst[i] if i < len(inst) else None
                    rv = ret[i] if ret and i < len(ret) else None
                    out["holder"].append({
                        "period": cat,
                        "inst": float(iv) if iv is not None else None,
                        "retail": float(rv) if rv is not None else None,
                    })
        except Exception:  # noqa: BLE001
            pass
    return out


def jbgk_track(code: str) -> str:
    """天天基金基本概况页“跟踪标的”。"""
    try:
        html = fetch(f"https://fundf10.eastmoney.com/jbgk_{code}.html",
                     referer="https://fundf10.eastmoney.com/")
    except Exception:  # noqa: BLE001
        return ""
    m = re.search(r"<th>\s*跟踪标的\s*</th>\s*<td[^>]*>(.*?)</td>", html, re.S)
    if not m:
        m = re.search(r"<th>\s*业绩比较基准\s*</th>\s*<td[^>]*>(.*?)</td>", html, re.S)
    if not m:
        return ""
    txt = re.sub(r"<[^>]+>", " ", m.group(1))
    txt = txt.replace("&nbsp;", "").replace("收益率", "")
    txt = re.sub(r"\s+", "", txt).strip("：:　")
    return txt[:60]


def load_fund_names(use_cache: bool = True) -> dict:
    fp = cache_path("fundcode.json")
    if use_cache and fp.exists():
        try:
            return json.loads(fp.read_text("utf-8"))
        except Exception:  # noqa: BLE001
            pass
    try:
        txt = fetch("https://fund.eastmoney.com/js/fundcode_search.js",
                    referer="https://fund.eastmoney.com/")
        m = re.search(r"\[\[.*\]\]", txt, re.S)
        out = {row[0]: row[2] for row in json.loads(m.group(0))}
    except Exception as exc:  # noqa: BLE001
        log(f"  ! fundcode {str(exc)[:60]}")
        out = {}
    if out:
        fp.write_text(json.dumps(out, ensure_ascii=False), "utf-8")
    return out


# ---------------------------------------------------------------- 归类
def classify(code: str, short_name: str, full_name: str, track: str):
    if code in OVERRIDES:
        return OVERRIDES[code]
    hay_track = (track or "").replace("该基金无", "")
    hay_name = f"{short_name or ''} {full_name or ''}"
    hay_all = hay_name + " " + hay_track
    for g in GROUPS:
        hit = any(k in hay_track for k in g["track_kw"]) or any(k in hay_name for k in g["name_kw"])
        if not hit:
            continue
        if any(x in hay_all for x in g.get("exclude", [])):
            continue
        return g["key"]
    return None


def load_meta() -> dict:
    if META_FILE.exists():
        try:
            return json.loads(META_FILE.read_text("utf-8"))
        except Exception:  # noqa: BLE001
            return {}
    return {}


def save_meta(meta: dict) -> None:
    META_FILE.parent.mkdir(parents=True, exist_ok=True)
    META_FILE.write_text(json.dumps(meta, ensure_ascii=False, indent=1), "utf-8")


# ---------------------------------------------------------------- 面板
def load_panels(codes) -> tuple:
    navpan: dict = {}
    holders: dict = {}
    for code in codes:
        pz = pingzhong(code)
        navpan[code] = pz.get("nav", {})
        h = [x for x in (pz.get("holder") or []) if x.get("inst") is not None]
        if h:
            holders[code] = h[-1]
    return navpan, holders


def nav_on(navpan: dict, code: str, day: str):
    pane = navpan.get(code) or {}
    if day in pane:
        return pane[day]
    prev = [d for d in pane if d <= day]
    return pane[max(prev)] if prev else None


# ---------------------------------------------------------------- 份额面板：历史只增不改
def load_panel() -> dict:
    if not PANEL_FILE.exists():
        return {}
    try:
        data = json.loads(PANEL_FILE.read_text("utf-8"))
    except Exception as exc:  # noqa: BLE001
        raise DataIntegrityError(f"{PANEL_FILE.name} 解析失败，拒绝继续：{exc}")
    if not isinstance(data, dict):
        raise DataIntegrityError(f"{PANEL_FILE.name} 结构异常（应为 {{代码: {{日期: 份额}}}}）")
    return data


def merge_panel(old: dict, new: dict) -> dict:
    """旧数据先入；新数据只补“缺失日期”，绝不改写已有历史值。"""
    merged = {c: dict(v) for c, v in old.items()}
    for code, pane in new.items():
        dst = merged.setdefault(code, {})
        for d, v in pane.items():
            dst.setdefault(d, v)
    return merged


def _nav_lookup(navpan: dict, code: str):
    pane = navpan.get(code) or {}
    days = sorted(pane)
    if not days:
        return lambda _d: None

    def f(d):
        i = bisect.bisect_right(days, d) - 1
        return pane[days[i]] if i >= 0 else None

    return f


def panel_cumulative(panel: dict, navpan: dict, until: str) -> float:
    """与看板同一口径：自 CHART_START 起，Σ 每日(份额变动 × 当日净值)，单位亿元。"""
    total = 0.0
    for code, pane in panel.items():
        days = sorted(d for d in pane if d <= until)
        if len(days) < 2:
            continue
        navf = _nav_lookup(navpan, code)
        for i in range(1, len(days)):
            d, p = days[i], days[i - 1]
            if d < CHART_START:
                continue
            nv = navf(d) or navf(p)
            if not nv:
                continue
            total += (pane[d] - pane[p]) / 1e4 * nv
    return total


def validate_panel(old: dict, new: dict, navpan: dict) -> None:
    """写入前的硬校验：任何一条不通过都必须中止，且一个字节都不落盘。"""
    if not new:
        raise DataIntegrityError("新面板为空，拒绝写入（大概率是抓取全部失败）")
    if not old:
        log(f"      面板首次生成：{len(new)} 只 / {sum(len(v) for v in new.values())} 条")
        return

    if len(new) < len(old) * PANEL_MIN_CODES:
        raise DataIntegrityError(
            f"面板代码数从 {len(old)} 只塌到 {len(new)} 只（< {PANEL_MIN_CODES:.0%}）")

    old_n = sum(len(v) for v in old.values())
    new_n = sum(len(v) for v in new.values())
    if new_n < old_n:
        raise DataIntegrityError(f"面板记录数从 {old_n} 条降到 {new_n} 条，历史被截断")

    lost, changed = [], []
    for code, pane in old.items():
        np_ = new.get(code)
        if np_ is None:
            lost.append(code)
            continue
        for d, v in pane.items():
            if d not in np_:
                lost.append(f"{code}@{d}")
            elif abs(float(np_[d]) - float(v)) > 1e-6:
                changed.append(f"{code}@{d}")
        if len(lost) > 50 and len(changed) > 50:
            break
    if lost or changed:
        raise DataIntegrityError(
            f"历史数据被改写：缺失 {len(lost)} 处（如 {lost[:3]}）、"
            f"数值变化 {len(changed)} 处（如 {changed[:3]}）")

    old_last = max((max(v) for v in old.values() if v), default=None)
    if old_last:
        cum_old = panel_cumulative(old, navpan, old_last)
        cum_new = panel_cumulative(new, navpan, old_last)
        drift = abs(cum_new - cum_old) / max(abs(cum_old), 1.0)
        if drift > PANEL_MAX_DRIFT:
            raise DataIntegrityError(
                f"累计净申购校验未通过：截至 {old_last}，旧版 {cum_old:,.0f} 亿、"
                f"新版 {cum_new:,.0f} 亿，偏差 {drift:.1%} > {PANEL_MAX_DRIFT:.0%}")
        log(f"      累计净申购（至 {old_last}）：{cum_old:,.0f} 亿 → {cum_new:,.0f} 亿，"
            f"偏差 {drift:.2%}")


def write_panel(panel: dict) -> None:
    atomic_write_text(PANEL_FILE, json.dumps(panel, ensure_ascii=False, separators=(",", ":")))


# ---------------------------------------------------------------- payload 校验
def load_prev_payload() -> dict:
    if not OUT_JSON.exists():
        return {}
    try:
        return json.loads(OUT_JSON.read_text("utf-8"))
    except Exception:  # noqa: BLE001
        return {}


def series_cum_at(payload: dict, day: str):
    s = payload.get("series") or {}
    days = s.get("dates") or []
    if day not in days:
        return None
    i = days.index(day)
    try:
        return float(s["inst"][i]) + float(s["retail"][i])
    except Exception:  # noqa: BLE001
        return None


def validate_payload(prev: dict, payload: dict) -> None:
    """覆盖 etf_data.js/json 前的比对，防止残缺数据发布到页面。"""
    if not payload.get("groups"):
        raise DataIntegrityError("新版 payload 没有任何分组数据")
    scale = float((payload.get("total") or {}).get("scale") or 0)
    if scale <= 0:
        raise DataIntegrityError(f"样本合计规模异常：{scale}")
    new_n = int((payload.get("meta") or {}).get("etfCount") or 0)
    if not prev:
        return
    old_n = int((prev.get("meta") or {}).get("etfCount") or 0)
    if old_n and new_n < old_n * PAYLOAD_MIN_KEEP:
        raise DataIntegrityError(
            f"样本 ETF 由上版 {old_n} 只降到 {new_n} 只（< {PAYLOAD_MIN_KEEP:.0%}）")
    prev_days = (prev.get("series") or {}).get("dates") or []
    if not prev_days:
        return
    last_prev = prev_days[-1]
    old_cum = series_cum_at(prev, last_prev)
    new_cum = series_cum_at(payload, last_prev)
    if old_cum is None or new_cum is None:
        log(f"      ! 上版曲线终点 {last_prev} 不在新版区间内，跳过累计偏差校验")
        return
    drift = abs(new_cum - old_cum) / max(abs(old_cum), 1.0)
    if drift > PANEL_MAX_DRIFT:
        raise DataIntegrityError(
            f"累计净申购校验未通过：截至 {last_prev}，上版 {old_cum:,.0f} 亿、"
            f"新版 {new_cum:,.0f} 亿，偏差 {drift:.1%} > {PANEL_MAX_DRIFT:.0%}")
    log(f"      累计净申购（截至 {last_prev}）：上版 {old_cum:,.0f} 亿 → 新版 {new_cum:,.0f} 亿")


# ---------------------------------------------------------------- 主流程
def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--full", action="store_true")
    ap.add_argument("--weekly", action="store_true")
    ap.add_argument("--offline", action="store_true")
    ap.add_argument("--verify", action="store_true", help="只读自检：面板与页面数据是否完整")
    ap.add_argument("--limit-groups", default="")
    ap.add_argument("--start", default=HISTORY_START)
    args = ap.parse_args()
    if args.verify:
        log("[verify] 数据自检 ...")
        verify()
        return
    if not (args.full or args.weekly or args.offline):
        args.weekly = True

    t0 = time.time()
    meta = load_meta()
    today = date.today()
    start_day = args.start

    # 历史面板（可能不存在）：提前加载，用于最新日解析 / 名单回退 / 增量跳过
    panel = load_panel()

    # 每周增量：若已有历史面板，只抓最近 60 天（其余从面板合并）
    fetch_start = start_day
    if args.weekly and panel:
        try:
            earliest = min(min(v) for v in panel.values() if v)
        except ValueError:
            earliest = start_day
        if earliest <= "2025-11-05":
            fetch_start = max(start_day, (today - timedelta(days=60)).isoformat())

    # ---- 交易日历（510300 的净值日期；始终取全窗口，窗口计算依赖它）
    log("[1/6] 建立交易日历 ...")
    base = pingzhong("510300")
    trade_days = sorted(d for d in base.get("nav", {}) if d >= start_day)[-400:]
    if not trade_days:
        raise DataIntegrityError("无法获取交易日历（510300 净值）")
    log(f"      {trade_days[0]} ~ {trade_days[-1]} 共 {len(trade_days)} 个交易日"
        + (f"（本次只需抓 {fetch_start} 之后）" if fetch_start != start_day else ""))

    # ---- 最新可用交易日 + 上交所快照（严格模式：拿不到就中止，绝不写残缺数据）
    log("[2/6] 拉取交易所份额快照 ...")
    if args.offline:
        latest = max((max(v) for v in panel.values() if v), default=trade_days[-1])
        sse_latest: dict = {}
        szse_latest_rows: list = []
    else:
        latest, sse_latest = resolve_latest(trade_days, panel)
        szse_latest_rows = szse_chunk(latest, latest)
        if not szse_latest_rows:
            log("      ! 深交所快照为空（可能限流），深市名单改用面板回退")
    log(f"      最新交易日 {latest}：上交所 {len(sse_latest)} 只 / 深交所 {len(szse_latest_rows)} 条")

    # 名单 = 面板已有代码 ∪ 上交所快照 ∪ 深交所快照
    # （关键：快照残缺时不让整个样本凭空消失，这正是上一次 -13000 → -3054 的成因）
    all_names: dict = {}
    for c in panel:
        nm = (meta.get(c) or {}).get("full") or (meta.get(c) or {}).get("name")
        if nm:
            all_names[c] = nm
    all_names.update({c: v["name"] for c, v in sse_latest.items()})
    sz_snap: dict = {}
    for r in szse_latest_rows:
        code = (r.get("fund_code") or "").strip()
        v = num(r.get("current_size"))
        if code:
            all_names.setdefault(code, (r.get("security_short_name") or "").strip())
            if v:
                sz_snap[code] = v

    fund_names = load_fund_names(not args.offline)

    cand = [c for c, n in all_names.items()
            if any(k in n for k in CAND_KW) or any(k in (fund_names.get(c) or "") for k in CAND_KW)]

    # ---- 跟踪标的 -> 分组
    log(f"[3/6] 解析跟踪标的（候选 {len(cand)} 只） ...")
    todo = [c for c in cand if "track" not in (meta.get(c) or {})]
    if todo and not args.offline:
        with ThreadPoolExecutor(max_workers=6) as ex:
            for code, tr in zip(todo, ex.map(jbgk_track, todo)):
                meta.setdefault(code, {})
                meta[code]["track"] = tr
                meta[code]["name"] = all_names.get(code, meta[code].get("name", ""))
                meta[code]["full"] = fund_names.get(code, "")
                time.sleep(0.02)
        save_meta(meta)

    grouped: dict = {g["key"]: [] for g in GROUPS}
    for code in cand:
        info = meta.get(code) or {}
        key = classify(code, all_names.get(code, "") or info.get("name", ""),
                       fund_names.get(code) or info.get("full", ""),
                       info.get("track", "") or "")
        if key:
            grouped[key].append(code)
            meta.setdefault(code, {})["group"] = key
    save_meta(meta)
    for g in GROUPS:
        log(f"      {g['name']:<6} {len(grouped[g['key']]):>3} 只")

    if args.limit_groups:
        keep = set(args.limit_groups.split(","))
        grouped = {k: v for k, v in grouped.items() if k in keep}
    universe = sorted({c for v in grouped.values() for c in v})

    # ---- 净值 & 持有人结构
    log(f"[4/6] 拉取净值与持有人结构（{len(universe)} 只） ...")
    if not args.offline:
        with ThreadPoolExecutor(max_workers=6) as ex:
            list(ex.map(pingzhong, universe))
    panels = load_panels(universe)
    navpan = panels[0]

    def est_scale(code: str) -> float:
        # 快照缺失时回退到面板最近一日，避免因快照残缺把样本误删
        if code in sse_latest:
            wan, day = sse_latest[code]["shares_wan"], latest
        elif code in sz_snap:
            wan, day = sz_snap[code], latest
        else:
            pane = panel.get(code) or {}
            if not pane:
                return 0.0
            day = max(pane)
            wan = pane[day]
        nv = nav_on(navpan, code, day)
        return wan / 1e4 * (nv or 0)

    kept_codes = [c for c in universe if est_scale(c) >= MIN_SCALE_YI * 0.9]
    log(f"      规模初筛后 {len(kept_codes)} 只（原 {len(universe)} 只）")

    # ---- 份额历史
    log("[5/6] 拉取份额历史 ...")
    shares: dict = {}
    if not args.offline:
        sh_codes = {c for c in kept_codes if c.startswith("5")}

        def day_covered(d: str) -> bool:
            """该交易日是否已在面板里（沪市样本 90% 以上有值）→ 无需重复抓取。"""
            if not sh_codes:
                return False
            have = sum(1 for c in sh_codes if d in (panel.get(c) or {}))
            return have >= len(sh_codes) * 0.9

        fetch_days = [d for d in trade_days if d >= fetch_start]
        todo_days = [d for d in fetch_days if not day_covered(d)]
        log(f"      上交所：需覆盖 {len(fetch_days)} 个交易日，面板已有 "
            f"{len(fetch_days) - len(todo_days)} 个，本次抓取 {len(todo_days)} 个")
        # 回溯跨度小（周更）时才用“相对上一日 85%”的截断校验；补历史时各年条数差异大
        recent = (date.fromisoformat(latest) - date.fromisoformat(fetch_start)).days <= 120
        ref = len(sse_latest) if (recent and sse_latest) else None
        if todo_days:
            with ThreadPoolExecutor(max_workers=4) as ex:
                # 失败会在这里抛出 DataIntegrityError，整个进程中止
                list(ex.map(lambda d: sse_day(d, strict=True, ref_count=ref), todo_days))
        for d in todo_days:
            for c, v in sse_day(d).items():     # 刚写好的缓存
                if c in sh_codes:
                    shares.setdefault(c, {})[d] = v["shares_wan"]

        sz_codes = [c for c in kept_codes if not c.startswith("5")]
        chunks = []
        cur = date.fromisoformat(fetch_start)
        while cur <= today:
            nxt = cur + timedelta(days=115)   # ~4 个月，规避深交所单次区间上限
            chunks.append((cur.isoformat(), min(nxt, today).isoformat()))
            cur = nxt + timedelta(days=1)
        log(f"      深市 {len(sz_codes)} 只 × {len(chunks)} 个区间")
        jobs = [(code, s, e) for code in sz_codes for s, e in chunks]
        with ThreadPoolExecutor(max_workers=1) as ex:
            results = list(ex.map(lambda j: (j[0], szse_chunk(j[1], j[2], j[0])), jobs))
        for code, data in results:
            for r in data:
                d = (r.get("size_date") or "").strip()
                v = num(r.get("current_size"))
                if d and v:
                    shares.setdefault(code, {})[d] = v

        # 深交所偶发按 IP 限流，末尾个别代码会取不到；冷却后单独补抓
        def coverage_ok(code: str) -> bool:
            return len([d for d in (shares.get(code) or {}) if d <= latest]) >= 20

        missing = [c for c in sz_codes if not coverage_ok(c)]
        if missing:
            log(f"      补抓 {len(missing)} 只（等待 45s 冷却） ...")
            for _ in range(2):
                time.sleep(45)
                left = []
                for code in missing:
                    for s, e in chunks:
                        for r in szse_chunk(s, e, code, use_cache=False):
                            d = (r.get("size_date") or "").strip()
                            v = num(r.get("current_size"))
                            if d and v:
                                shares.setdefault(code, {})[d] = v
                    if not coverage_ok(code):
                        left.append(code)
                missing = left
                log(f"        剩余 {len(missing)} 只")
                if not missing:
                    break
    else:
        for f in (CACHE / "sse").glob("*.json"):
            try:
                data = json.loads(f.read_text("utf-8"))
            except Exception:  # noqa: BLE001
                continue
            for c, v in data.items():
                shares.setdefault(c, {})[f.stem] = v["shares_wan"]
        for f in (CACHE / "szse").glob("*.json"):
            if f.name.endswith("_all.json"):
                continue          # 单日全市场快照，不足以构成序列
            try:
                rows = json.loads(f.read_text("utf-8"))
            except Exception:  # noqa: BLE001
                continue
            for r in rows:
                d = (r.get("size_date") or "").strip()
                c = (r.get("fund_code") or "").strip()
                v = num(r.get("current_size"))
                if d and c and v:
                    shares.setdefault(c, {})[d] = v

    # ---- 并入历史面板（历史只增不改）→ 校验 → 原子写入
    new_panel = merge_panel(panel, shares)
    # 只保留本次样本相关代码，避免面板文件膨胀（旧面板里的代码一定保留）
    new_panel = {c: v for c, v in new_panel.items() if c in kept_codes or c in panel}
    validate_panel(panel, new_panel, navpan)
    if not args.offline:
        write_panel(new_panel)
        log(f"      份额面板写入：{len(new_panel)} 只 / "
            f"{sum(len(v) for v in new_panel.values())} 条记录")
    else:
        log(f"      离线模式，面板未写入：{len(new_panel)} 只 / "
            f"{sum(len(v) for v in new_panel.values())} 条记录")
    shares = new_panel

    # ---- 汇总输出（先校验再原子覆盖）
    log("[6/6] 计算净申购并输出 ...")
    payload = build_payload(meta, grouped, shares, trade_days, latest,
                            fund_names, panels)
    validate_payload(load_prev_payload(), payload)
    OUT_JSON.parent.mkdir(parents=True, exist_ok=True)
    atomic_write_text(OUT_JSON, json.dumps(payload, ensure_ascii=False, indent=1))
    atomic_write_text(OUT_JS, "window.ETF_DATA = " + json.dumps(
        payload, ensure_ascii=False, separators=(",", ":")) + ";\n")
    log(f"      -> {OUT_JS.name} ({time.time() - t0:.0f}s)")
    log(f"      样本 {payload['meta']['etfCount']} 只，合计规模 "
        f"{payload['total']['scale']:.0f} 亿，最新交易日 {payload['meta']['tradeDate']}")


# ---------------------------------------------------------------- payload
def build_payload(meta: dict, grouped: dict, shares: dict, trade_days: list,
                  latest: str, fund_names: dict = None, panels: tuple = None) -> dict:
    fund_names = fund_names or {}
    if panels is None:
        panels = load_panels(sorted({c for v in grouped.values() for c in v}))
    navpan, holders = panels

    def nav_at(code: str, day: str):
        return nav_on(navpan, code, day)

    # --- 样本：最新规模 >= 门槛（且历史数据足够，避免只有单日快照的 ETF 混入）
    rows = []
    skipped = []
    for g in GROUPS:
        for code in grouped.get(g["key"], []):
            pane = shares.get(code) or {}
            dts = sorted(d for d in pane if d <= latest)
            if len(dts) < 20:
                if dts:
                    skipped.append(code)
                continue
            last_d = dts[-1]
            sh = pane[last_d] / 1e4                      # 亿份
            nv = nav_at(code, last_d)
            if not nv:
                continue
            scale = sh * nv
            if scale < MIN_SCALE_YI:
                continue
            rows.append({
                "code": code, "group": g["key"],
                "name": (fund_names.get(code) or meta.get(code, {}).get("full")
                         or meta.get(code, {}).get("name") or ""),
                "scale": scale, "shares": sh, "nav": nv, "lastDate": last_d,
                "track": meta.get(code, {}).get("track", ""),
            })
    if not rows:
        raise SystemExit("样本为空，请检查数据抓取")

    # --- 统计区间
    idx_last = trade_days.index(latest) if latest in trade_days else len(trade_days) - 1
    dt_latest = date.fromisoformat(latest)

    def first_on_or_after(d: str) -> str:
        return next((t for t in trade_days if t >= d), trade_days[-1])

    def prev_trade(d: str) -> str:
        cands = [t for t in trade_days if t < d]
        return cands[-1] if cands else trade_days[0]

    monday = dt_latest - timedelta(days=dt_latest.weekday())
    w0_first = first_on_or_after(monday.isoformat())
    w1_end = prev_trade(monday.isoformat())
    w1_first = first_on_or_after((monday - timedelta(days=7)).isoformat())
    d20_first = trade_days[max(0, idx_last - 19)]
    m3_first = first_on_or_after((dt_latest - timedelta(days=91)).isoformat())
    ytd_first = first_on_or_after(f"{dt_latest.year}-01-01")

    windows = {
        "w0": {"label": "本周", "start": w0_first, "end": latest},
        "w1": {"label": "上周", "start": w1_first, "end": w1_end},
        "d20": {"label": "近20个交易日", "start": d20_first, "end": latest},
        "m3": {"label": "近三个月", "start": m3_first, "end": latest},
        "ytd": {"label": "今年以来", "start": ytd_first, "end": latest},
    }

    # --- 每日净申购（亿元）= Δ份额 × 当日净值
    def daily_flows(code: str) -> dict:
        pane = shares.get(code) or {}
        dts = sorted(pane)
        out = {}
        for i in range(1, len(dts)):
            d, p = dts[i], dts[i - 1]
            if d < HISTORY_START:
                continue
            nv = nav_at(code, d) or nav_at(code, p)
            if not nv:
                continue
            out[d] = (pane[d] - pane[p]) / 1e4 * nv
        return out

    flow_cache = {r["code"]: daily_flows(r["code"]) for r in rows}

    def sum_flow(code: str, start: str, end: str) -> float:
        return sum(v for d, v in flow_cache[code].items() if start <= d <= end)

    def weights(code: str):
        h = holders.get(code) or {}
        pct = h.get("inst")
        if pct is None:
            return 0.5, 0.5
        if pct >= INST_HIGH:
            return 1.0, 0.0
        if pct < INST_LOW:
            return 0.0, 1.0
        return 0.5, 0.5

    inst_w = {r["code"]: weights(r["code"])[0] for r in rows}
    ret_w = {r["code"]: weights(r["code"])[1] for r in rows}

    # --- 分组汇总
    groups_out = []
    for g in GROUPS:
        sub = [r for r in rows if r["group"] == g["key"]]
        if not sub:
            continue
        flows = {k: sum(sum_flow(r["code"], w["start"], w["end"]) for r in sub)
                 for k, w in windows.items()}
        tot_scale = sum(r["scale"] for r in sub)
        groups_out.append({
            "key": g["key"], "name": g["name"], "order": g["order"],
            "scale": round(tot_scale, 1),
            "count": len(sub),
            "flows": {k: round(v, 1) for k, v in flows.items()},
            "instShare": round(sum(r["scale"] * inst_w[r["code"]] for r in sub)
                               / tot_scale * 100, 1),
        })

    total = {
        "scale": round(sum(r["scale"] for r in rows), 1),
        "count": len(rows),
        "flows": {k: round(sum(sum_flow(r["code"], w["start"], w["end"]) for r in rows), 1)
                  for k, w in windows.items()},
    }

    # --- 机构 / 个人累计序列
    chart_days = [t for t in trade_days if t >= CHART_START and t <= latest]
    inst_cum, ret_cum = [], []
    run_i = run_r = 0.0
    for d in chart_days:
        for r in rows:
            f = flow_cache[r["code"]].get(d, 0.0)
            if f:
                run_i += f * inst_w[r["code"]]
                run_r += f * ret_w[r["code"]]
        inst_cum.append(round(run_i, 1))
        ret_cum.append(round(run_r, 1))

    # --- 机构/个人拆分：近一月 / 近三月 / 近一年（自然日回看，取之后首个交易日）
    lm_first = first_on_or_after((dt_latest - timedelta(days=30)).isoformat())
    m3i_first = first_on_or_after((dt_latest - timedelta(days=91)).isoformat())
    y1_first = first_on_or_after((dt_latest - timedelta(days=365)).isoformat())

    def inst_split(codes: list, start: str, end: str):
        return (sum(sum_flow(c, start, end) * inst_w[c] for c in codes),
                sum(sum_flow(c, start, end) * ret_w[c] for c in codes))

    all_codes = [r["code"] for r in rows]
    lm_inst, lm_ret = inst_split(all_codes, lm_first, latest)
    m3i_inst, m3i_ret = inst_split(all_codes, m3i_first, latest)
    y1_inst, y1_ret = inst_split(all_codes, y1_first, latest)

    # --- 分组机构/个人拆分
    inst_table = []
    for g in groups_out:
        sub = [r for r in rows if r["group"] == g["key"]]
        sub_codes = [r["code"] for r in sub]
        ii, rr = inst_split(sub_codes, lm_first, latest)
        i3, r3 = inst_split(sub_codes, m3i_first, latest)
        i1, r1 = inst_split(sub_codes, y1_first, latest)
        ti = tr = 0.0
        for r in sub:
            wi, wr = inst_w[r["code"]], ret_w[r["code"]]
            for d, v in flow_cache[r["code"]].items():
                if d >= CHART_START:
                    ti += v * wi
                    tr += v * wr
        inst_table.append({
            "name": g["name"],
            "instMonthly": round(ii, 1), "retailMonthly": round(rr, 1),
            "inst3M": round(i3, 1), "retail3M": round(r3, 1),
            "inst1Y": round(i1, 1), "retail1Y": round(r1, 1),
            "instTotal": round(ti, 1), "retailTotal": round(tr, 1),
            "instShare": g["instShare"],
        })

    # --- ETF 明细
    etfs_out = []
    for r in sorted(rows, key=lambda x: -x["scale"]):
        h = holders.get(r["code"]) or {}
        pct = h.get("inst")
        tag = ("机构" if (pct is not None and pct >= INST_HIGH)
               else "个人" if (pct is not None and pct < INST_LOW) else "对半")
        etfs_out.append({
            "code": r["code"], "name": r["name"], "group": r["group"],
            "track": r["track"], "scale": round(r["scale"], 2),
            "shares": round(r["shares"], 2), "nav": round(r["nav"], 4),
            "instPct": None if pct is None else round(pct, 2),
            "holderPeriod": h.get("period"), "tag": tag,
            "flows": {k: round(sum_flow(r["code"], w["start"], w["end"]), 1)
                      for k, w in windows.items()},
        })

    return {
        "meta": {
            "tradeDate": latest,
            "updatedAt": datetime.now().astimezone().strftime("%Y-%m-%d %H:%M"),
            "minScale": MIN_SCALE_YI,
            "instHigh": INST_HIGH,
            "instLow": INST_LOW,
            "etfCount": len(rows),
            "chartStart": chart_days[0] if chart_days else CHART_START,
            "source": "上交所/深交所 ETF 份额 · 天天基金净值与持有人结构",
        },
        "windows": windows,
        "groups": groups_out,
        "total": total,
        "series": {"dates": chart_days, "inst": inst_cum, "retail": ret_cum},
        "nearMonth": {"start": lm_first, "end": latest,
                      "inst": round(lm_inst, 1), "retail": round(lm_ret, 1)},
        "near3M": {"start": m3i_first, "end": latest,
                   "inst": round(m3i_inst, 1), "retail": round(m3i_ret, 1)},
        "near1Y": {"start": y1_first, "end": latest,
                   "inst": round(y1_inst, 1), "retail": round(y1_ret, 1)},
        "instTable": inst_table,
        "etfs": etfs_out,
        "skipped": skipped,
    }


# ---------------------------------------------------------------- 自检（--verify）
def verify() -> None:
    """只读体检：面板与页面数据是否完整、互相自洽。不联网，不改文件。"""
    problems: list = []
    warnings: list = []

    # ---- 1. 份额面板
    panel: dict = {}
    if not PANEL_FILE.exists():
        problems.append(f"{PANEL_FILE.name} 不存在")
    else:
        try:
            panel = json.loads(PANEL_FILE.read_text("utf-8"))
        except Exception as exc:  # noqa: BLE001
            problems.append(f"{PANEL_FILE.name} 解析失败：{exc}")
    if panel:
        codes = len(panel)
        records = sum(len(v) for v in panel.values())
        sh = sum(1 for c in panel if c.startswith("5"))
        sz = codes - sh
        last_day = max((max(v) for v in panel.values() if v), default="")
        empty = [c for c, v in panel.items() if not v]
        log(f"      面板：{codes} 只（沪 {sh} / 深 {sz}）/ {records} 条 / 最新 {last_day}")
        if codes < 50:
            problems.append(f"面板代码数过少：{codes} 只（正常应 > 100）")
        if records < 5000:
            problems.append(f"面板记录数过少：{records} 条（正常应 > 30000）")
        if sh < 40:
            problems.append(f"沪市代码过少：{sh} 只（正常应 > 70，疑似上交所数据丢失）")
        if empty:
            problems.append(f"{len(empty)} 只 ETF 的历史为空：{empty[:5]}")
        if last_day:
            age = (date.today() - date.fromisoformat(last_day)).days
            if age > 21:
                warnings.append(f"面板最新日期 {last_day} 已 {age} 天未更新")

    # ---- 2. 页面数据 JSON
    payload = load_prev_payload()
    if not payload:
        problems.append(f"{OUT_JSON.name} 不存在或无法解析")
    else:
        meta = payload.get("meta") or {}
        total = payload.get("total") or {}
        groups = payload.get("groups") or []
        etfs = payload.get("etfs") or []
        series = payload.get("series") or {}
        days = series.get("dates") or []
        inst = series.get("inst") or []
        ret = series.get("retail") or []
        log(f"      payload：{meta.get('tradeDate')} / {meta.get('etfCount')} 只 / "
            f"合计 {total.get('scale')} 亿 / 分组 {len(groups)} / 曲线 {len(days)} 点")
        if not groups:
            problems.append("payload 没有任何分组")
        if int(meta.get("etfCount") or 0) < 80:
            problems.append(f"样本 ETF 过少：{meta.get('etfCount')} 只（正常 > 100）")
        if not (5000 <= float(total.get("scale") or 0) <= 100000):
            problems.append(f"样本合计规模异常：{total.get('scale')} 亿")
        if len(days) < 100:
            problems.append(f"累计曲线点过少：{len(days)}")
        if not (len(days) == len(inst) == len(ret)):
            problems.append(f"曲线长度不一致：dates {len(days)} / inst {len(inst)} / retail {len(ret)}")
        if days != sorted(days):
            problems.append("曲线日期不是升序")
        if days and panel:
            last_panel = max((max(v) for v in panel.values() if v), default="")
            if last_panel and abs((date.fromisoformat(last_panel)
                                   - date.fromisoformat(days[-1])).days) > 10:
                problems.append(f"面板最新 {last_panel} 与页面最新 {days[-1]} 相差过大")
        if etfs and len(etfs) != int(meta.get("etfCount") or 0):
            warnings.append(f"etfCount({meta.get('etfCount')}) 与明细条数({len(etfs)}) 不一致")
        if days:
            age = (date.today() - date.fromisoformat(days[-1])).days
            if age > 14:
                warnings.append(f"页面数据 {days[-1]} 已 {age} 天未更新")

    # ---- 3. 页面数据 JS
    if not OUT_JS.exists():
        problems.append(f"{OUT_JS.name} 不存在")
    else:
        txt = OUT_JS.read_text("utf-8", "ignore")
        if "window.ETF_DATA" not in txt:
            problems.append(f"{OUT_JS.name} 缺少 window.ETF_DATA")
        if len(txt) < 10000:
            problems.append(f"{OUT_JS.name} 体积异常小：{len(txt)} 字节")

    for w in warnings:
        log(f"      ! 警告：{w}")
    if problems:
        log("")
        log("自检未通过：")
        for p in problems:
            log(f"  ✗ {p}")
        raise DataIntegrityError(f"--verify 发现 {len(problems)} 项问题")
    log("      自检通过：面板与页面数据结构完整、彼此自洽")


# ---------------------------------------------------------------- 入口
if __name__ == "__main__":
    try:
        main()
    except DataIntegrityError as exc:
        log("")
        log("=" * 64)
        log(f"[数据完整性检查未通过] {exc}")
        log("已中止：data/ 下的文件未被修改，本次 Action 应标记为失败。")
        log("=" * 64)
        sys.exit(1)
