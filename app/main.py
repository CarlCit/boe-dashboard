from __future__ import annotations

import asyncio
import base64
import calendar
import copy
import json
import logging
import os
import random
import re
import sqlite3
import time
from collections import deque
from contextlib import asynccontextmanager
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import httpx
import yaml
from fastapi import FastAPI, HTTPException, Query, Request, Response
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.responses import FileResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("httpcore").setLevel(logging.WARNING)
logger = logging.getLogger("boe-dashboard")

TZ_CN = timezone(timedelta(hours=8))
BASE_DIR = Path(__file__).resolve().parent
STATIC_DIR = BASE_DIR / "static"
CONFIG_PATH = Path(os.getenv("CONFIG_PATH", str(BASE_DIR.parent / "config.yaml")))


def _resolve_data_dir() -> tuple[Path, bool]:
    """解析持久化数据目录：优先 DATA_DIR 环境变量或已挂载的 /data，不可用时无缝回退 /tmp"""
    env_dir = os.getenv("DATA_DIR", "").strip()
    candidates: list[tuple[Path, bool]] = []
    if env_dir:
        p_env = Path(env_dir)
        candidates.append((p_env, not str(p_env).startswith("/tmp")))
    p_data = Path("/data")
    if p_data.is_dir():
        candidates.append((p_data, True))
    candidates.append((Path("/tmp/boe_dashboard_data"), False))

    for d, is_persisted in candidates:
        try:
            d.mkdir(parents=True, exist_ok=True)
            probe = d / ".rw_check"
            probe.write_text("ok", encoding="utf-8")
            probe.unlink(missing_ok=True)
            return d, is_persisted
        except Exception:
            continue
    return Path("/tmp"), False


DATA_DIR, DATA_DIR_PERSISTED = _resolve_data_dir()
HISTORY_DB_PATH = DATA_DIR / "monitor_history.db"


def _init_history_db() -> None:
    """初始化轻量 SQLite 监控历史库（持久化 35 天国内+海外采样点）"""
    try:
        HISTORY_DB_PATH.parent.mkdir(parents=True, exist_ok=True)
        with sqlite3.connect(HISTORY_DB_PATH, timeout=5.0) as conn:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA synchronous=NORMAL")
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS probe_samples (
                    monitor_key TEXT NOT NULL,
                    source TEXT NOT NULL,
                    ts INTEGER NOT NULL,
                    up INTEGER NOT NULL,
                    ms INTEGER NOT NULL,
                    code TEXT NOT NULL DEFAULT '',
                    PRIMARY KEY (monitor_key, source, ts)
                )
                """
            )
            conn.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_probe_key_src_ts
                    ON probe_samples (monitor_key, source, ts)
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS plug_energy_daily (
                    entity TEXT NOT NULL,
                    day TEXT NOT NULL,
                    kwh REAL NOT NULL DEFAULT 0.0,
                    source TEXT NOT NULL DEFAULT 'live',
                    updated_at INTEGER NOT NULL DEFAULT 0,
                    PRIMARY KEY (entity, day)
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS plug_energy_meta (
                    entity TEXT PRIMARY KEY,
                    last_reading REAL,
                    backfill_source TEXT NOT NULL DEFAULT ''
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS home_monthly_bills (
                    ym TEXT PRIMARY KEY,
                    kwh REAL NOT NULL,
                    cost REAL,
                    source TEXT NOT NULL DEFAULT 'state_grid',
                    updated_at INTEGER NOT NULL DEFAULT 0
                )
                """
            )
    except Exception as exc:
        logger.warning("初始化监控历史库失败: %s: %s", type(exc).__name__, exc)


def _normalize_ym_str(raw: Any) -> str | None:
    """将各种国网月份格式（2026-11 / 202611 / 2026/11 / 2026年11月 / 2026-11-01）统一转为 YYYY-MM"""
    if raw is None:
        return None
    s = str(raw).strip()
    if not s:
        return None
    m_cn = re.search(r"(20\d{2})\s*年\s*(\d{1,2})\s*月", s)
    if m_cn:
        y, mo = int(m_cn.group(1)), int(m_cn.group(2))
        if 1 <= mo <= 12:
            return f"{y:04d}-{mo:02d}"
    m_sep = re.match(r"^(20\d{2})[-/.](\d{1,2})(?:[-/.]\d{1,2})?", s)
    if m_sep:
        y, mo = int(m_sep.group(1)), int(m_sep.group(2))
        if 1 <= mo <= 12:
            return f"{y:04d}-{mo:02d}"
    m_compact = re.match(r"^(20\d{2})(\d{2})(?:\d{2})?$", s)
    if m_compact:
        y, mo = int(m_compact.group(1)), int(m_compact.group(2))
        if 1 <= mo <= 12:
            return f"{y:04d}-{mo:02d}"
    return None


def _extract_state_grid_bills_from_attrs(
    st_obj: dict[str, Any] | None,
) -> dict[str, tuple[float, float | None]]:
    """从国网 HA 实体 attributes 中尽力提取历史月账单 {ym: (kwh, cost)}"""
    out: dict[str, tuple[float, float | None]] = {}
    if not isinstance(st_obj, dict):
        return out
    attrs = st_obj.get("attributes")
    if not isinstance(attrs, dict):
        return out

    list_keys = ("monthly_bill_history", "month_list", "monthly_bills", "bills", "history", "data", "months")
    ym_keys = ("month", "bill_month", "ym", "date", "month_date", "end_date", "label")
    kwh_keys = ("usage", "kwh", "ele_num", "pq", "value", "month_ele_num", "total_usage")
    cost_keys = ("charge", "cost", "fee", "amount", "money", "month_ele_cost", "total_charge")

    for lk in list_keys:
        raw_list = attrs.get(lk)
        if not isinstance(raw_list, list):
            continue
        for item in raw_list:
            if not isinstance(item, dict):
                continue
            ym: str | None = None
            for yk in ym_keys:
                ym = _normalize_ym_str(item.get(yk))
                if ym:
                    break
            if not ym:
                continue
            kwh_val: float | None = None
            for kk in kwh_keys:
                if item.get(kk) not in (None, "", "unavailable", "unknown"):
                    try:
                        v = float(item[kk])
                        if 0 <= v <= 100000:
                            kwh_val = round(v, 2)
                            break
                    except (TypeError, ValueError):
                        pass
            if kwh_val is None:
                continue
            cost_val: float | None = None
            for ck in cost_keys:
                if item.get(ck) not in (None, "", "unavailable", "unknown"):
                    try:
                        cv = float(item[ck])
                        if 0 <= cv <= 100000:
                            cost_val = round(cv, 2)
                            break
                    except (TypeError, ValueError):
                        pass
            prev = out.get(ym)
            if prev is None or (prev[1] is None and cost_val is not None):
                out[ym] = (kwh_val, cost_val)
    return out


def _record_state_grid_monthly_bills(bills: dict[str, tuple[float, float | None]]) -> None:
    if not bills:
        return
    now_i = int(time.time())
    rows = [(ym, round(float(kwh), 2), round(float(cost), 2) if cost is not None else None, now_i) for ym, (kwh, cost) in bills.items()]
    try:
        with sqlite3.connect(HISTORY_DB_PATH, timeout=5.0) as conn:
            conn.executemany(
                """
                INSERT INTO home_monthly_bills (ym, kwh, cost, source, updated_at)
                VALUES (?, ?, ?, 'state_grid', ?)
                ON CONFLICT(ym) DO UPDATE SET
                    kwh = excluded.kwh,
                    cost = COALESCE(excluded.cost, home_monthly_bills.cost),
                    updated_at = excluded.updated_at
                """,
                rows,
            )
    except Exception as exc:
        logger.warning("写入国网月账单失败: %s: %s", type(exc).__name__, exc)


def _load_home_monthly_bills() -> dict[str, tuple[float, float | None]]:
    out: dict[str, tuple[float, float | None]] = {}
    if not HISTORY_DB_PATH.is_file():
        return out
    try:
        with sqlite3.connect(HISTORY_DB_PATH, timeout=5.0) as conn:
            for r_ym, r_kwh, r_cost in conn.execute(
                "SELECT ym, kwh, cost FROM home_monthly_bills ORDER BY ym ASC"
            ).fetchall():
                out[str(r_ym)] = (
                    max(0.0, float(r_kwh or 0.0)),
                    round(float(r_cost), 2) if r_cost is not None else None,
                )
    except Exception as exc:
        logger.warning("读取国网月账单失败: %s: %s", type(exc).__name__, exc)
    return out


def _to_cn_dt(now_dt: datetime | None = None) -> datetime:
    cur_dt = now_dt if now_dt is not None else datetime.now(TZ_CN)
    if cur_dt.tzinfo is None:
        return cur_dt.replace(tzinfo=TZ_CN)
    return cur_dt.astimezone(TZ_CN)


def _record_plug_energy_reading(
    energy_entity: str,
    reading_kwh: float,
    now_dt: datetime | None = None,
) -> bool:
    """将插座硬件总读数按自然日增量归档至 SQLite 永久表 plug_energy_daily。

    返回 True 表示今日用电量有新增变动（调用方已失效摘要缓存）。
    """
    ent = str(energy_entity or "").strip()
    if not ent:
        return False
    try:
        val = float(reading_kwh)
    except (TypeError, ValueError):
        return False
    if val < 0:
        return False
    cur_dt = _to_cn_dt(now_dt)
    today_str = cur_dt.strftime("%Y-%m-%d")
    now_i = int(cur_dt.timestamp())
    rounded_val = round(val, 4)
    changed = False
    try:
        with sqlite3.connect(HISTORY_DB_PATH, timeout=5.0) as conn:
            row = conn.execute(
                "SELECT last_reading FROM plug_energy_meta WHERE entity = ?",
                (ent,),
            ).fetchone()
            if row is None or row[0] is None:
                # 首次记录：只建立基线，绝不把出厂总累计记作当日用电
                conn.execute(
                    """
                    INSERT INTO plug_energy_meta (entity, last_reading, backfill_source)
                    VALUES (?, ?, '')
                    ON CONFLICT(entity) DO UPDATE SET last_reading = excluded.last_reading
                    """,
                    (ent, rounded_val),
                )
                conn.execute(
                    """
                    INSERT OR IGNORE INTO plug_energy_daily (entity, day, kwh, source, updated_at)
                    VALUES (?, ?, 0.0, 'live', ?)
                    """,
                    (ent, today_str, now_i),
                )
                state.plug_energy_summary_cache.pop(ent, None)
                return False

            last_reading = float(row[0])
            if val >= last_reading:
                delta = val - last_reading
                if delta == 0:
                    conn.execute(
                        """
                        INSERT OR IGNORE INTO plug_energy_daily (entity, day, kwh, source, updated_at)
                        VALUES (?, ?, 0.0, 'live', ?)
                        """,
                        (ent, today_str, now_i),
                    )
                    return False
                if delta > 500.0:
                    logger.warning(
                        "插座电量读数异常大幅跳变已忽略: %s %.4f -> %.4f (delta=%.4f)",
                        ent,
                        last_reading,
                        val,
                        delta,
                    )
                    conn.execute(
                        "UPDATE plug_energy_meta SET last_reading = ? WHERE entity = ?",
                        (rounded_val, ent),
                    )
                    return False
                conn.execute(
                    """
                    INSERT INTO plug_energy_daily (entity, day, kwh, source, updated_at)
                    VALUES (?, ?, ?, 'live', ?)
                    ON CONFLICT(entity, day) DO UPDATE SET
                        kwh = ROUND(plug_energy_daily.kwh + excluded.kwh, 4),
                        source = 'live',
                        updated_at = excluded.updated_at
                    """,
                    (ent, today_str, round(delta, 4), now_i),
                )
                conn.execute(
                    "UPDATE plug_energy_meta SET last_reading = ? WHERE entity = ?",
                    (rounded_val, ent),
                )
                changed = True
            else:
                drop = last_reading - val
                if drop <= 0.5:
                    # Zigbee 偶发浮点/乱序微小回退：忽略且不降低基线
                    return False
                if val <= 2.0:
                    # 判定为插座硬件重置/重新配对清零
                    add_kwh = max(0.0, val)
                    conn.execute(
                        """
                        INSERT INTO plug_energy_daily (entity, day, kwh, source, updated_at)
                        VALUES (?, ?, ?, 'live', ?)
                        ON CONFLICT(entity, day) DO UPDATE SET
                            kwh = ROUND(plug_energy_daily.kwh + excluded.kwh, 4),
                            source = 'live',
                            updated_at = excluded.updated_at
                        """,
                        (ent, today_str, round(add_kwh, 4), now_i),
                    )
                    conn.execute(
                        "UPDATE plug_energy_meta SET last_reading = ? WHERE entity = ?",
                        (rounded_val, ent),
                    )
                    changed = add_kwh > 0
                else:
                    logger.warning(
                        "插座电量读数异常大幅回退已重置基线: %s %.4f -> %.4f",
                        ent,
                        last_reading,
                        val,
                    )
                    conn.execute(
                        "UPDATE plug_energy_meta SET last_reading = ? WHERE entity = ?",
                        (rounded_val, ent),
                    )
                    return False
    except Exception as exc:
        logger.warning("归档插座用电增量失败: %s: %s", type(exc).__name__, exc)
        return False

    if changed:
        state.plug_energy_summary_cache.pop(ent, None)
    return changed


def _hydrate_power_history() -> tuple[deque[tuple[int, int]], float]:
    """已移除本地 power_samples 双写表；启动后由 HA /api/history/period 自动预热近 1 小时内存曲线"""
    return deque(maxlen=420), 0.0


def _record_probe_samples(rows: list[tuple[str, str, int, int, int, str]]) -> None:
    if not rows:
        return
    try:
        with sqlite3.connect(HISTORY_DB_PATH, timeout=5.0) as conn:
            conn.executemany(
                """
                INSERT OR REPLACE INTO probe_samples (monitor_key, source, ts, up, ms, code)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                rows,
            )
    except Exception as exc:
        logger.warning("写入监控历史库失败: %s: %s", type(exc).__name__, exc)


def _prune_old_probe_samples(keep_days: int = 35) -> None:
    cutoff = int(time.time()) - keep_days * 86400
    try:
        with sqlite3.connect(HISTORY_DB_PATH, timeout=5.0) as conn:
            conn.execute("DELETE FROM probe_samples WHERE ts < ?", (cutoff,))
    except Exception:
        pass


def _hydrate_cn_probe_history() -> tuple[dict[str, deque[dict[str, Any]]], dict[str, float]]:
    """启动时从 SQLite 恢复最近 24 条国内直连采样点，避免重启后首页柱图清空"""
    hist_map: dict[str, deque[dict[str, Any]]] = {}
    last_ts_map: dict[str, float] = {}
    try:
        if not HISTORY_DB_PATH.is_file():
            return hist_map, last_ts_map
        with sqlite3.connect(HISTORY_DB_PATH, timeout=5.0) as conn:
            keys = [
                str(r[0])
                for r in conn.execute(
                    "SELECT DISTINCT monitor_key FROM probe_samples WHERE source = 'cn'"
                ).fetchall()
            ]
            for k in keys:
                pts = conn.execute(
                    """
                    SELECT ts, up, ms, code FROM probe_samples
                    WHERE monitor_key = ? AND source = 'cn'
                    ORDER BY ts DESC LIMIT 24
                    """,
                    (k,),
                ).fetchall()
                pts.reverse()
                q: deque[dict[str, Any]] = deque(maxlen=24)
                for ts_v, up_v, ms_v, code_v in pts:
                    q.append(
                        {
                            "ts": int(ts_v),
                            "ms": int(ms_v) if up_v else 0,
                            "up": bool(up_v),
                            "code": str(code_v or ""),
                        }
                    )
                if q:
                    hist_map[k] = q
                    last_ts_map[k] = float(q[-1]["ts"])
    except Exception as exc:
        logger.warning("恢复国内采样历史失败: %s: %s", type(exc).__name__, exc)
    return hist_map, last_ts_map

# WMO 天气代码转简洁中文
WMO_WEATHER_MAP = {
    0: "晴",
    1: "晴间多云",
    2: "多云",
    3: "阴",
    45: "有雾",
    48: "冻雾",
    51: "毛毛雨",
    53: "小雨",
    55: "中雨",
    61: "小雨",
    63: "中雨",
    65: "大雨",
    71: "小雪",
    73: "中雪",
    75: "大雪",
    80: "阵雨",
    81: "中阵雨",
    82: "强阵雨",
    95: "雷阵雨",
    96: "雷雨冰雹",
    99: "强雷阵雨",
}

# 标准中国农历年表（1900~2050，零外部依赖）
_LUNAR_INFO: tuple[int, ...] = (
    0x04BD8, 0x04AE0, 0x0A570, 0x054D5, 0x0D260, 0x0D950, 0x16554, 0x056A0, 0x09AD0, 0x055D2,
    0x04AE0, 0x0A5B6, 0x0A4D0, 0x0D250, 0x1D255, 0x0B540, 0x0D6A0, 0x0ADA2, 0x095B0, 0x14977,
    0x04970, 0x0A4B0, 0x0B4B5, 0x06A50, 0x06D40, 0x1AB54, 0x02B60, 0x09570, 0x052F2, 0x04970,
    0x06566, 0x0D4A0, 0x0EA50, 0x06E95, 0x05AD0, 0x02B60, 0x186E3, 0x092E0, 0x1C8D7, 0x0C950,
    0x0D4A0, 0x1D8A6, 0x0B550, 0x056A0, 0x1A5B4, 0x025D0, 0x092D0, 0x0D2B2, 0x0A950, 0x0B557,
    0x06CA0, 0x0B550, 0x15355, 0x04DA0, 0x0A5D0, 0x14573, 0x052D0, 0x0A9A8, 0x0E950, 0x06AA0,
    0x0AEA6, 0x0AB50, 0x04B60, 0x0AAE4, 0x0A570, 0x05260, 0x0F263, 0x0D950, 0x05B57, 0x056A0,
    0x096D0, 0x04DD5, 0x04AD0, 0x0A4D0, 0x0D4D4, 0x0D250, 0x0D558, 0x0B540, 0x0B5A0, 0x195A6,
    0x095B0, 0x049B0, 0x0A974, 0x0A4B0, 0x0B27A, 0x06A50, 0x06D40, 0x0AF46, 0x0AB60, 0x09570,
    0x04AF5, 0x04970, 0x064B0, 0x074A3, 0x0EA50, 0x06B58, 0x055C0, 0x0AB60, 0x096D5, 0x092E0,
    0x0C960, 0x0D954, 0x0D4A0, 0x0DA50, 0x07552, 0x056A0, 0x0ABB7, 0x025D0, 0x092D0, 0x0CAB5,
    0x0A950, 0x0B4A0, 0x0BAA4, 0x0AD50, 0x055D9, 0x04BA0, 0x0A5B0, 0x15176, 0x052B0, 0x0A930,
    0x07954, 0x06AA0, 0x0AD50, 0x05B52, 0x04B60, 0x0A6E6, 0x0A4E0, 0x0D260, 0x0EA65, 0x0D530,
    0x05AA0, 0x076A3, 0x096D0, 0x04AFB, 0x04AD0, 0x0A4D0, 0x1D0B6, 0x0D250, 0x0D520, 0x0DD45,
    0x0B5A0, 0x056D0, 0x055B2, 0x049B0, 0x0A577, 0x0A4B0, 0x0AA50, 0x1B255, 0x06D20, 0x0ADA0,
    0x14B63,
)
_LUNAR_MONTHS = ("", "正", "二", "三", "四", "五", "六", "七", "八", "九", "十", "冬", "腊")
_LUNAR_D1 = ("初", "十", "廿", "三")
_LUNAR_D2 = ("十", "一", "二", "三", "四", "五", "六", "七", "八", "九")


def _lunar_year_days(year: int) -> int:
    info = _LUNAR_INFO[year - 1900]
    days = 348
    for bit in range(15, 3, -1):
        if info & (1 << bit):
            days += 1
    if info & 0xF:
        days += 30 if (info & 0x10000) else 29
    return days


def solar_to_lunar(d: date) -> tuple[int, int, int, bool, str]:
    """公历转农历，返回 (农历年, 农历月, 农历日, 是否闰月, 中文串)"""
    if d < date(1900, 1, 31) or d > date(2050, 12, 31):
        return d.year, d.month, d.day, False, ""
    offset = (d - date(1900, 1, 31)).days
    y = 1900
    while y < 2050:
        ydays = _lunar_year_days(y)
        if offset < ydays:
            break
        offset -= ydays
        y += 1
    info = _LUNAR_INFO[y - 1900]
    leap = info & 0xF
    is_leap = False
    m = 1
    while m <= 12:
        if leap and m == leap + 1 and not is_leap:
            m -= 1
            is_leap = True
            mdays = 30 if (info & 0x10000) else 29
        else:
            mdays = 30 if (info & (0x10000 >> m)) else 29
        if offset < mdays:
            break
        offset -= mdays
        if is_leap and m == leap:
            is_leap = False
        m += 1
    day = offset + 1
    if day == 10:
        dstr = "初十"
    elif day == 20:
        dstr = "二十"
    elif day == 30:
        dstr = "三十"
    else:
        dstr = _LUNAR_D1[day // 10] + _LUNAR_D2[day % 10]
    prefix = "闰" if is_leap else ""
    return y, m, day, is_leap, f"{prefix}{_LUNAR_MONTHS[m]}月{dstr}"


def build_daily_note(now: datetime) -> dict[str, Any]:
    """仅返回前端顶栏与睡眠页使用的农历日期字符串"""
    _, _, _, _, lunar_str = solar_to_lunar(now.date())
    return {"lunar": lunar_str}


def build_tomorrow_tip(temp_min: int | None, temp_max: int | None, precip_prob: int | None) -> str:
    if precip_prob is not None and precip_prob >= 45:
        return "明日有雨，出门记得带伞"
    if temp_min is not None and temp_min <= 5:
        return "早晚气温较低，注意添衣保暖"
    if temp_max is not None and temp_max >= 31:
        return "明日偏热，注意防晒与补水"
    if temp_min is not None and temp_max is not None and (temp_max - temp_min) >= 12:
        return "昼夜温差较大，建议洋葱穿衣"
    return "天气温和宜人，安心好梦"


def load_config() -> dict[str, Any]:
    if not CONFIG_PATH.exists():
        logger.warning("配置文件不存在: %s，将以空配置启动", CONFIG_PATH)
        return {}
    try:
        with CONFIG_PATH.open("r", encoding="utf-8") as f:
            return yaml.safe_load(f) or {}
    except Exception as exc:
        logger.error("读取 config.yaml 失败: %s", exc)
        return {}


class DashboardState:
    def __init__(self) -> None:
        self.config: dict[str, Any] = load_config()
        self.http_client: httpx.AsyncClient | None = None
        self.started_at: float = time.time()
        self.updated_at: str = ""
        self.service_history: dict[str, deque[int]] = {}
        _init_history_db()
        hydrated_power, hydrated_power_ts = _hydrate_power_history()
        self.power_history: deque[tuple[int, int]] = hydrated_power
        self.power_hist_ts: float = hydrated_power_ts
        self.power_backfilled: bool = False
        self.plug_power_history: dict[str, deque[tuple[int, float]]] = {}
        self.plug_power_hist_ts: dict[str, float] = {}
        self.plug_zero_since: dict[str, float] = {}
        self.plug_stale_purged: dict[str, int] = {}
        self.plug_backfilled: set[tuple[str, str]] = set()
        self.ha_power_history_cache: dict[str, tuple[float, list[tuple[int, int]]]] = {}
        self.ha_plug_history_cache: dict[tuple[str, str], tuple[float, list[tuple[int, float]]]] = {}
        self.ha_power_stat_cache: dict[tuple[str, str], tuple[float, list[dict[str, Any]]]] = {}
        self.home_energy_daily_cache: tuple[float, dict[str, float]] = (0.0, {})
        self.plug_energy_backfilled: set[str] = set()
        self.plug_energy_backfill_retry_after: dict[str, float] = {}
        self.plug_energy_backfill_locks: dict[str, asyncio.Lock] = {}
        self.plug_energy_summary_cache: dict[str, tuple[float, dict[str, Any]]] = {}
        self.home_bills_sig: tuple[tuple[str, float, float | None], ...] = ()
        self.plug_energy_startup_task_started: bool = False
        self.climate_unavail_since: dict[str, float] = {}
        self.wan_rx_history: deque[float] = deque(maxlen=120)
        self.wan_tx_history: deque[float] = deque(maxlen=120)
        self.wan_ts_history: deque[str] = deque(maxlen=120)
        self.wan_hist_ts: float = 0.0
        self.wan_backfilled: bool = False
        self.ep_midnight_baseline: dict[str, float] = {}
        self.beszel_traffic_cache: dict[str, tuple[float, dict[str, Any]]] = {}
        self.beszel_monthly_cache: dict[str, tuple[float, dict[str, Any]]] = {}
        # 洗衣机 / 烘干机运行与完工提醒状态机
        self.washer_running: bool = False
        self.washer_done_ts: float = 0.0
        self.dryer_running: bool = False
        self.dryer_done_ts: float = 0.0
        self.laundry_done_seq: int = 0
        self.laundry_done_at: float = 0.0
        # 情境事件回差防抖状态
        self.hysteresis: dict[str, bool] = {}
        self.high_power_streak: int = 0
        self.beszel_token: str = ""
        self.beszel_token_ts: float = 0.0
        self.unifi_cookies: dict[str, str] = {}
        self.unifi_csrf: str = ""
        self.unifi_prefix: str = ""
        self.unifi_login_ts: float = 0.0
        self.unifi_last_error: str = ""
        self.wan_report_cache: dict[str, tuple[float, dict[str, Any]]] = {}
        self.immich_last_error: str = ""
        self.mihomo_prev_totals: tuple[float, float, float] | None = None
        hydrated_hist, hydrated_last = _hydrate_cn_probe_history()
        self.cn_probe_history: dict[str, deque[dict[str, Any]]] = hydrated_hist
        self.cn_probe_last_ts: dict[str, float] = hydrated_last
        self.service_logs: dict[str, list[dict[str, Any]]] = {}
        self.history_last_prune: float = 0.0
        self.nas_ha_metrics: dict[str, Any] = {}
        self.icloudpd_cache: tuple[float, dict[str, Any]] = (0.0, {})
        self.umami_stats_cache: tuple[float, dict[str, Any]] = (0.0, {})
        self.docker_probe_cache: dict[str, dict[str, Any]] = {}
        self.docker_inspect_cache: dict[str, tuple[str, dict[str, Any]]] = {}
        self.docker_unhealthy_streak: dict[str, int] = {}
        self.docker_probe_fail_streak: dict[str, int] = {}
        self.qweather_last_error: str = ""
        self.qweather_now_ts: float = 0.0
        self.qweather_daily_ts: float = 0.0
        self.qweather_hourly_ts: float = 0.0
        self.qweather_loc_key: str = ""
        self.qweather_error_until: float = 0.0
        self.qweather_rate_ts: deque[float] = deque(maxlen=32)
        self.qweather_month: str = ""
        self.qweather_month_count: int = 0
        self.qweather_circuit_open: bool = False
        self.openmeteo_last_ts: float = 0.0
        self.openmeteo_loc_key: str = ""
        self.cache: dict[str, Any] = {
            "weather": {
                "status": "pending",
                "source": "open-meteo",
                "city": "武汉",
                "temp": "--",
                "feels_like": "--",
                "condition": "加载中",
                "humidity": "--",
                "pm25": "--",
                "uv_index": None,
                "uv_label": "",
                "today_precip_prob": None,
                "wind_text": "",
                "wind_speed": "",
                "pressure": "",
                "visibility": "",
                "sunrise": "--:--",
                "sunset": "--:--",
                "today_min": "--",
                "today_max": "--",
                "forecast": [],
                "hourly_24h": [],
                "daily_7d": [],
                "tomorrow": {
                    "condition": "--",
                    "temp_min": "--",
                    "temp_max": "--",
                    "precip_prob": "--",
                    "tip": "祝你今夜好梦",
                },
            },
            "services": {"status": "pending", "down_count": 0, "items": []},
            "containers": {
                "status": "unconfigured",
                "total": 0,
                "running": 0,
                "down_count": 0,
                "items": [],
            },
            "home_assistant": {
                "status": "pending",
                "power_w": "--",
                "power_history": [],
                "voltage_v": "",
                "current_a": "",
                "today_cost": "",
                "energy_label": "昨日用电",
                "energy_today_kwh": "--",
                "month_short": "",
                "year_charge_short": "",
                "meter_chip_temp": "",
                "meter_chip_temp_c": None,
                "meter_chip_temp_level": "normal",
                "meter_wifi_signal": "",
                "meter_wifi_dbm": None,
                "meter_wifi_level": "normal",
                "meter_uptime": "",
                "devices": [],
            },
            "scooter": {
                "status": "unconfigured",
                "name": "九号 V30C",
                "battery_spec": "60V 22Ah 铅酸",
                "battery_pct": None,
                "voltage_v": None,
                "batt_temp_c": None,
                "charging": False,
                "locked": None,
                "acc": "",
                "status_text": "未接入",
                "status_level": "muted",
                "safe_range_km": None,
                "endurance_km": None,
                "safe_reserve_pct": 25,
                "today_mileage_km": None,
                "today_ride_count": None,
                "yesterday_mileage_km": None,
                "yesterday_ride_count": None,
                "month_mileage_km": None,
                "month_ride_count": None,
                "last_ride": {},
                "advice": "",
                "image_url": "",
                "has_image": False,
                "updated_age": "",
                "url": "http://192.168.2.20:8100",
                "lan_url": "http://192.168.2.20:8100",
            },
            "servers": {"status": "pending", "items": []},
            "network": {
                "status": "unconfigured",
                "error": "",
                "total_clients": 0,
                "wan_rx": "",
                "wan_tx": "",
                "wan_rx_history": [],
                "wan_tx_history": [],
                "wan_ts_history": [],
                "wan_latency_ms": None,
                "poe_total_w": 0.0,
                "devices": [],
            },
            "photos": {
                "status": "pending",
                "interval_sec": 60,
                "portrait_width_pct": 65,
                "video_max_seconds": 30,
                "items": [],
            },
            "mihomo": {
                "status": "unconfigured",
                "error": "",
                "group": "",
                "via_group": "",
                "node": "",
                "delay_ms": None,
                "up_str": "0 KB/s",
                "down_str": "0 KB/s",
                "connections": 0,
                "upload_total": "",
                "download_total": "",
                "memory_mb": None,
                "groups": [],
                "url": "",
                "node_panel_url": "",
            },
        }


state = DashboardState()


def _record_heartbeat(key: str, is_up: bool) -> list[int]:
    if key not in state.service_history:
        state.service_history[key] = deque([1 if is_up else 0] * 8, maxlen=8)
    else:
        state.service_history[key].append(1 if is_up else 0)
    return list(state.service_history[key])


def _build_power_spark_points(
    samples: deque[tuple[int, int]], max_pts: int = 90
) -> list[int]:
    """按真实时间窗 [now-3600, now] 等时长分桶（每桶 40s），非峰值桶取均值、真实峰值桶保峰，末桶取最新值"""
    now_i = int(time.time())
    cutoff = now_i - 3600
    all_pts = sorted((int(ts_v), int(w)) for ts_v, w in samples)
    if not all_pts:
        return []
    in_win = [(t, w) for t, w in all_pts if t >= cutoff]
    if not in_win:
        return [w for _, w in all_pts[-max_pts:]]

    # 寻找全局真实峰值（与主卡「峰 XXX W」严格一致）
    peak_ts, peak_val = max(in_win, key=lambda x: x[1])
    bucket_sec = 3600.0 / float(max_pts)
    buckets: list[list[int]] = [[] for _ in range(max_pts)]
    for t_v, w_v in in_win:
        idx = int((t_v - cutoff) / bucket_sec)
        if idx < 0:
            idx = 0
        elif idx >= max_pts:
            idx = max_pts - 1
        buckets[idx].append(w_v)

    peak_bucket_idx = int((peak_ts - cutoff) / bucket_sec)
    if peak_bucket_idx < 0:
        peak_bucket_idx = 0
    elif peak_bucket_idx >= max_pts:
        peak_bucket_idx = max_pts - 1

    # 窗口开始前最近一点作为 step-after 延续初值
    prev_pts = [w for t, w in all_pts if t < cutoff]
    last_val = prev_pts[-1] if prev_pts else in_win[0][1]

    out: list[int] = []
    for i in range(max_pts):
        seg = buckets[i]
        if seg:
            if i == peak_bucket_idx:
                val = peak_val
            else:
                val = int(round(sum(seg) / len(seg)))
            last_val = seg[-1]
            out.append(val)
        else:
            out.append(last_val)
    # 若最后一个桶没有刚好落在峰值上，确保最右端反映最新实时功率
    if peak_bucket_idx != max_pts - 1:
        out[-1] = in_win[-1][1]
    return out


def _calc_time_weighted_avg(
    points: list[tuple[int, float]],
    start_ts: int,
    end_ts: int,
) -> float | None:
    """按 step-after 物理积分计算时间加权平均功率：sum(P_i * dt_i) / sum(dt_i)"""
    if not points:
        return None
    pts = sorted((int(t), float(w)) for t, w in points)
    if end_ts <= start_ts:
        return sum(w for _, w in pts) / len(pts)
    weighted_sum = 0.0
    total_dt = 0.0
    for i in range(len(pts)):
        t_cur, w_cur = pts[i]
        t_next = pts[i + 1][0] if (i + 1) < len(pts) else end_ts
        seg_start = max(start_ts, t_cur)
        seg_end = min(end_ts, t_next)
        if seg_end > seg_start:
            dt = float(seg_end - seg_start)
            weighted_sum += w_cur * dt
            total_dt += dt
    if total_dt <= 0.0:
        return sum(w for _, w in pts) / len(pts)
    return weighted_sum / total_dt


def _parse_ha_rest_history_with_anchor(
    points: list[dict[str, Any]],
    since_ts: int,
    upper_ts: int,
    as_int: bool = False,
) -> list[tuple[int, float]]:
    """解析 HA /api/history/period 返回序列，并保留区间起点前最后一条有效读数作为锚点 (since_ts, w)"""
    before_pts: list[tuple[int, float]] = []
    in_pts: list[tuple[int, float]] = []
    for pt in points:
        if not isinstance(pt, dict):
            continue
        st_s = pt.get("state")
        lu_s = pt.get("last_updated") or pt.get("last_changed")
        if st_s in (None, "", "unavailable", "unknown") or not lu_s:
            continue
        try:
            raw_w = float(st_s)
            if raw_w < 0:
                raw_w = 0.0
            w_val: float = float(int(round(raw_w))) if as_int else round(raw_w, 1)
            ts_i = int(
                datetime.fromisoformat(str(lu_s).replace("Z", "+00:00")).timestamp()
            )
            if ts_i > upper_ts:
                continue
            if ts_i < since_ts:
                before_pts.append((ts_i, w_val))
            else:
                in_pts.append((ts_i, w_val))
        except (TypeError, ValueError):
            continue
    in_pts.sort(key=lambda x: x[0])
    if before_pts:
        before_pts.sort(key=lambda x: x[0])
        anchor_w = before_pts[-1][1]
        if not in_pts or in_pts[0][0] > since_ts:
            in_pts.insert(0, (since_ts, anchor_w))
    return in_pts


def _bucket_raw_power_time_weighted(
    raw_rows: list[tuple[int, float]],
    since_ts: int,
    end_ts: int,
    bucket_sec: int,
) -> list[dict[str, Any]]:
    """将原始非均匀采样功率点按 bucket_sec 切桶，计算每桶严格时间加权均值及真实 min/max"""
    if not raw_rows:
        return []
    pts = sorted((int(t), float(w)) for t, w in raw_rows)
    b_map: dict[int, list[tuple[int, float]]] = {}
    for t_v, w_v in pts:
        b_ts = (t_v // bucket_sec) * bucket_sec
        b_map.setdefault(b_ts, []).append((t_v, w_v))

    sorted_b = sorted(b_map.keys())
    out: list[dict[str, Any]] = []
    # 追踪上一个已知采样值用于桶内跨边界 step-after 延续
    prev_val: float | None = None
    ptr = 0
    for b_ts in sorted_b:
        b_end = min(end_ts, b_ts + bucket_sec)
        # 推进 ptr 到 b_ts 之前
        while ptr < len(pts) and pts[ptr][0] < b_ts:
            prev_val = pts[ptr][1]
            ptr += 1
        seg = b_map[b_ts]
        tw_pts: list[tuple[int, float]] = []
        ext_vals: list[float] = [w for _, w in seg]
        if prev_val is not None and seg[0][0] > b_ts:
            tw_pts.append((b_ts, prev_val))
            ext_vals.append(prev_val)
        tw_pts.extend(seg)
        avg_v = _calc_time_weighted_avg(tw_pts, b_ts, max(b_ts + 1, b_end))
        if avg_v is None:
            avg_v = sum(w for _, w in seg) / len(seg)
        out.append(
            {
                "ts": b_ts,
                "mean": avg_v,
                "min": min(ext_vals),
                "max": max(ext_vals),
            }
        )
        prev_val = seg[-1][1]
    return out


async def _fetch_ha_power_statistics(
    entity_id: str,
    rng: str,
) -> list[dict[str, Any]] | None:
    """通过 HA WebSocket 拉取功率实体长期统计（24h -> 5minute, 7d -> hour），仅成功非空时写入 60s 缓存"""
    ent = str(entity_id or "").strip()
    if not ent or rng not in ("24h", "7d"):
        return None
    cache_key = (ent, rng)
    now_mono = time.monotonic()
    cached = state.ha_power_stat_cache.get(cache_key)
    if cached and (now_mono - cached[0]) < 60.0:
        return cached[1]

    ha_cfg = state.config.get("home_assistant", {}) or {}
    base_url = str(ha_cfg.get("url", "")).strip().rstrip("/")
    token = str(ha_cfg.get("token", "")).strip()
    if not base_url or not token:
        return None
    try:
        import websockets  # type: ignore[import-not-found]
    except Exception:
        logger.debug("当前环境未安装 websockets，跳过 HA 功率长期统计查询")
        return None

    if base_url.startswith("https://"):
        ws_url = "wss://" + base_url[len("https://"):] + "/api/websocket"
    elif base_url.startswith("http://"):
        ws_url = "ws://" + base_url[len("http://"):] + "/api/websocket"
    else:
        return None

    period = "5minute" if rng == "24h" else "hour"
    hours = 24 if rng == "24h" else 168
    now_cn = datetime.now(TZ_CN)
    start_cn = now_cn - timedelta(hours=hours)
    ssl_ctx: Any = None
    if ws_url.startswith("wss://"):
        import ssl

        ssl_ctx = ssl._create_unverified_context()

    try:
        async with websockets.connect(
            ws_url,
            ssl=ssl_ctx,
            open_timeout=8.0,
            close_timeout=4.0,
            max_size=16 * 1024 * 1024,
        ) as ws:
            first_raw = await asyncio.wait_for(ws.recv(), timeout=8.0)
            if json.loads(first_raw).get("type") != "auth_required":
                return None
            await ws.send(json.dumps({"type": "auth", "access_token": token}))
            auth_raw = await asyncio.wait_for(ws.recv(), timeout=8.0)
            auth_msg = json.loads(auth_raw)
            if auth_msg.get("type") != "auth_ok":
                logger.warning("HA WebSocket 鉴权失败: %s", auth_msg.get("message", auth_msg.get("type")))
                return None

            await ws.send(
                json.dumps(
                    {
                        "id": 1,
                        "type": "recorder/statistics_during_period",
                        "start_time": start_cn.isoformat(),
                        "end_time": now_cn.isoformat(),
                        "statistic_ids": [ent],
                        "period": period,
                        "types": ["mean", "min", "max"],
                    }
                )
            )
            resp_raw = await asyncio.wait_for(ws.recv(), timeout=12.0)
            resp_msg = json.loads(resp_raw)
            if not resp_msg.get("success"):
                logger.warning("HA 功率长期统计查询失败 (%s, %s): %s", ent, rng, resp_msg.get("error"))
                return None
            res_map = resp_msg.get("result") or {}
            rows = res_map.get(ent) or []
            if not isinstance(rows, list) or not rows:
                return None

            parsed: list[dict[str, Any]] = []
            for item in rows:
                if not isinstance(item, dict):
                    continue
                raw_st = item.get("start")
                ts_i: int | None = None
                if isinstance(raw_st, (int, float)):
                    ts_f = float(raw_st)
                    if ts_f > 1e12:
                        ts_f /= 1000.0
                    ts_i = int(ts_f)
                elif raw_st is not None:
                    iso_t = _parse_iso_ts(raw_st)
                    if iso_t is not None:
                        ts_i = int(iso_t)
                if ts_i is None:
                    continue
                mean_raw = item.get("mean")
                min_raw = item.get("min")
                max_raw = item.get("max")
                if mean_raw is None:
                    continue
                try:
                    mean_v = max(0.0, float(mean_raw))
                    min_v = max(0.0, float(min_raw)) if min_raw is not None else mean_v
                    max_v = max(0.0, float(max_raw)) if max_raw is not None else mean_v
                except (TypeError, ValueError):
                    continue
                if min_v > mean_v:
                    min_v = mean_v
                if max_v < mean_v:
                    max_v = mean_v
                parsed.append(
                    {
                        "ts": ts_i,
                        "mean": mean_v,
                        "min": min_v,
                        "max": max_v,
                    }
                )
            if not parsed:
                return None
            parsed.sort(key=lambda x: x["ts"])
            state.ha_power_stat_cache[cache_key] = (time.monotonic(), parsed)
            return parsed
    except Exception as exc:
        logger.warning("HA WebSocket 查询功率长期统计失败 (%s, %s): %s: %s", ent, rng, type(exc).__name__, exc)
        return None


def _record_power_point(val: int) -> list[int]:
    now = time.time()
    now_i = int(now)
    # 仅维持内存近 75 分钟精确窗口（不再双写 SQLite；长窗曲线直读 HA recorder + 60s 缓存）
    if not state.power_history or (now - state.power_hist_ts) >= 9.0:
        state.power_history.append((now_i, val))
        state.power_hist_ts = now
    else:
        last_ts = state.power_history[-1][0]
        state.power_history[-1] = (last_ts, val)
    # 淘汰内存中超过 75 分钟的陈旧点（SQLite 完整保留 7 天）
    mem_cutoff = now_i - 4500
    while len(state.power_history) > 2 and state.power_history[0][0] < mem_cutoff:
        state.power_history.popleft()
    return _build_power_spark_points(state.power_history, max_pts=90)


def _record_plug_power_point(entity_id: str, val: float) -> None:
    ent = str(entity_id or "").strip()
    if not ent:
        return
    now = time.time()
    now_i = int(now)
    w_val = round(max(0.0, float(val)), 1)
    q = state.plug_power_history.get(ent)
    if q is None:
        q = deque(maxlen=420)
        state.plug_power_history[ent] = q
    last_ts = state.plug_power_hist_ts.get(ent, 0.0)
    if not q or (now - last_ts) >= 9.0:
        q.append((now_i, w_val))
        state.plug_power_hist_ts[ent] = now
    else:
        q[-1] = (q[-1][0], w_val)
    mem_cutoff = now_i - 4500
    while len(q) > 2 and q[0][0] < mem_cutoff:
        q.popleft()


def _purge_plug_power_after(entity_id: str, cutoff_ts: int) -> None:
    """插座判定离线后，按 cutoff_ts 清理内存中的僵尸采样点（不再双写 SQLite）"""
    ent = str(entity_id or "").strip()
    if not ent or cutoff_ts <= 0:
        return
    cutoff_i = int(cutoff_ts)
    if state.plug_stale_purged.get(ent) == cutoff_i:
        return
    q = state.plug_power_history.get(ent)
    if q is not None:
        cleaned = [(t, w) for t, w in q if t <= cutoff_i]
        state.plug_power_history[ent] = deque(cleaned, maxlen=420)
        if cleaned:
            state.plug_power_hist_ts[ent] = float(cleaned[-1][0])
        else:
            state.plug_power_hist_ts.pop(ent, None)
    state.plug_stale_purged[ent] = cutoff_i


def _record_wan_rate(rx_bps: float, tx_bps: float) -> tuple[list[float], list[float], list[str]]:
    """记录 WAN 瞬时速率（Bytes/s），每 30 秒追加一点，最多保留近 1 小时（120 点）"""
    now = time.time()
    ts_str = datetime.now(TZ_CN).strftime("%H:%M")
    rx_v = round(max(0.0, rx_bps), 1)
    tx_v = round(max(0.0, tx_bps), 1)
    if len(state.wan_rx_history) < 16 or (now - state.wan_hist_ts) >= 30:
        state.wan_rx_history.append(rx_v)
        state.wan_tx_history.append(tx_v)
        state.wan_ts_history.append(ts_str)
        state.wan_hist_ts = now
    elif state.wan_rx_history:
        state.wan_rx_history[-1] = rx_v
        state.wan_tx_history[-1] = tx_v
        state.wan_ts_history[-1] = ts_str
    return list(state.wan_rx_history), list(state.wan_tx_history), list(state.wan_ts_history)


def _format_bytes_compact(num_bytes: float | int | None, with_space: bool = False) -> str:
    """将字节数格式化为紧凑流量字符串（如 394 GB / 310G / 1.2 TB）"""
    if not num_bytes or num_bytes <= 0:
        return ""
    b = float(num_bytes)
    tb = b / (1024 ** 4)
    gb = b / (1024 ** 3)
    mb = b / (1024 ** 2)
    if tb >= 1.0:
        return f"{tb:.2f} TB" if with_space else f"{tb:.1f}T"
    if gb >= 1.0:
        val = f"{gb:.1f}" if gb < 100 else f"{int(round(gb))}"
        return f"{val} GB" if with_space else f"{val}G"
    return f"{max(1, int(round(mb)))} MB" if with_space else f"{max(1, int(round(mb)))}M"


def _format_speed_bytes(bps: float | int | None, zero_str: str = "0 KB/s") -> str:
    if bps is None or bps <= 0:
        return zero_str
    v = float(bps)
    if v >= 1024 * 1024 * 1024:
        return f"{v / (1024 ** 3):.2f} GB/s"
    if v >= 1024 * 1024:
        mb = v / (1024 * 1024)
        return f"{mb:.1f} MB/s" if mb < 100 else f"{int(round(mb))} MB/s"
    if v >= 1024:
        kb = v / 1024.0
        return f"{kb:.1f} KB/s" if kb < 100 else f"{int(round(kb))} KB/s"
    return f"{int(round(v))} B/s"


# =============================================================================
# 1. UptimeRobot 只读 API（支持全显 10 项含暂停态）+ 可选内网 HTTP 探测
# =============================================================================
_DEFAULT_SERVICE_SHORT: dict[str, str] = {
    "Home Assistant": "HA",
    "UniFi Controller": "UniFi",
}


def _sanitize_http_url(raw_url: Any) -> str:
    u = str(raw_url or "").strip()
    if not (u.startswith("http://") or u.startswith("https://")):
        return ""
    # 剥离可能存在的基本认证凭据，防止通过接口泄露
    return re.sub(r"^(https?://)[^/@]+@", r"\1", u)


async def fetch_services(client: httpx.AsyncClient) -> None:
    cfg = state.config.get("monitoring", {}) or {}
    items: list[dict[str, Any]] = []
    errors: list[str] = []
    show_paused = bool(cfg.get("show_paused", True))
    svc_aliases: dict[str, str] = {**_DEFAULT_SERVICE_SHORT, **(cfg.get("aliases") or {})}

    ur_key = str(cfg.get("uptimerobot_api_key", "")).strip()
    db_rows_to_save: list[tuple[str, str, int, int, int, str]] = []
    if ur_key:
        try:
            resp = await client.post(
                "https://api.uptimerobot.com/v2/getMonitors",
                data={
                    "api_key": ur_key,
                    "format": "json",
                    "response_times": "1",
                    "response_times_limit": "150",
                    "custom_uptime_ratios": "1-7-30",
                    "logs": "1",
                    "logs_limit": "30",
                },
                timeout=10.0,
            )
            data = resp.json()
            if data.get("stat") == "ok":
                for m in data.get("monitors", []):
                    raw_name = str(m.get("friendly_name", "未命名"))
                    name = str(svc_aliases.get(raw_name, raw_name))
                    status_code = int(m.get("status", 0))
                    is_paused = status_code == 0
                    if is_paused and not show_paused:
                        continue
                    is_up = status_code == 2
                    rt_raw = m.get("response_times") or []
                    rt_sorted = sorted(
                        [
                            {
                                "ts": int(pt.get("datetime", 0)),
                                "ms": int(pt.get("value", 0)),
                            }
                            for pt in rt_raw
                            if pt.get("value") is not None
                        ],
                        key=lambda x: x["ts"],
                    )
                    ping_ms = rt_sorted[-1]["ms"] if (rt_sorted and is_up) else None
                    ratios = [x.strip() for x in str(m.get("custom_uptime_ratio", "")).split("-") if x.strip()]
                    u1 = ratios[0] if len(ratios) > 0 else ""
                    u7 = ratios[1] if len(ratios) > 2 else ""
                    u30 = ratios[2] if len(ratios) > 2 else (ratios[1] if len(ratios) > 1 else "")
                    iv_sec = int(m.get("interval") or 600)

                    # 解析 UptimeRobot 故障/恢复事件日志（供详情弹窗按需查看）
                    clean_logs: list[dict[str, Any]] = []
                    for lg in m.get("logs") or []:
                        try:
                            reason_obj = lg.get("reason") or {}
                            r_code = str(reason_obj.get("code", "") or "").strip()
                            r_detail = str(reason_obj.get("detail", "") or "").strip()
                            clean_logs.append(
                                {
                                    "type": int(lg.get("type", 0)),
                                    "ts": int(lg.get("datetime", 0)),
                                    "duration": int(lg.get("duration", 0) or 0),
                                    "reason": f"{r_code} {r_detail}".strip() if (r_code or r_detail) else "",
                                }
                            )
                        except (TypeError, ValueError):
                            pass
                    state.service_logs[raw_name] = clean_logs

                    # 持久化海外响应点到 SQLite（支持 7天/30天长期趋势）
                    for pt in rt_sorted:
                        if pt["ts"] > 0:
                            db_rows_to_save.append((raw_name, "os", pt["ts"], 1, pt["ms"], "200"))
                    if (not is_up) and (not is_paused):
                        slot_ts = int(time.time()) // max(60, iv_sec) * max(60, iv_sec)
                        db_rows_to_save.append((raw_name, "os", slot_ts, 0, 0, "down"))

                    hist = (
                        [2] * 8
                        if is_paused
                        else _record_heartbeat(f"ur:{m.get('id', raw_name)}", is_up)
                    )
                    items.append(
                        {
                            "name": name,
                            "full_name": raw_name,
                            "url": _sanitize_http_url(m.get("url")),
                            "up": is_up,
                            "paused": is_paused,
                            "ping_ms": ping_ms,
                            "interval_sec": iv_sec,
                            "uptime_1d": u1,
                            "uptime_7d": u7,
                            "uptime_30d": u30,
                            "response_times": rt_sorted[-24:],
                            "history": hist,
                        }
                    )
            else:
                errors.append(f"UptimeRobot 返回异常: {data.get('error')}")
        except Exception as exc:
            errors.append(f"UptimeRobot 请求失败: {exc}")

    local_monitors = cfg.get("local_monitors", []) or []
    for lm in local_monitors:
        raw_name = str(lm.get("name", "")).strip()
        name = str(svc_aliases.get(raw_name, raw_name))
        url = str(lm.get("url", "")).strip()
        if not raw_name or not url:
            continue
        t0 = time.perf_counter()
        is_up = False
        ping_ms = None
        try:
            r = await client.get(url, timeout=3.5, follow_redirects=True)
            is_up = r.status_code < 500
            ping_ms = int((time.perf_counter() - t0) * 1000)
        except Exception:
            is_up = False
        hist = _record_heartbeat(f"local:{raw_name}", is_up)
        items.append(
            {
                "name": name,
                "full_name": raw_name,
                "url": _sanitize_http_url(lm.get("web_url") or url),
                "up": is_up,
                "paused": False,
                "ping_ms": ping_ms,
                "history": hist,
            }
        )

    # 对激活中的监控项按与 UptimeRobot 相同频率执行 NAS 国内宽带直连探测（显式绕过代理，GET 流式只读响应头 TTFB + 12s 超时）
    cn_enabled = bool(cfg.get("cn_probe_enabled", True))
    cn_targets = [it for it in items if cn_enabled and not it.get("paused") and it.get("url")]
    if cn_targets:
        now_cn_ts = time.time()
        to_probe: list[tuple[str, dict[str, Any]]] = []
        for it in cn_targets:
            pkey = str(it.get("full_name") or it.get("name"))
            iv = max(300, int(it.get("interval_sec") or 600))
            last_t = state.cn_probe_last_ts.get(pkey, 0.0)
            if pkey not in state.cn_probe_history or (now_cn_ts - last_t) >= iv:
                to_probe.append((pkey, it))

        if to_probe:
            async def _probe_cn(cn_client: httpx.AsyncClient, pkey: str, it: dict[str, Any]) -> None:
                cn_up = False
                cn_ms: int | None = None
                cn_code = ""
                # 最多尝试 2 次：首轮遇连接超时或连接异常（如 Cloudflare 高丢包节点）自动重试 1 次
                for attempt in range(2):
                    t0 = time.perf_counter()
                    try:
                        async with cn_client.stream(
                            "GET",
                            str(it["url"]),
                            timeout=httpx.Timeout(12.0, connect=6.0, read=12.0),
                            follow_redirects=True,
                        ) as r_cn:
                            cn_code = str(r_cn.status_code)
                            cn_up = r_cn.status_code < 500
                            cn_ms = max(1, int((time.perf_counter() - t0) * 1000))
                            if cn_up:
                                break
                    except httpx.TimeoutException:
                        cn_up = False
                        cn_ms = None
                        cn_code = "timeout"
                    except Exception as exc:
                        cn_up = False
                        cn_ms = None
                        cn_code = type(exc).__name__
                    if attempt == 0:
                        await asyncio.sleep(0.4)
                ts_now = int(time.time())
                hist_q = state.cn_probe_history.setdefault(pkey, deque(maxlen=24))
                hist_q.append({"ts": ts_now, "ms": cn_ms if cn_up else 0, "up": cn_up, "code": cn_code})
                state.cn_probe_last_ts[pkey] = float(ts_now)
                db_rows_to_save.append((pkey, "cn", ts_now, 1 if cn_up else 0, int(cn_ms or 0) if cn_up else 0, cn_code))

            # 强制绑定 IPv4，彻底绕开 NAS 黑洞 IPv6 默认路由导致的 ConnectTimeout
            cn_transport = httpx.AsyncHTTPTransport(verify=False, local_address="0.0.0.0")
            async with httpx.AsyncClient(transport=cn_transport, trust_env=False) as cn_client:
                await asyncio.gather(*[_probe_cn(cn_client, pkey, it) for pkey, it in to_probe])

        for it in cn_targets:
            pkey = str(it.get("full_name") or it.get("name"))
            cn_hist = list(state.cn_probe_history.get(pkey) or [])
            it["cn_response_times"] = cn_hist[-24:]
            if cn_hist:
                last_pt = cn_hist[-1]
                it["cn_up"] = bool(last_pt.get("up"))
                it["cn_ping_ms"] = int(last_pt["ms"]) if last_pt.get("up") and last_pt.get("ms") else None
            else:
                it["cn_up"] = None
                it["cn_ping_ms"] = None

    if db_rows_to_save:
        _record_probe_samples(db_rows_to_save)
    if time.time() - state.history_last_prune > 3600:
        _prune_old_probe_samples(35)
        state.history_last_prune = time.time()

    if items:
        _apply_umami_to_services(items)
        down_count = sum(1 for x in items if (not x["up"] and not x.get("paused")))
        state.cache["services"] = {
            "status": "ok" if not errors else "partial",
            "down_count": down_count,
            "items": items[:10],
        }
    elif errors:
        logger.warning("服务监控拉取失败: %s", "; ".join(errors))
        state.cache["services"]["status"] = "error"


def _parse_umami_share_url(share_url: str) -> tuple[str, str]:
    """从 Umami 公开分享链接解析 (origin, share_id)"""
    clean = _sanitize_http_url(share_url)
    if not clean:
        return "", ""
    try:
        parsed = urlparse(clean)
        origin = f"{parsed.scheme}://{parsed.netloc}".rstrip("/")
        parts = [p for p in parsed.path.split("/") if p]
        for idx, seg in enumerate(parts):
            if seg.lower() == "share" and idx + 1 < len(parts):
                return origin, parts[idx + 1].strip()
    except Exception:
        return "", ""
    return "", ""


def _extract_umami_metric(raw: Any) -> int | None:
    """兼容 Umami v3 (int) 与 v2 ({value: int}) 两种统计返回格式"""
    if isinstance(raw, dict):
        raw = raw.get("value")
    if raw is None or isinstance(raw, bool):
        return None
    try:
        return max(0, int(round(float(raw))))
    except (TypeError, ValueError):
        return None


def _match_service_key(item: dict[str, Any], target_key: str) -> bool:
    key = str(target_key or "").strip().lower()
    if not key:
        return False
    name_low = str(item.get("name") or "").strip().lower()
    full_low = str(item.get("full_name") or "").strip().lower()
    if key in (name_low, full_low):
        return True
    return (key in name_low) or (key in full_low)


def _apply_umami_to_services(items: list[dict[str, Any]]) -> None:
    """将已缓存的 Umami 24h 访客数与分享页地址挂载到匹配的服务项"""
    cfg = (state.config.get("monitoring", {}) or {}).get("umami") or {}
    if not cfg.get("enabled", False):
        return
    share_url = _sanitize_http_url(cfg.get("share_url"))
    target_name = str(cfg.get("service_name") or "Blog").strip()
    if not share_url or not target_name:
        return

    cached_data = state.umami_stats_cache[1] if state.umami_stats_cache else {}
    visitors_24h = cached_data.get("visitors_24h")
    pageviews_24h = cached_data.get("pageviews_24h")

    for it in items:
        if _match_service_key(it, target_name):
            it["stats_url"] = share_url
            if visitors_24h is not None:
                it["visitors_24h"] = visitors_24h
            if pageviews_24h is not None:
                it["pageviews_24h"] = pageviews_24h
            break


def _resolve_service_extra_links(target_svc: dict[str, Any]) -> list[dict[str, str]]:
    """汇总服务详情弹窗底部的附加跳转按钮（Umami 统计 + monitoring.service_links）"""
    links: list[dict[str, str]] = []
    seen_urls: set[str] = set()

    def _add(label: str, raw_url: Any) -> None:
        u = _sanitize_http_url(raw_url)
        lbl = str(label or "").strip()
        if u and lbl and u not in seen_urls:
            seen_urls.add(u)
            links.append({"label": lbl, "url": u})

    if target_svc.get("stats_url"):
        _add("查看 Umami 统计", target_svc.get("stats_url"))

    svc_links_cfg = (state.config.get("monitoring", {}) or {}).get("service_links") or {}
    if isinstance(svc_links_cfg, dict):
        for match_key, raw_entries in svc_links_cfg.items():
            if not _match_service_key(target_svc, str(match_key)):
                continue
            entries = raw_entries if isinstance(raw_entries, list) else [raw_entries]
            for entry in entries:
                if isinstance(entry, dict):
                    _add(str(entry.get("label") or entry.get("name") or "管理后台"), entry.get("url"))
                elif isinstance(entry, str):
                    _add("管理后台", entry)
    return links


async def fetch_umami_stats(client: httpx.AsyncClient) -> None:
    """通过 Umami 公开分享 API 获取博客近 24 小时独立访客（优先直连本机容器，失败回退公网域）"""
    cfg = (state.config.get("monitoring", {}) or {}).get("umami") or {}
    if not cfg.get("enabled", False):
        return
    share_url = _sanitize_http_url(cfg.get("share_url"))
    origin, share_id = _parse_umami_share_url(share_url)
    if not origin or not share_id:
        return

    cache_sec = max(60, int(cfg.get("cache_seconds", 300) or 300))
    now_t = time.time()
    cached_ts, cached_val = state.umami_stats_cache
    if cached_val and (now_t - cached_ts) < cache_sec:
        _apply_umami_to_services(state.cache.get("services", {}).get("items") or [])
        return

    bases: list[tuple[str, float]] = []
    local_base = _sanitize_http_url(cfg.get("local_url")).rstrip("/")
    if local_base:
        bases.append((local_base, 4.0))
    if origin and origin != local_base:
        bases.append((origin, 8.0))

    end_ms = int(now_t * 1000)
    start_ms = end_ms - 86400 * 1000
    last_err = ""

    for base_url, timeout_s in bases:
        try:
            r_share = await client.get(
                f"{base_url}/api/share/{share_id}",
                headers={"Accept": "application/json"},
                timeout=timeout_s,
            )
            if r_share.status_code != 200:
                last_err = f"{base_url} share HTTP {r_share.status_code}"
                continue
            share_info = r_share.json() or {}
            website_id = str(share_info.get("websiteId") or "").strip()
            share_token = str(share_info.get("token") or "").strip()
            if not website_id or not share_token:
                last_err = f"{base_url} 缺少 websiteId/token"
                continue

            r_stats = await client.get(
                f"{base_url}/api/websites/{website_id}/stats",
                params={"startAt": start_ms, "endAt": end_ms},
                headers={
                    "Accept": "application/json",
                    "x-umami-share-token": share_token,
                    "x-umami-share-context": "1",
                },
                timeout=timeout_s,
            )
            if r_stats.status_code != 200:
                last_err = f"{base_url} stats HTTP {r_stats.status_code}"
                continue
            stats_json = r_stats.json() or {}
            visitors = _extract_umami_metric(stats_json.get("visitors"))
            pageviews = _extract_umami_metric(stats_json.get("pageviews"))
            if visitors is None:
                last_err = f"{base_url} 返回缺少 visitors 字段"
                continue

            state.umami_stats_cache = (
                now_t,
                {
                    "visitors_24h": visitors,
                    "pageviews_24h": pageviews,
                    "stats_url": share_url,
                },
            )
            _apply_umami_to_services(state.cache.get("services", {}).get("items") or [])
            return
        except Exception as exc:
            last_err = f"{base_url} {type(exc).__name__}"

    if last_err:
        logger.warning("Umami 24h 访客统计拉取失败: %s", last_err)


# =============================================================================
# 1B. Docker Engine 只读监控（/var/run/docker.sock:ro 智能区分手动停止 vs 异常故障）
# =============================================================================
_EXIT_CODE_RE = re.compile(r"exited\s*\((-?\d+)\)", re.IGNORECASE)

_DEFAULT_CONTAINER_SHORT: dict[str, str] = {
    "immich_server": "Immich Server",
    "immich_machine_learning": "Immich ML",
    "immich_postgres": "Immich Postgres",
    "immich_redis": "Immich Redis",
    "boe-dashboard": "BOE Dashboard",
    "watchtower": "Watchtower",
    "watchtower-boe": "Watchtower",
    "beszel": "Beszel",
    "beszel-agent": "Beszel Agent",
    "Home-Assistant": "Home Assistant",
    "home-assistant": "Home Assistant",
    "tun2socks-gateway": "Tun2Socks GW",
    "alipan-tv-token": "Alipan TV Token",
    "alist": "AList",
    "UniFi_Controller": "UniFi Controller",
    "unifi_controller": "UniFi Controller",
    "umami-app": "Umami",
    "umami-db": "Umami DB",
    "rsshub": "RSSHub",
    "rsshub-redis": "RSSHub Redis",
    "Bark-server": "Bark Server",
    "bark-server": "Bark Server",
    "HomeBridge": "HomeBridge",
    "Bitwarden": "Bitwarden",
    "QingLong": "QingLong",
    "Aria2-Pro": "Aria2 Pro",
    "aptv-bridge": "APTV Bridge",
    "iCloudPD": "iCloudPD",
    "imgproxy": "imgproxy",
    "mihomo": "Mihomo",
    "ddns-go": "DDNS-Go",
    "cloudflared2": "CF Tunnel 2",
    "cloudflared": "CF Tunnel",
}

# 兼容旧版 config.yaml 中 container_links 使用的简短别名 Key
_LEGACY_CONTAINER_LINK_KEYS: dict[str, str] = {
    "immich_server": "immich",
    "immich_machine_learning": "immich-ml",
    "immich_postgres": "immich-pg",
    "immich_redis": "immich-rd",
    "boe-dashboard": "boe-dash",
    "watchtower": "watchtower",
    "watchtower-boe": "watchtower",
    "beszel-agent": "beszel-agt",
    "home-assistant": "ha",
    "tun2socks-gateway": "tun2socks",
    "alipan-tv-token": "alipan-tv",
    "unifi_controller": "unifi",
    "umami-app": "umami",
    "rsshub-redis": "rss-redis",
    "bark-server": "bark",
    "homebridge": "homebridge",
    "bitwarden": "bitwarden",
    "qinglong": "qinglong",
    "aria2-pro": "aria2",
    "aptv-bridge": "aptv",
    "icloudpd": "icloudpd",
    "cloudflared2": "cf-tunnel2",
    "cloudflared": "cf-tunnel",
}


def _shorten_container_name(raw_name: str, aliases: dict[str, str]) -> str:
    clean = raw_name.lstrip("/").strip()
    if clean in aliases:
        return str(aliases[clean])
    if clean in _DEFAULT_CONTAINER_SHORT:
        return _DEFAULT_CONTAINER_SHORT[clean]
    if clean.lower() in _DEFAULT_CONTAINER_SHORT:
        return _DEFAULT_CONTAINER_SHORT[clean.lower()]
    return clean[:18]


def _resolve_container_link(
    raw_name: str, label: str, c_links_cfg: dict[str, Any]
) -> dict[str, Any]:
    if not c_links_cfg:
        return {}
    raw_low = raw_name.lower()
    legacy_key = _LEGACY_CONTAINER_LINK_KEYS.get(raw_low, "")
    for key in (raw_name, label, raw_low, label.lower(), legacy_key):
        if key and isinstance(c_links_cfg.get(key), dict):
            return c_links_cfg[key]
    return {}


def _strip_docker_log_stream(raw: bytes) -> str:
    """剥离 Docker 非 TTY 容器日志的 8 字节多路复用帧头，兼容 TTY 纯文本流"""
    if not raw:
        return ""
    if len(raw) >= 8 and raw[0] in (1, 2) and raw[1:4] == b"\x00\x00\x00":
        chunks: list[bytes] = []
        pos = 0
        total = len(raw)
        while pos + 8 <= total:
            size = int.from_bytes(raw[pos + 4 : pos + 8], "big")
            pos += 8
            if size <= 0 or pos + size > total:
                break
            chunks.append(raw[pos : pos + size])
            pos += size
        if chunks:
            return b"".join(chunks).decode("utf-8", errors="ignore")
    return raw.decode("utf-8", errors="ignore")


_ICLOUD_EXP_DATE_RE = re.compile(
    r"(?:cookie\s+expires?|expires?)\s*[:=]\s*(\d{4}-\d{2}-\d{2})", re.IGNORECASE
)
_ICLOUD_EXP_DAYS_RE = re.compile(
    r"(?:cookie\s+expires?\s+in\s+(\d+)\s+day|days?\s+remaining\s+until\s+expiration\s*[:=]\s*(\d+))",
    re.IGNORECASE,
)
_ICLOUD_WARN_LINE_RE = re.compile(
    r"days?\s+until\s+.*cookie\s+expires?", re.IGNORECASE
)
_ICLOUD_EXPIRED_KEYWORDS = (
    "cookie has expired",
    "cookie does not exist",
    "keyring file does not exist",
    "waiting for valid cookie",
    "two-factor authentication required",
    "requires two-factor authentication",
)
_ICLOUD_WARN_DAYS = 3
_ICLOUD_LOG_TAIL = "3000"
_ICLOUD_CACHE_TTL = 900.0


def _build_icloud_info_from_expiry(exp_dt: date, today: date) -> dict[str, Any]:
    days_left = (exp_dt - today).days
    if days_left <= 0:
        status, tag = "expired", "已失效"
    elif days_left <= _ICLOUD_WARN_DAYS:
        status, tag = "expiring", f"剩 {days_left} 天"
    else:
        status, tag = "ok", f"剩 {days_left} 天"
    return {
        "icloud_expiry": exp_dt.isoformat(),
        "icloud_days_left": days_left,
        "icloud_status": status,
        "icloud_tag": tag,
    }


def _parse_icloudpd_log(text: str, prev_info: dict[str, Any]) -> dict[str, Any]:
    """从 boredazfcuk/icloudpd 日志尾部提取 Apple 2FA Cookie 到期日或失效态"""
    today = datetime.now(TZ_CN).date()
    info = dict(prev_info) if prev_info else {}
    fallback_exp: date | None = None
    fallback_days: int | None = None

    lines = [ln.strip() for ln in text.splitlines() if ln.strip()]
    for ln in reversed(lines):
        low = ln.lower()
        # 跳过提前到期预警提示行（如 "WARNING Only 7 days until ... To re-authenticate now"），避免误判为已失效
        if _ICLOUD_WARN_LINE_RE.search(ln):
            continue
        if any(k in low for k in _ICLOUD_EXPIRED_KEYWORDS):
            return {
                "icloud_status": "expired",
                "icloud_expiry": info.get("icloud_expiry", ""),
                "icloud_days_left": 0,
                "icloud_tag": "已失效",
            }
        m_date = _ICLOUD_EXP_DATE_RE.search(ln)
        if m_date and "web cookie" not in low:
            try:
                exp_dt = date.fromisoformat(m_date.group(1))
                if "multi-factor" in low or "2fa" in low or "two-factor" in low:
                    return _build_icloud_info_from_expiry(exp_dt, today)
                if fallback_exp is None:
                    fallback_exp = exp_dt
                continue
            except ValueError:
                pass
        m_days = _ICLOUD_EXP_DAYS_RE.search(ln)
        if m_days and fallback_days is None:
            raw_days = m_days.group(1) or m_days.group(2)
            if raw_days is not None:
                fallback_days = int(raw_days)

    if fallback_exp is not None:
        return _build_icloud_info_from_expiry(fallback_exp, today)
    if fallback_days is not None:
        return _build_icloud_info_from_expiry(today + timedelta(days=fallback_days), today)

    # 日志窗口被同步记录刷掉时，复用上次缓存的到期日并动态刷新剩余天数
    if info.get("icloud_expiry"):
        try:
            exp_dt = date.fromisoformat(str(info["icloud_expiry"]))
            return _build_icloud_info_from_expiry(exp_dt, today)
        except ValueError:
            pass
    return info


async def _fetch_icloudpd_expiry(dclient: httpx.AsyncClient, cid: str) -> dict[str, Any]:
    now_t = time.time()
    cached_ts, cached_info = state.icloudpd_cache
    if cached_ts and (now_t - cached_ts) < _ICLOUD_CACHE_TTL:
        return cached_info
    try:
        lr = await dclient.get(
            f"/containers/{cid}/logs",
            params={"stdout": "1", "stderr": "1", "tail": _ICLOUD_LOG_TAIL},
            timeout=5.0,
        )
        if lr.status_code == 200:
            text = _strip_docker_log_stream(lr.content)
            parsed = _parse_icloudpd_log(text, cached_info)
            state.icloudpd_cache = (now_t, parsed)
            return parsed
    except Exception:
        pass
    return cached_info


def _parse_docker_uptime_seconds(status_txt: str) -> float | None:
    """从 Docker ps Status 文本（如 'Up 42 seconds (unhealthy)'）粗略解析已运行时长（秒）"""
    s = str(status_txt or "").strip().lower()
    if not s.startswith("up "):
        return None
    if "less than a second" in s:
        return 1.0
    if "about a minute" in s:
        return 60.0
    if "about an hour" in s:
        return 3600.0
    m = re.search(r"\b(\d+)\s*(second|minute|hour|day|week|month|year)s?\b", s)
    if not m:
        return None
    val = int(m.group(1))
    unit = m.group(2)
    mult = {
        "second": 1.0,
        "minute": 60.0,
        "hour": 3600.0,
        "day": 86400.0,
        "week": 604800.0,
        "month": 2592000.0,
        "year": 31536000.0,
    }.get(unit, 1.0)
    return val * mult


async def fetch_docker_containers(
    client: httpx.AsyncClient | None = None,
    force_probe: bool = False,
) -> None:
    d_cfg = state.config.get("docker", {}) or {}
    if d_cfg.get("enabled") is False:
        state.cache["containers"]["status"] = "disabled"
        return

    sock_path = str(d_cfg.get("socket", "/var/run/docker.sock")).strip() or "/var/run/docker.sock"
    if not Path(sock_path).exists():
        state.cache["containers"]["status"] = "unconfigured"
        return

    aliases: dict[str, str] = d_cfg.get("aliases", {}) or {}
    ignore_set = {str(x).strip().lower() for x in (d_cfg.get("ignore", []) or [])}
    hide_set = {str(x).strip().lower() for x in (d_cfg.get("hide", []) or [])}

    try:
        transport = httpx.AsyncHTTPTransport(uds=sock_path)
        async with httpx.AsyncClient(transport=transport, base_url="http://docker") as dclient:
            r = await dclient.get("/containers/json", params={"all": "1"}, timeout=4.0)
            if r.status_code != 200:
                state.cache["containers"]["status"] = "error"
                return
            raw_list = r.json() or []

            items_out: list[dict[str, Any]] = []
            skip_probe_names: set[str] = set()
            running_cnt = 0
            stopped_cnt = 0
            down_cnt = 0
            now_dk_ts = time.time()
            dash_uptime = now_dk_ts - state.started_at

            for c in raw_list:
                names = c.get("Names") or []
                cid = str(c.get("Id", ""))
                raw_name = str(names[0] if names else cid[:8]).lstrip("/")
                if raw_name.lower() in hide_set:
                    continue
                c_state = str(c.get("State", "")).lower()
                c_status_txt = str(c.get("Status", ""))
                status_low = c_status_txt.lower()
                is_unhealthy = "(unhealthy)" in status_low
                is_health_starting = "(health: starting)" in status_low
                is_ignored = raw_name.lower() in ignore_set
                up_sec = _parse_docker_uptime_seconds(c_status_txt) if c_state == "running" else None
                if up_sec is not None and up_sec < 120.0:
                    skip_probe_names.add(raw_name)
                exit_code: int | None = None
                oom_killed = False
                state_error = ""
                in_unhealthy_grace = False

                if c_state == "running" and not is_unhealthy:
                    state.docker_unhealthy_streak.pop(raw_name, None)
                    level = "ok"
                    running_cnt += 1
                elif c_state == "running" and is_unhealthy:
                    uh_streak = state.docker_unhealthy_streak.get(raw_name, 0) + 1
                    state.docker_unhealthy_streak[raw_name] = uh_streak
                    # 容器启动 < 3 分钟、或面板刚重启 < 90s 且连续次数不足时，给予健康检查宽限期防开机风暴
                    in_unhealthy_grace = (
                        (up_sec is not None and up_sec < 180.0)
                        or (dash_uptime < 90.0 and uh_streak < 3)
                        or uh_streak < 2
                    )
                    if in_unhealthy_grace:
                        level = "ok"
                        running_cnt += 1
                    else:
                        level = "down"
                        down_cnt += 1
                elif c_state in ("restarting", "dead"):
                    state.docker_unhealthy_streak.pop(raw_name, None)
                    level = "down"
                    down_cnt += 1
                elif c_state in ("exited", "created", "paused"):
                    m_ec = _EXIT_CODE_RE.search(c_status_txt)
                    if m_ec:
                        exit_code = int(m_ec.group(1))
                    restart_policy = ""
                    stopped_days = 0.0
                    # 仅对少数非运行态容器补一次 inspect，并按 (cid, status_text) 缓存避免每 15s 重复查询
                    if cid:
                        cached_insp = state.docker_inspect_cache.get(cid)
                        if cached_insp and cached_insp[0] == c_status_txt:
                            insp_d = cached_insp[1]
                            if insp_d.get("exit_code") is not None:
                                exit_code = insp_d["exit_code"]
                            oom_killed = bool(insp_d.get("oom_killed", False))
                            state_error = str(insp_d.get("state_error", ""))
                            restart_policy = str(insp_d.get("restart_policy", ""))
                            stopped_days = float(insp_d.get("stopped_days", 0.0))
                        else:
                            try:
                                ir = await dclient.get(f"/containers/{cid}/json", timeout=2.0)
                                if ir.status_code == 200:
                                    ij = ir.json() or {}
                                    st_obj = ij.get("State") or {}
                                    hc_obj = ij.get("HostConfig") or {}
                                    if st_obj.get("ExitCode") is not None:
                                        exit_code = int(st_obj["ExitCode"])
                                    oom_killed = bool(st_obj.get("OOMKilled", False))
                                    state_error = str(st_obj.get("Error", "") or "").strip()
                                    rp = hc_obj.get("RestartPolicy") or {}
                                    restart_policy = str(rp.get("Name", "") or "").lower()
                                    fin_at = str(st_obj.get("FinishedAt", "") or "").strip()
                                    if fin_at and not fin_at.startswith("0001-"):
                                        try:
                                            fin_dt = datetime.fromisoformat(fin_at.replace("Z", "+00:00"))
                                            stopped_days = max(
                                                0.0,
                                                (datetime.now(timezone.utc) - fin_dt).total_seconds() / 86400.0,
                                            )
                                        except ValueError:
                                            pass
                                    state.docker_inspect_cache[cid] = (
                                        c_status_txt,
                                        {
                                            "exit_code": exit_code,
                                            "oom_killed": oom_killed,
                                            "state_error": state_error,
                                            "restart_policy": restart_policy,
                                            "stopped_days": stopped_days,
                                        },
                                    )
                            except Exception:
                                pass

                    # 判定手动/长期停用（显示但变灰沉底）：
                    # 1) ignore 名单或 created/paused；
                    # 2) 无 OOM/引擎报错且退出码为正常/停止信号（0/130/137/143，含 docker stop 10s 超时 SIGKILL）；
                    # 3) 配置了 always/unless-stopped 却安静处于 exited（非 restarting），说明是人工手动停止；
                    # 4) 无 OOM/引擎报错且已连续停机 >= 7 天（长期闲置停用容器，非突发故障）。
                    no_fatal_err = not oom_killed and not state_error
                    graceful_stop = (
                        is_ignored
                        or c_state in ("created", "paused")
                        or (
                            no_fatal_err
                            and (
                                exit_code in (0, 130, 137, 143)
                                or restart_policy in ("always", "unless-stopped")
                                or stopped_days >= 7.0
                            )
                        )
                    )
                    if graceful_stop:
                        level = "stopped"
                        stopped_cnt += 1
                    else:
                        level = "down"
                        down_cnt += 1
                else:
                    level = "down"
                    down_cnt += 1

                c_label = _shorten_container_name(raw_name, aliases)
                c_links_cfg = state.config.get("container_links") or {}
                lk_entry = _resolve_container_link(raw_name, c_label, c_links_cfg)
                c_url = _sanitize_http_url(lk_entry.get("url"))
                c_lan_url = _sanitize_http_url(lk_entry.get("lan_url"))
                raw_action = str(lk_entry.get("action") or "").strip().lower()
                c_action = raw_action if raw_action == "copy" else ""
                c_action_label = str(lk_entry.get("action_label") or "").strip()
                pub_ports = sorted(
                    {
                        int(p["PublicPort"])
                        for p in (c.get("Ports") or [])
                        if isinstance(p, dict) and p.get("PublicPort")
                    }
                )
                port_hint = f":{pub_ports[0]}" if pub_ports else ""
                if not port_hint and c_lan_url:
                    m_port = re.search(r":(\d{2,5})(?:[/?#]|$)", c_lan_url)
                    if m_port:
                        port_hint = f":{m_port.group(1)}"
                icloud_info: dict[str, Any] = {}
                if raw_name.lower() == "icloudpd" and level == "ok" and cid:
                    icloud_info = await _fetch_icloudpd_expiry(dclient, cid)
                    if icloud_info.get("icloud_status") in ("expired", "expiring"):
                        level = "warn"

                items_out.append(
                    {
                        "name": raw_name,
                        "label": c_label,
                        "url": c_url,
                        "lan_url": c_lan_url,
                        "action": c_action,
                        "action_label": c_action_label,
                        "port_hint": port_hint,
                        "state": (
                            "starting"
                            if (c_state == "running" and ((is_unhealthy and in_unhealthy_grace) or is_health_starting))
                            else ("unhealthy" if is_unhealthy else c_state)
                        ),
                        "exit_code": exit_code,
                        "oom_killed": oom_killed,
                        "status_text": c_status_txt,
                        "level": level,
                        "http_ok": None,
                        "http_ms": None,
                        "http_code": "",
                        "icloud_status": icloud_info.get("icloud_status", ""),
                        "icloud_expiry": icloud_info.get("icloud_expiry", ""),
                        "icloud_days_left": icloud_info.get("icloud_days_left"),
                        "icloud_tag": icloud_info.get("icloud_tag", ""),
                    }
                )

        # 对带有 Web 入口的运行中容器执行 HTTP 可访问性探活（启动不足 2 分钟或健康检查宽限期内暂不探活）
        warn_cnt = 0
        now_probe_ts = time.time()
        probe_interval = max(30, int(d_cfg.get("probe_seconds", 60)))
        probe_targets = [
            it
            for it in items_out
            if it["level"] == "ok"
            and (it.get("lan_url") or it.get("url"))
            and it.get("state") not in ("starting", "unhealthy")
            and it["name"] not in skip_probe_names
        ]
        # 清理已移除容器的探活、inspect 与防抖缓存
        active_names = {it["name"] for it in items_out}
        active_cids = {str(c.get("Id", "")) for c in raw_list if c.get("Id")}
        for k in list(state.docker_probe_cache.keys()):
            if k not in active_names:
                state.docker_probe_cache.pop(k, None)
        for k in list(state.docker_unhealthy_streak.keys()):
            if k not in active_names:
                state.docker_unhealthy_streak.pop(k, None)
        for k in list(state.docker_probe_fail_streak.keys()):
            if k not in active_names:
                state.docker_probe_fail_streak.pop(k, None)
        for k in list(state.docker_inspect_cache.keys()):
            if k not in active_cids:
                state.docker_inspect_cache.pop(k, None)

        if probe_targets:
            need_probe: list[dict[str, Any]] = []
            for it in probe_targets:
                lbl_low = str(it.get("label") or it.get("name") or "").lower()
                raw_low = str(it.get("name", "")).lower()
                if "boe-dash" in raw_low or "boe dashboard" in lbl_low:
                    it["http_ok"] = True
                    it["http_ms"] = 1
                    it["http_code"] = 200
                    continue
                cached_p = state.docker_probe_cache.get(it["name"])
                if (
                    not force_probe
                    and cached_p is not None
                    and cached_p.get("http_ok") is True
                    and (now_probe_ts - float(cached_p.get("ts", 0.0))) < probe_interval
                ):
                    it["http_ok"] = True
                    it["http_ms"] = cached_p.get("http_ms")
                    it["http_code"] = cached_p.get("http_code", 200)
                else:
                    need_probe.append(it)

            async def _probe_one(pclient: httpx.AsyncClient, it: dict[str, Any]) -> None:
                urls: list[str] = []
                for u in (it.get("lan_url"), it.get("url")):
                    if u and u not in urls:
                        urls.append(u)
                last_code: int | str = "err"
                for u in urls:
                    t0 = time.perf_counter()
                    try:
                        pr = await pclient.get(u, timeout=2.5, follow_redirects=True)
                        last_code = pr.status_code
                        if pr.status_code < 500:
                            ms_v = max(1, int((time.perf_counter() - t0) * 1000))
                            it["http_ok"] = True
                            it["http_ms"] = ms_v
                            it["http_code"] = pr.status_code
                            state.docker_probe_fail_streak.pop(it["name"], None)
                            state.docker_probe_cache[it["name"]] = {
                                "ts": time.time(),
                                "http_ok": True,
                                "http_ms": ms_v,
                                "http_code": pr.status_code,
                            }
                            return
                    except httpx.TimeoutException:
                        last_code = "timeout"
                    except Exception:
                        last_code = "err"
                if force_probe:
                    it["http_ok"] = False
                    it["http_ms"] = None
                    it["http_code"] = last_code
                    return
                fail_streak = state.docker_probe_fail_streak.get(it["name"], 0) + 1
                state.docker_probe_fail_streak[it["name"]] = fail_streak
                # 面板刚启动 90 秒内或单次瞬时探活失败先观察一轮，连续 >= 2 轮失败再对外标记异常，保证视图状态一致
                if dash_uptime >= 90.0 and fail_streak >= 2:
                    it["http_ok"] = False
                    it["http_ms"] = None
                    it["http_code"] = last_code
                    it["level"] = "warn"
                    state.docker_probe_cache[it["name"]] = {
                        "ts": time.time(),
                        "http_ok": False,
                        "http_ms": None,
                        "http_code": last_code,
                    }

            if need_probe:
                if client is not None:
                    await asyncio.gather(*[_probe_one(client, it) for it in need_probe])
                else:
                    async with httpx.AsyncClient(verify=False) as pclient:
                        await asyncio.gather(*[_probe_one(pclient, it) for it in need_probe])
            warn_cnt = sum(1 for it in probe_targets if it.get("level") == "warn" and it.get("http_ok") is False)

        probe_ok_cnt = sum(1 for it in probe_targets if it.get("http_ok") is True)

        # 真故障红标置顶 -> HTTP探活橙警 -> 正常绿标居中 -> 手动停用灰标收尾
        level_rank = {"down": 0, "warn": 1, "ok": 2, "stopped": 3}
        items_out.sort(key=lambda x: (level_rank.get(x["level"], 9), x["label"].lower()))

        state.cache["containers"] = {
            "status": "ok",
            "total": len(items_out),
            "running": running_cnt,
            "warn_count": warn_cnt,
            "probe_ok": probe_ok_cnt,
            "probe_total": len(probe_targets),
            "stopped": stopped_cnt,
            "down_count": down_cnt,
            "items": items_out[:36],
        }
    except Exception as exc:
        logger.warning("Docker 容器状态拉取失败: %s: %s", type(exc).__name__, exc)
        state.cache["containers"]["status"] = "error"


# =============================================================================
# 2. Home Assistant：电表波形、家居设备矩阵与天气(可选)
# =============================================================================
_CLIMATE_MODE_MAP = {
    "heat": "制热",
    "cool": "制冷",
    "dry": "除湿",
    "fan_only": "送风",
    "heat_cool": "自动",
    "auto": "自动",
}


def _parse_iso_ts(raw_ts: Any) -> float | None:
    """解析 HA ISO8601 时间戳为 Unix 秒。"""
    if not raw_ts:
        return None
    try:
        dt = datetime.fromisoformat(str(raw_ts).strip().replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.timestamp()
    except (TypeError, ValueError):
        return None


def _format_stale_age(seconds: float) -> str:
    """将失联/陈旧秒数格式化为简明中文时长。"""
    mins = max(1, int(seconds // 60))
    if mins < 60:
        return f"{mins} 分钟"
    hours = mins // 60
    rem_mins = mins % 60
    if hours < 24:
        return f"{hours} 小时" if rem_mins < 5 else f"{hours} 小时 {rem_mins} 分"
    return f"{hours // 24} 天"


def _eval_climate_entity(
    ent_id: str,
    cname: str,
    st: dict[str, Any] | None,
    now_ts: float,
    debounce_sec: float,
    unavail_since_map: dict[str, float],
) -> dict[str, Any]:
    """判定单台空调状态（运行 / 待机 / 离线），并对短时断连做时间防抖。"""
    raw_s = str((st or {}).get("state", "") or "").strip().lower()
    attrs = (st or {}).get("attributes", {}) or {}
    cur_temp = _parse_float(attrs.get("current_temperature"))
    target_temp = _parse_float(attrs.get("temperature"))
    cur_temp_v = round(cur_temp, 1) if cur_temp is not None else None
    target_temp_v = round(target_temp, 1) if target_temp is not None else None
    key = ent_id or cname

    if raw_s not in ("", "off", "unavailable", "unknown"):
        unavail_since_map.pop(key, None)
        mode_cn = _CLIMATE_MODE_MAP.get(raw_s, raw_s)
        t_tag = f"{int(round(target_temp_v))}°" if target_temp_v is not None else ""
        return {
            "name": cname,
            "on": True,
            "offline": False,
            "state": "on",
            "mode": mode_cn,
            "target_temp": target_temp_v,
            "current_temp": cur_temp_v,
            "label": f"{cname} {mode_cn}{t_tag}",
            "offline_age": "",
        }

    if raw_s == "off":
        unavail_since_map.pop(key, None)
        return {
            "name": cname,
            "on": False,
            "offline": False,
            "state": "standby",
            "mode": "",
            "target_temp": target_temp_v,
            "current_temp": cur_temp_v,
            "label": "",
            "offline_age": "",
        }

    # unavailable / unknown / 实体缺失：结合 HA last_changed 与本地观测时间防抖，过滤瞬时重连抖动
    lc_ts = _parse_iso_ts((st or {}).get("last_changed")) or _parse_iso_ts(
        (st or {}).get("last_updated")
    )
    obs_ts = unavail_since_map.get(key)
    if obs_ts is None:
        obs_ts = min(lc_ts, now_ts) if lc_ts is not None else now_ts
        unavail_since_map[key] = obs_ts
    elif lc_ts is not None and lc_ts < obs_ts:
        obs_ts = lc_ts
        unavail_since_map[key] = obs_ts

    elapsed = max(0.0, now_ts - obs_ts)
    is_offline = elapsed >= max(0.0, float(debounce_sec))
    if is_offline:
        return {
            "name": cname,
            "on": False,
            "offline": True,
            "state": "offline",
            "mode": "",
            "target_temp": None,
            "current_temp": None,
            "label": "",
            "offline_age": _format_stale_age(elapsed) if elapsed >= 60 else "刚刚",
        }
    return {
        "name": cname,
        "on": False,
        "offline": False,
        "state": "standby",
        "mode": "",
        "target_temp": None,
        "current_temp": None,
        "label": "",
        "offline_age": "",
    }


def _summarize_climates(dots: list[dict[str, Any]]) -> tuple[str, str, bool, int]:
    """汇总全屋空调三态（运行 / 待机 / 离线）主副文案。"""
    running_labels = [str(d["label"]) for d in dots if d.get("state") == "on"]
    standby_names = [str(d["name"]) for d in dots if d.get("state") == "standby"]
    offline_names = [str(d["name"]) for d in dots if d.get("state") == "offline"]
    total = len(dots)
    offline_cnt = len(offline_names)
    offline_all = total > 0 and offline_cnt == total

    if running_labels:
        main_text = running_labels[0] if len(running_labels) == 1 else f"{len(running_labels)} 台运行"
        sub_parts: list[str] = []
        if len(running_labels) > 1:
            sub_parts.extend(running_labels[1:])
            if offline_names:
                sub_parts.append(f"{offline_cnt} 离线")
        elif offline_names:
            sub_parts.append(
                f"离线: {' · '.join(offline_names)}"
                if offline_cnt <= 2
                else f"{offline_cnt} 台离线"
            )
        else:
            sub_parts.append("全屋温控中")
        return main_text, " · ".join(sub_parts), offline_all, offline_cnt

    if total == 0:
        return "0 台待机", "未配置空调", False, 0

    if offline_all:
        return f"{total} 台离线", " · ".join(offline_names[:4]), True, offline_cnt

    if offline_names:
        main_text = f"{len(standby_names)} 待机 · {offline_cnt} 离线"
        sub_text = (
            f"离线: {' · '.join(offline_names)}"
            if offline_cnt <= 3
            else f"待机: {' · '.join(standby_names)}"
        )
        return main_text, sub_text, False, offline_cnt

    return f"{total} 台待机", " · ".join(str(d["name"]) for d in dots[:4]), False, 0


def _extract_qnap_ha_metrics(
    states_map: dict[str, dict[str, Any]] | None,
    qnap_cfg: dict[str, Any],
) -> dict[str, Any]:
    """从已拉取的 HA states_map 中自动提取 QNAP 官方集成的原生温度/状态/卷/硬盘指标（支持显式覆盖）"""
    if not states_map:
        return {}

    def _valid_val(ent: dict[str, Any] | None) -> str:
        if not ent:
            return ""
        v = str(ent.get("state", "") or "").strip()
        return "" if v.lower() in ("", "unknown", "unavailable", "none") else v

    def _parse_int_c(v: str) -> int | None:
        try:
            f = float(v)
            if 5 <= f <= 115:
                return int(round(f))
        except (TypeError, ValueError):
            pass
        return None

    sys_temp_c: int | None = None
    cpu_temp_c: int | None = None
    fan_rpm: int | None = None
    qts_status = ""
    volumes: list[str] = []
    drive_temps: list[str] = []

    # 1. 支持 config.yaml home_assistant.qnap 显式指定实体
    if isinstance(qnap_cfg, dict):
        for cfg_k, target in (
            ("system_temperature_entity", "sys"),
            ("cpu_temperature_entity", "cpu"),
            ("fan_entity", "fan"),
            ("status_entity", "status"),
        ):
            eid = str(qnap_cfg.get(cfg_k, "") or "").strip()
            if not eid:
                continue
            sv = _valid_val(states_map.get(eid))
            if not sv:
                continue
            if target == "sys":
                sys_temp_c = _parse_int_c(sv)
            elif target == "cpu":
                cpu_temp_c = _parse_int_c(sv)
            elif target == "fan":
                try:
                    fan_rpm = int(round(float(sv)))
                except ValueError:
                    pass
            elif target == "status":
                qts_status = sv

    # 2. 自动发现 QNAP / NAS 传感器（兼容带房间前缀如 sensor.ke_ting_carl_nas_*）
    for eid, ent in sorted(states_map.items()):
        if not eid.startswith("sensor."):
            continue
        low = eid.lower()
        if not ("_nas_" in low or "qnap" in low):
            continue
        sv = _valid_val(ent)
        if not sv:
            continue
        attrs = ent.get("attributes") or {}
        fn = str(attrs.get("friendly_name", "") or "")
        if sys_temp_c is None and low.endswith("_system_temperature"):
            sys_temp_c = _parse_int_c(sv)
        elif cpu_temp_c is None and (low.endswith("_cpu_temperature") or low.endswith("_cpu_temp")):
            cpu_temp_c = _parse_int_c(sv)
        elif fan_rpm is None and ("fan" in low and ("rpm" in str(attrs.get("unit_of_measurement", "")).lower() or "speed" in low)):
            try:
                fan_rpm = int(round(float(sv)))
            except ValueError:
                pass
        elif not qts_status and low.endswith("_status") and "smart" not in low and "drive" not in low:
            qts_status = sv
        elif "_volume_used_" in low:
            try:
                pct = float(sv)
                vol_suffix = eid.split("_volume_used_", 1)[1].upper()
                m_vol = re.search(r"[（(]([^）)]+)[）)]", fn)
                vol_lbl = m_vol.group(1) if m_vol else vol_suffix
                volumes.append(f"{vol_lbl} {pct:.1f}%")
            except ValueError:
                pass
        elif "drive" in low and "temp" in low:
            dt_c = _parse_int_c(sv)
            if dt_c is not None:
                m_drv = re.search(r"[（(]([^）)]+)[）)]", fn)
                drv_lbl = m_drv.group(1) if m_drv else eid.split("_")[-2].upper()
                drive_temps.append(f"{drv_lbl} {dt_c}°C")

    out: dict[str, Any] = {}
    if sys_temp_c is not None:
        out["sys_temp_c"] = sys_temp_c
    if cpu_temp_c is not None:
        out["cpu_temp_c"] = cpu_temp_c
    if fan_rpm is not None:
        out["fan_rpm"] = fan_rpm
    if qts_status:
        out["qts_status"] = qts_status
    if volumes:
        out["volumes"] = volumes
    if drive_temps:
        out["drive_temps"] = drive_temps
    return out


def _apply_qnap_ha_to_servers() -> None:
    """将 HA QNAP 原生温度/状态/卷信息融合到 servers 缓存中的 QNAP NAS 节点"""
    qm = state.nas_ha_metrics
    if not qm:
        return
    items = (state.cache.get("servers") or {}).get("items") or []
    for srv in items:
        low_name = str(srv.get("name", "")).lower()
        if "qnap" not in low_name and "nas" not in low_name:
            continue
        if "soc_temp_c" not in srv and srv.get("temp_c") is not None:
            srv["soc_temp_c"] = srv.get("temp_c")
        # 优先采用 QTS 原生 CPU 温度，其次采用 QTS 原生系统温度，替代 Beszel 偏高的 SoC 结温
        if qm.get("cpu_temp_c") is not None:
            srv["temp_c"] = qm["cpu_temp_c"]
            srv["temp"] = f"{qm['cpu_temp_c']}°C"
            srv["temp_label"] = "CPU"
        elif qm.get("sys_temp_c") is not None:
            srv["temp_c"] = qm["sys_temp_c"]
            srv["temp"] = f"{qm['sys_temp_c']}°C"
            srv["temp_label"] = "系统"
        if qm.get("sys_temp_c") is not None:
            srv["qts_sys_temp_c"] = qm["sys_temp_c"]
        if qm.get("cpu_temp_c") is not None:
            srv["qts_cpu_temp_c"] = qm["cpu_temp_c"]
        if qm.get("fan_rpm") is not None:
            srv["fan_rpm"] = qm["fan_rpm"]
        if qm.get("qts_status"):
            srv["qts_status"] = qm["qts_status"]
        if qm.get("volumes"):
            srv["qts_volumes"] = qm["volumes"]
        if qm.get("drive_temps"):
            srv["qts_drive_temps"] = qm["drive_temps"]


def _format_meter_uptime(st: dict[str, Any] | None) -> str:
    """将 HA 电表采集模块 uptime 实体（兼容 s/min/h/d 及 timestamp）格式化为易读运行时长"""
    if not isinstance(st, dict):
        return ""
    raw_state = st.get("state")
    if raw_state in (None, "", "unavailable", "unknown"):
        return ""
    attrs = st.get("attributes") or {}
    unit = str(attrs.get("unit_of_measurement") or "s").strip().lower()
    sec: float | None = None

    if attrs.get("device_class") == "timestamp":
        boot_ts = _parse_iso_ts(raw_state)
        if boot_ts is not None:
            sec = max(0.0, time.time() - boot_ts)
    else:
        try:
            val = float(raw_state)
        except (TypeError, ValueError):
            return ""
        if unit in ("d", "day", "days"):
            sec = val * 86400.0
        elif unit in ("h", "hr", "hrs", "hour", "hours"):
            sec = val * 3600.0
        elif unit in ("min", "mins", "minute", "minutes"):
            sec = val * 60.0
        else:
            sec = val

    if sec is None or sec < 0:
        return ""
    sec_i = int(round(sec))
    if sec_i >= 86400:
        return f"运行 {sec_i // 86400} 天"
    if sec_i >= 3600:
        return f"运行 {sec_i // 3600} 小时"
    return f"运行 {max(1, sec_i // 60)} 分钟"


async def fetch_home_assistant(client: httpx.AsyncClient) -> None:
    ha_cfg = state.config.get("home_assistant", {}) or {}
    base_url = str(ha_cfg.get("url", "")).rstrip("/")
    token = str(ha_cfg.get("token", "")).strip()
    if not base_url or not token:
        return

    headers = {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json",
    }

    # 优先单次批量拉取 /api/states（1次请求替代约50次逐实体请求；遇到连接异常或 401/403/5xx 时直接快速退出防级联误报）
    states_map: dict[str, dict[str, Any]] | None = None
    try:
        r_all = await client.get(f"{base_url}/api/states", headers=headers, timeout=5.0)
        if r_all.status_code == 200:
            raw_states = r_all.json()
            if isinstance(raw_states, list):
                states_map = {
                    str(item["entity_id"]): item
                    for item in raw_states
                    if isinstance(item, dict) and item.get("entity_id")
                }
        elif r_all.status_code in (401, 403) or r_all.status_code >= 500:
            logger.warning("Home Assistant /api/states 返回 HTTP %s，保留缓存防级联误报", r_all.status_code)
            state.cache["home_assistant"]["status"] = "error"
            return
    except Exception as exc:
        logger.warning("Home Assistant 批量状态不可达 (%s: %s)，保留缓存防级联误报", type(exc).__name__, exc)
        state.cache["home_assistant"]["status"] = "error"
        return

    async def get_state(entity_id: str) -> dict[str, Any] | None:
        if not entity_id:
            return None
        if states_map is not None:
            return states_map.get(entity_id)
        try:
            r = await client.get(
                f"{base_url}/api/states/{entity_id}", headers=headers, timeout=4.0
            )
            if r.status_code == 200:
                return r.json()
        except Exception as exc:
            logger.debug("HA 实体 %s 拉取失败: %s", entity_id, exc)
        return None

    def _valid(st: dict[str, Any] | None) -> bool:
        return bool(st and st.get("state") not in (None, "", "unavailable", "unknown"))

    def _ha_state_reported_ts(st: dict[str, Any] | None, allow_state_ts: bool = False) -> float | None:
        """提取 HA 实体最近一次上报（last_reported / last_updated / last_changed，或 timestamp 实体 state）的 Unix 时间戳"""
        if not isinstance(st, dict):
            return None
        cands: list[float] = []
        if allow_state_ts:
            attrs = st.get("attributes") or {}
            eid_s = str(st.get("entity_id", ""))
            if attrs.get("device_class") == "timestamp" or eid_s.endswith("_last_seen"):
                ts_state = _parse_iso_ts(st.get("state"))
                if ts_state is not None:
                    cands.append(ts_state)
        for key in ("last_reported", "last_updated", "last_changed"):
            ts_meta = _parse_iso_ts(st.get(key))
            if ts_meta is not None:
                cands.append(ts_meta)
                break
        return max(cands) if cands else None

    def _format_report_age(seconds: float) -> str:
        if seconds < 60:
            return "刚刚"
        return f"{_format_stale_age(seconds)}前"

    try:
        power_ent = str(ha_cfg.get("power_entity", "")).strip()
        voltage_ent = str(ha_cfg.get("voltage_entity", "")).strip()
        current_ent = str(ha_cfg.get("current_entity", "")).strip()
        today_cost_ent = str(ha_cfg.get("today_cost_entity", "")).strip()
        energy_ent = str(ha_cfg.get("energy_today_entity", "")).strip()
        month_ent = str(ha_cfg.get("month_charge_entity", "")).strip()
        year_charge_ent = str(ha_cfg.get("year_charge_entity", "")).strip()
        balance_ent = str(ha_cfg.get("balance_entity", "")).strip()
        month_usage_ent = str(ha_cfg.get("month_usage_entity", "")).strip()
        prev_month_usage_ent = str(ha_cfg.get("prev_month_usage_entity", "")).strip()
        year_usage_ent = str(ha_cfg.get("year_usage_entity", "")).strip()
        pf_ent = str(ha_cfg.get("pf_entity", "")).strip()
        freq_ent = str(ha_cfg.get("freq_entity", "")).strip()
        apparent_ent = str(ha_cfg.get("apparent_power_entity", "")).strip()
        reactive_ent = str(ha_cfg.get("reactive_power_entity", "")).strip()
        total_ep_ent = str(ha_cfg.get("total_ep_entity", "")).strip()
        meter_chip_temp_ent = str(ha_cfg.get("meter_chip_temp_entity", "")).strip()
        meter_wifi_ent = str(ha_cfg.get("meter_wifi_entity", "")).strip()
        meter_uptime_ent = str(ha_cfg.get("meter_uptime_entity", "")).strip()
        energy_label = str(ha_cfg.get("energy_label", "昨日用电")).strip() or "昨日用电"

        async def _resolve_meter_diag_state(
            explicit_id: str,
            fallback_ids: tuple[str, ...],
            suffix: str,
        ) -> dict[str, Any] | None:
            if explicit_id:
                return await get_state(explicit_id)
            if states_map is not None:
                for fid in fallback_ids:
                    if fid in states_map:
                        return states_map[fid]
                for eid, st_obj in states_map.items():
                    if (
                        eid.startswith("sensor.")
                        and eid.endswith(suffix)
                        and ("dian_biao" in eid or "esp32" in eid)
                    ):
                        return st_obj
            return None

        (
            power_raw,
            volt_raw,
            curr_raw,
            today_cost_raw,
            energy_raw,
            month_raw,
            year_c_raw,
            balance_raw,
            month_u_raw,
            prev_month_u_raw,
            year_u_raw,
            pf_raw,
            freq_raw,
            apparent_raw,
            reactive_raw,
            total_ep_raw,
            meter_chip_temp_raw,
            meter_wifi_raw,
            meter_uptime_raw,
        ) = await asyncio.gather(
            get_state(power_ent),
            get_state(voltage_ent),
            get_state(current_ent),
            get_state(today_cost_ent),
            get_state(energy_ent),
            get_state(month_ent),
            get_state(year_charge_ent),
            get_state(balance_ent),
            get_state(month_usage_ent),
            get_state(prev_month_usage_ent),
            get_state(year_usage_ent),
            get_state(pf_ent),
            get_state(freq_ent),
            get_state(apparent_ent),
            get_state(reactive_ent),
            get_state(total_ep_ent),
            _resolve_meter_diag_state(
                meter_chip_temp_ent,
                ("sensor.ke_ting_zhi_neng_dian_biao_chip_temperature", "sensor.esp32_c3_chip_temperature"),
                "_chip_temperature",
            ),
            _resolve_meter_diag_state(
                meter_wifi_ent,
                ("sensor.ke_ting_zhi_neng_dian_biao_wifi_signal", "sensor.esp32_c3_wifi_signal"),
                "_wifi_signal",
            ),
            _resolve_meter_diag_state(
                meter_uptime_ent,
                ("sensor.ke_ting_zhi_neng_dian_biao_uptime", "sensor.esp32_c3_uptime"),
                "_uptime",
            ),
        )

        ha_reachable = (states_map is not None) or any(
            st is not None
            for st in (power_raw, volt_raw, curr_raw, balance_raw, energy_raw)
        )
        if not ha_reachable:
            logger.warning("Home Assistant 当前不可达，保留缓存状态以防下游设备级联误报")
            state.cache["home_assistant"]["status"] = "error"
            return

        # 启动首次按需回填 HA 最近 1 小时真实功率历史并写入 SQLite，确保重启后即刻拥有准确 1 小时曲线
        if power_ent and not state.power_backfilled:
            state.power_backfilled = True
            now_bf = int(time.time())
            has_full_hour = (
                len(state.power_history) >= 30
                and state.power_history[0][0] <= now_bf - 3000
            )
            if not has_full_hour:
                now_bf_dt = datetime.now(TZ_CN)
                start_dt = now_bf_dt - timedelta(hours=1)
                start_iso = start_dt.isoformat(timespec="seconds")
                end_iso = now_bf_dt.isoformat(timespec="seconds")
                try:
                    hr_p = await client.get(
                        f"{base_url}/api/history/period/{start_iso}",
                        params={
                            "filter_entity_id": power_ent,
                            "end_time": end_iso,
                            "minimal_response": "1",
                            "no_attributes": "1",
                        },
                        headers=headers,
                        timeout=6.0,
                    )
                    if hr_p.status_code == 200:
                        arr_p = hr_p.json() or []
                        bf_rows: list[tuple[int, int]] = []
                        if arr_p and isinstance(arr_p[0], list):
                            parsed_bf = _parse_ha_rest_history_with_anchor(
                                arr_p[0],
                                since_ts=now_bf - 3600,
                                upper_ts=now_bf + 60,
                                as_int=True,
                            )
                            bf_rows = [(t, int(round(w))) for t, w in parsed_bf]
                        if bf_rows:
                            merged: dict[int, int] = {t: w for t, w in state.power_history}
                            for t, w in bf_rows:
                                merged.setdefault(t, w)
                            ordered = sorted(merged.items(), key=lambda x: x[0])[-420:]
                            state.power_history = deque(ordered, maxlen=420)
                            if ordered:
                                state.power_hist_ts = max(state.power_hist_ts, float(ordered[-1][0]))
                except Exception as exc:
                    logger.debug("回填 HA 近 1 小时功率历史失败: %s", exc)

        power_val = "--"
        power_hist = _build_power_spark_points(state.power_history, max_pts=90)
        if _valid(power_raw):
            try:
                p_int = int(round(float(power_raw["state"])))
                power_val = str(p_int)
                power_hist = _record_power_point(p_int)
            except ValueError:
                power_val = str(power_raw["state"])

        voltage_v = ""
        if _valid(volt_raw):
            try:
                voltage_v = f"{float(volt_raw['state']):.1f}V"
            except ValueError:
                pass

        current_a = ""
        if _valid(curr_raw):
            try:
                current_a = f"{float(curr_raw['state']):.1f}A"
            except ValueError:
                pass

        today_cost = ""
        ep_cost_reset = ""
        if _valid(today_cost_raw):
            try:
                today_cost = f"¥{float(today_cost_raw['state']):.2f}"
                lr = str((today_cost_raw.get("attributes") or {}).get("last_reset", "")).strip()
                if len(lr) >= 10:
                    ep_cost_reset = lr[:10]
            except ValueError:
                pass

        balance_str = ""
        balance_num: float | None = None
        if _valid(balance_raw):
            try:
                balance_num = round(float(balance_raw["state"]), 2)
                balance_str = f"余额 ¥{balance_num:.2f}"
            except ValueError:
                pass

        energy_val = "--"
        sg_daily_kwh = ""
        sg_daily_date = ""
        if _valid(energy_raw):
            try:
                sg_d_num = float(energy_raw["state"])
                energy_val = f"{sg_d_num:.1f}"
                sg_daily_kwh = f"{sg_d_num:.2f} kWh"
            except ValueError:
                energy_val = str(energy_raw["state"])
            ld = str((energy_raw.get("attributes") or {}).get("latest_date", "")).strip()
            if len(ld) >= 10:
                sg_daily_date = ld[5:10]
            elif ld:
                sg_daily_date = ld

        month_short = ""
        if _valid(month_raw):
            try:
                month_short = f"上月 ¥{float(month_raw['state']):.1f}"
            except ValueError:
                month_short = str(month_raw["state"])

        year_charge_short = ""
        if _valid(year_c_raw):
            try:
                year_charge_short = f"今年 ¥{int(round(float(year_c_raw['state'])))}"
            except ValueError:
                pass

        def _fmt_num_unit(st_obj: dict[str, Any] | None, fmt: str, unit: str) -> str:
            if not _valid(st_obj):
                return ""
            try:
                return f"{format(float(st_obj['state']), fmt)}{unit}"
            except (TypeError, ValueError):
                return ""

        month_usage_kwh = _fmt_num_unit(month_u_raw, ".1f", " kWh")
        prev_month_usage_kwh = _fmt_num_unit(prev_month_u_raw, ".1f", " kWh")
        year_usage_kwh = _fmt_num_unit(year_u_raw, ".0f", " kWh")

        def _parse_valid_float(st_obj: dict[str, Any] | None) -> float | None:
            if not _valid(st_obj):
                return None
            try:
                return float(st_obj["state"])
            except (TypeError, ValueError):
                return None

        month_usage_num = _parse_valid_float(month_u_raw)
        prev_month_usage_num = _parse_valid_float(prev_month_u_raw)
        year_usage_num = _parse_valid_float(year_u_raw)
        year_billing_year: int | None = None
        if _valid(year_u_raw):
            by_raw = (year_u_raw.get("attributes") or {}).get("billing_year")
            if by_raw not in (None, "", "unavailable", "unknown"):
                try:
                    year_billing_year = int(by_raw)
                except (TypeError, ValueError):
                    pass
        month_charge_num = _parse_valid_float(month_raw)
        year_charge_num = _parse_valid_float(year_c_raw)
        pf_val = _fmt_num_unit(pf_raw, ".3f", "")
        freq_hz = _fmt_num_unit(freq_raw, ".2f", " Hz")
        apparent_va = _fmt_num_unit(apparent_raw, ".0f", " VA")
        reactive_var = _fmt_num_unit(reactive_raw, ".0f", " var")
        total_ep_kwh = _fmt_num_unit(total_ep_raw, ".1f", " kWh")

        meter_chip_temp = ""
        meter_chip_temp_c: float | None = None
        meter_chip_temp_level = "normal"
        if _valid(meter_chip_temp_raw):
            try:
                meter_chip_temp_c = round(float(meter_chip_temp_raw["state"]), 1)
                meter_chip_temp = f"{meter_chip_temp_c:.1f}°C"
                if meter_chip_temp_c >= 75:
                    meter_chip_temp_level = "danger"
                elif meter_chip_temp_c >= 65:
                    meter_chip_temp_level = "warn"
            except (TypeError, ValueError):
                pass

        meter_wifi_signal = ""
        meter_wifi_dbm: int | None = None
        meter_wifi_level = "normal"
        if _valid(meter_wifi_raw):
            try:
                meter_wifi_dbm = int(round(float(meter_wifi_raw["state"])))
                meter_wifi_signal = f"{meter_wifi_dbm} dBm"
                if meter_wifi_dbm <= -80:
                    meter_wifi_level = "warn"
            except (TypeError, ValueError):
                pass

        meter_uptime = _format_meter_uptime(meter_uptime_raw) if _valid(meter_uptime_raw) else ""

        # 计算「真·今日实时用电」与「真·昨日用电」：基于 total_ep_entity 每日 00:00 HA 历史基准
        today_live_kwh = ""
        today_live_cost = ""
        today_live_kwh_num: float | None = None
        yesterday_live_kwh = ""
        yesterday_live_cost = ""
        unit_price = 0.60
        try:
            if _valid(month_raw) and _valid(prev_month_u_raw):
                pm_charge = float(month_raw["state"])
                pm_usage = float(prev_month_u_raw["state"])
                if pm_usage > 10 and pm_charge > 0:
                    unit_price = round(pm_charge / pm_usage, 4)
        except (TypeError, ValueError):
            pass
        if ha_cfg.get("electricity_price") is not None:
            try:
                unit_price = float(ha_cfg["electricity_price"])
            except (TypeError, ValueError):
                pass

        if total_ep_ent and _valid(total_ep_raw):
            try:
                cur_ep = float(total_ep_raw["state"])
                _record_plug_energy_reading(total_ep_ent, cur_ep)
                now_cn = datetime.now(TZ_CN)
                today_key = now_cn.strftime("%Y-%m-%d")
                yesterday_key = (now_cn - timedelta(days=1)).strftime("%Y-%m-%d")

                async def _fetch_ep_midnight(day_key: str) -> float | None:
                    start_iso = f"{day_key}T00:00:00+08:00"
                    end_iso = f"{day_key}T00:15:00+08:00"
                    try:
                        hr = await client.get(
                            f"{base_url}/api/history/period/{start_iso}",
                            params={
                                "filter_entity_id": total_ep_ent,
                                "end_time": end_iso,
                                "minimal_response": "1",
                                "no_attributes": "1",
                            },
                            headers=headers,
                            timeout=5.0,
                        )
                        if hr.status_code == 200:
                            arr = hr.json() or []
                            if arr and isinstance(arr[0], list):
                                for pt in arr[0]:
                                    st_s = pt.get("state")
                                    if st_s not in (None, "", "unavailable", "unknown"):
                                        return float(st_s)
                    except Exception:
                        pass
                    return None

                if today_key not in state.ep_midnight_baseline:
                    fetched_today = await _fetch_ep_midnight(today_key)
                    if fetched_today is not None:
                        state.ep_midnight_baseline[today_key] = fetched_today
                if yesterday_key not in state.ep_midnight_baseline:
                    fetched_yest = await _fetch_ep_midnight(yesterday_key)
                    if fetched_yest is not None:
                        state.ep_midnight_baseline[yesterday_key] = fetched_yest

                # 仅保留近 2 天零点基线，防止长期运行字典膨胀
                for k in list(state.ep_midnight_baseline.keys()):
                    if k not in (today_key, yesterday_key):
                        state.ep_midnight_baseline.pop(k, None)

                base_ep = state.ep_midnight_baseline.get(today_key, cur_ep)
                diff_kwh = max(0.0, cur_ep - base_ep)
                today_live_kwh_num = round(diff_kwh, 2)
                today_live_kwh = f"{diff_kwh:.2f} 度"
                today_live_cost = f"¥{diff_kwh * unit_price:.2f}"

                yest_base = state.ep_midnight_baseline.get(yesterday_key)
                today_base_exact = state.ep_midnight_baseline.get(today_key)
                if yest_base is not None and today_base_exact is not None and today_base_exact >= yest_base:
                    yest_diff = today_base_exact - yest_base
                    energy_val = f"{yest_diff:.1f}"
                    yesterday_live_kwh = f"{yest_diff:.2f} 度"
                    yesterday_live_cost = f"¥{yest_diff * unit_price:.2f}"
            except (TypeError, ValueError):
                pass

        devices_out: list[dict[str, Any]] = []
        dev_cfgs = (ha_cfg.get("devices", []) or [])[:8]
        now_ts = time.time()

        for dc in dev_cfgs:
            kind = str(dc.get("type", "standard")).strip().lower()
            name = str(dc.get("name", "设备"))

            # 1) 多房间温湿度精密卡片（如主卧 + 网络柜，支持隐藏低电量预警）
            if kind == "rooms":
                rooms_cfg = (dc.get("rooms", []) or [])[:2]
                room_rows: list[dict[str, Any]] = []
                any_warn = False
                for rc in rooms_cfg:
                    rname = str(rc.get("name", "房间"))
                    t_raw, h_raw, b_raw = await asyncio.gather(
                        get_state(str(rc.get("temp_entity", "")).strip()),
                        get_state(str(rc.get("humidity_entity", "")).strip()),
                        get_state(str(rc.get("battery_entity", "")).strip()),
                    )
                    t_str = "--°"
                    r_warn = False
                    if _valid(t_raw):
                        try:
                            tv = float(t_raw["state"])
                            t_str = f"{tv:.1f}°"
                            if rc.get("warn_above") is not None and tv >= float(rc["warn_above"]):
                                r_warn = True
                        except ValueError:
                            t_str = f"{t_raw['state']}°"
                    h_str = "--%"
                    if _valid(h_raw):
                        try:
                            h_str = f"{int(round(float(h_raw['state'])))}%"
                        except ValueError:
                            h_str = f"{h_raw['state']}%"
                    low_batt = ""
                    batt_pct: int | None = None
                    batt_level = ""
                    if _valid(b_raw):
                        try:
                            bv = int(round(float(b_raw["state"])))
                            batt_pct = bv
                            if bv < 10:
                                batt_level = "err"
                                low_batt = f"电量{bv}%"
                                r_warn = True
                            elif bv < 20:
                                batt_level = "warn"
                                low_batt = f"电量{bv}%"
                                r_warn = True
                            else:
                                batt_level = "ok"
                        except ValueError:
                            pass
                    if r_warn:
                        any_warn = True
                    room_rows.append(
                        {
                            "name": rname,
                            "temp": t_str,
                            "humidity": h_str,
                            "battery_pct": batt_pct,
                            "battery_level": batt_level,
                            "battery": f"{batt_pct}%" if batt_pct is not None else "",
                            "low_batt": low_batt,
                            "warn": r_warn,
                        }
                    )
                devices_out.append(
                    {
                        "type": "rooms",
                        "name": name,
                        "rooms": room_rows,
                        "active": bool(room_rows),
                        "warn": any_warn,
                    }
                )
                continue

            # 2) 全屋空调智能汇总卡片（区分运行 / 待机 / 断电离线，含重连防抖）
            if kind == "climates":
                cl_cfgs = (dc.get("climates", []) or [])[:6]
                cl_states = await asyncio.gather(
                    *(get_state(str(c.get("entity", "")).strip()) for c in cl_cfgs)
                )
                try:
                    debounce_sec = float(dc.get("offline_debounce_seconds", 120))
                except (TypeError, ValueError):
                    debounce_sec = 120.0
                dots: list[dict[str, Any]] = []
                for cc, st in zip(cl_cfgs, cl_states):
                    ent_c = str(cc.get("entity", "")).strip()
                    cname = str(cc.get("name", "空调"))
                    dots.append(
                        _eval_climate_entity(
                            ent_c,
                            cname,
                            st,
                            now_ts,
                            debounce_sec,
                            state.climate_unavail_since,
                        )
                    )
                main_text, sub_text, offline_all, offline_cnt = _summarize_climates(dots)
                devices_out.append(
                    {
                        "type": "climates",
                        "name": name,
                        "main": main_text,
                        "sub": sub_text,
                        "dots": dots,
                        "active": any(d.get("on") for d in dots),
                        "offline_all": offline_all,
                        "offline_count": offline_cnt,
                        "warn": False,
                    }
                )
                continue

            # 3) 阳台洗烘智能提醒状态机（双机独立状态点，支持同时运行与各自完工提醒）
            if kind == "laundry":
                w_ent_id = str(dc.get("washer_entity", "")).strip()
                d_ent_id = str(dc.get("dryer_entity", "")).strip()
                d_temp_ent_id = str(dc.get("dryer_temp_entity", "")).strip()
                w_st_raw, w_prog_raw, w_rem_raw, d_st_raw, d_temp_raw = await asyncio.gather(
                    get_state(w_ent_id),
                    get_state(str(dc.get("washer_progress_entity", "")).strip()),
                    get_state(str(dc.get("washer_remaining_entity", "")).strip()),
                    get_state(d_ent_id),
                    get_state(d_temp_ent_id),
                )
                remind_sec = int(dc.get("done_remind_minutes", 10)) * 60
                w_idle_states = ("off", "idle", "standby", "unavailable", "unknown", "end", "finish", "finished", "")
                w_raw_s = str(w_st_raw.get("state", "")).strip().lower() if w_st_raw else ""
                w_state = w_raw_s if _valid(w_st_raw) else "idle"
                w_prog = str(w_prog_raw.get("state", "")).strip().lower() if _valid(w_prog_raw) else ""
                w_active_now = w_state not in w_idle_states
                w_offline_now = bool(w_ent_id) and w_raw_s in ("", "unavailable", "unknown")

                if w_active_now:
                    state.washer_running = True
                    state.washer_done_ts = 0.0
                elif state.washer_running:
                    state.washer_running = False
                    state.washer_done_ts = now_ts
                    state.laundry_done_seq += 1
                    state.laundry_done_at = now_ts

                d_active_now = False
                d_temp_val: float | None = None
                d_raw_s = str(d_st_raw.get("state", "")).strip().lower() if d_st_raw else ""
                d_state = d_raw_s if _valid(d_st_raw) else "idle"
                if _valid(d_st_raw):
                    d_active_now = d_state not in w_idle_states
                if _valid(d_temp_raw):
                    try:
                        d_temp_val = float(d_temp_raw["state"])
                        if d_temp_val >= float(dc.get("dryer_active_above", 35)):
                            d_active_now = True
                        elif state.dryer_running and d_temp_val > float(dc.get("dryer_cool_below", 28)):
                            d_active_now = True
                    except ValueError:
                        pass
                d_offline_now = bool(d_ent_id or d_temp_ent_id) and (
                    (not d_ent_id or d_raw_s in ("", "unavailable", "unknown"))
                    and d_temp_val is None
                )

                if d_active_now:
                    state.dryer_running = True
                    state.dryer_done_ts = 0.0
                elif state.dryer_running:
                    state.dryer_running = False
                    state.dryer_done_ts = now_ts
                    state.laundry_done_seq += 1
                    state.laundry_done_at = now_ts

                w_done_left = int((state.washer_done_ts + remind_sec - now_ts) // 60) if state.washer_done_ts else -1
                d_done_left = int((state.dryer_done_ts + remind_sec - now_ts) // 60) if state.dryer_done_ts else -1
                if w_done_left < 0:
                    state.washer_done_ts = 0.0
                if d_done_left < 0:
                    state.dryer_done_ts = 0.0
                if state.washer_done_ts == 0.0 and state.dryer_done_ts == 0.0:
                    state.laundry_done_at = 0.0

                w_rem_txt = ""
                w_rem_min: int | None = None
                if _valid(w_rem_raw):
                    rem_u = str((w_rem_raw.get("attributes") or {}).get("unit_of_measurement", "分")).strip()
                    w_rem_txt = f"剩余 {w_rem_raw['state']} {rem_u}" if rem_u else f"剩余 {w_rem_raw['state']}"
                    try:
                        w_rem_min = int(round(float(w_rem_raw["state"])))
                    except (TypeError, ValueError):
                        pass

                w_stage_map = {
                    "weight": "称重检测中",
                    "weighing": "称重检测中",
                    "soak": "浸泡工作中",
                    "wash": "洗衣洗涤中",
                    "washing": "洗衣洗涤中",
                    "rinse": "洗衣漂洗中",
                    "rinsing": "洗衣漂洗中",
                    "spin": "洗衣脱水中",
                    "spinning": "洗衣脱水中",
                    "dry": "洗烘一体烘干中",
                    "drying": "洗烘一体烘干中",
                }
                d_stage_map = {
                    "drying": "烘干机工作中",
                    "running": "烘干机工作中",
                    "cooling": "烘干冷却中",
                    "anti_crease": "防皱抖散中",
                    "pause": "烘干已暂停",
                }
                w_label = w_stage_map.get(w_prog) or w_stage_map.get(w_state) or "洗衣机工作中"
                d_label = d_stage_map.get(d_state) or "烘干机工作中"

                # 独立计算左右两颗圆点状态（左=洗衣机，右=干衣机）
                if w_active_now:
                    w_dot = "on"
                    w_dot_txt = f"{w_label}（{w_rem_txt}）" if w_rem_txt else w_label
                elif w_done_left >= 0:
                    w_dot = "warn"
                    w_dot_txt = f"洗衣完成待晾（提示剩 {max(1, w_done_left)} 分钟）"
                elif w_offline_now:
                    w_dot = "offline"
                    w_dot_txt = "离线"
                else:
                    w_dot = "standby"
                    w_dot_txt = "待机"

                if d_active_now:
                    d_dot = "on"
                    d_dot_txt = (
                        f"{d_label}（筒内 {int(round(d_temp_val))}°C）"
                        if (d_temp_val is not None and d_temp_val > 0)
                        else d_label
                    )
                elif d_done_left >= 0:
                    d_dot = "warn"
                    d_dot_txt = f"烘干完成待取（提示剩 {max(1, d_done_left)} 分钟）"
                elif d_offline_now:
                    d_dot = "offline"
                    d_dot_txt = "离线"
                else:
                    d_dot = "standby"
                    d_dot_txt = "待机"

                laundry_dots = [
                    {"name": "洗衣机", "state": w_dot, "status_text": w_dot_txt},
                    {"name": "干衣机", "state": d_dot, "status_text": d_dot_txt},
                ]

                alert_kind = "idle"
                done_target = ""
                done_left_min = 0
                d_temp_sub = f"烘干 {int(round(d_temp_val))}°C" if (d_temp_val is not None and d_temp_val > 0) else ""
                if w_done_left >= 0 and d_done_left >= 0:
                    alert_kind = "done"
                    done_target = "both"
                    done_left_min = max(1, min(w_done_left, d_done_left))
                    main_text = "洗烘均已完工"
                    sub_text = f"请及时晾取衣物（提示剩 {done_left_min} 分钟）"
                elif d_done_left >= 0:
                    alert_kind = "done"
                    done_target = "dryer"
                    done_left_min = max(1, d_done_left)
                    main_text = "烘干完成 · 请取衣"
                    sub_text = (
                        f"洗衣机运行中 · 提示剩 {done_left_min} 分钟"
                        if w_active_now
                        else f"请及时取出防皱（提示剩 {done_left_min} 分钟）"
                    )
                elif w_done_left >= 0:
                    alert_kind = "done"
                    done_target = "washer"
                    done_left_min = max(1, w_done_left)
                    main_text = "洗衣完成 · 请晾衣"
                    sub_text = (
                        f"烘干机运行中 · 提示剩 {done_left_min} 分钟"
                        if d_active_now
                        else f"请及时前往阳台晾晒（提示剩 {done_left_min} 分钟）"
                    )
                elif w_active_now and d_active_now:
                    alert_kind = "running"
                    main_text = "洗烘同时工作中"
                    sub_text = " · ".join(x for x in (w_rem_txt, d_temp_sub) if x) or "阳台设备运行中"
                elif w_active_now:
                    alert_kind = "running"
                    main_text = w_label
                    sub_text = w_rem_txt or "洗涤程序进行中"
                elif d_active_now:
                    alert_kind = "running"
                    main_text = d_label
                    sub_text = f"筒内 {int(round(d_temp_val))}°C" if (d_temp_val is not None and d_temp_val > 0) else "烘干程序进行中"
                elif w_offline_now and d_offline_now:
                    main_text = "双机离线"
                    sub_text = str(dc.get("static_sub", "洗衣 / 烘干"))
                else:
                    main_text = "待机"
                    sub_text = str(dc.get("static_sub", "洗衣 / 烘干"))

                devices_out.append(
                    {
                        "type": "laundry",
                        "name": name,
                        "main": main_text,
                        "sub": sub_text,
                        "dots": laundry_dots,
                        "alert_kind": alert_kind,
                        "washer_remaining_min": w_rem_min,
                        "dryer_temp_c": int(round(d_temp_val)) if d_temp_val is not None else None,
                        "done_target": done_target,
                        "done_left_min": done_left_min,
                        "done_seq": state.laundry_done_seq,
                        "done_at": state.laundry_done_at,
                        "active": w_active_now or d_active_now,
                        "warn": alert_kind == "done",
                    }
                )
                continue

            # 3B) 智能/Wi-Fi 功率插座卡片（支持单插座 type=plug 及多路插座矩阵卡 type=plugs）
            if kind in ("plug", "plugs"):
                async def _build_one_plug(p_cfg: dict[str, Any], fallback_name: str = "智能插座") -> dict[str, Any]:
                    p_name = str(p_cfg.get("name", "")).strip() or fallback_name
                    p_short = str(p_cfg.get("short_name", "")).strip() or p_name
                    plug_ent_id = str(p_cfg.get("entity", "")).strip()
                    energy_ent_id = str(p_cfg.get("energy_entity", "")).strip()
                    if not plug_ent_id:
                        return {
                            "type": "plug",
                            "name": p_name,
                            "short_name": p_short,
                            "configured": False,
                            "has_energy": False,
                            "energy_stats": None,
                            "main": "--",
                            "power_short": "--",
                            "sub": "待接入",
                            "energy_short": "",
                            "power_w": None,
                            "switch_state": "",
                            "energy_kwh": None,
                            "active_above": round(float(p_cfg.get("active_above", 2.0)), 1),
                            "active": False,
                            "warn": False,
                            "alert_level": "",
                        }
                    explicit_ls_ent = str(p_cfg.get("last_seen_entity", "")).strip()
                    auto_ls_ent = ""
                    if not explicit_ls_ent and plug_ent_id.endswith("_power"):
                        cand_ls = f"{plug_ent_id[:-6]}_last_seen"
                        if states_map is None or cand_ls in states_map:
                            auto_ls_ent = cand_ls
                    ls_ent = explicit_ls_ent or auto_ls_ent
                    p_raw, sw_raw, en_raw, ls_raw = await asyncio.gather(
                        get_state(plug_ent_id),
                        get_state(str(p_cfg.get("switch_entity", "")).strip()),
                        get_state(energy_ent_id),
                        get_state(ls_ent) if ls_ent else asyncio.sleep(0, result=None),
                    )
                    sw_state = str(sw_raw.get("state", "")).lower() if _valid(sw_raw) else ""
                    p_num: float | None = None
                    if _valid(p_raw):
                        try:
                            p_num = float(p_raw["state"])
                        except (TypeError, ValueError):
                            pass
                    en_str = ""
                    en_short = ""
                    en_kwh_val: float | None = None
                    if _valid(en_raw):
                        try:
                            en_v = float(en_raw["state"])
                            en_kwh_val = round(en_v, 2)
                            if en_v < 10:
                                en_short = f"{en_v:.1f} kWh"
                            else:
                                en_short = f"{int(round(en_v))} kWh"
                            en_str = f"累计 {en_short}"
                        except (TypeError, ValueError):
                            pass
                    active_above = float(p_cfg.get("active_above", 2.0))
                    warn_above_plug = p_cfg.get("warn_above")
                    warn_off = bool(p_cfg.get("warn_off", False))
                    try:
                        warn_zero_hours = max(0.0, float(p_cfg.get("warn_zero_hours") or 0.0))
                    except (TypeError, ValueError):
                        warn_zero_hours = 0.0
                    def _parse_stale_min(raw_val: Any, default_val: float) -> float:
                        if raw_val in (None, ""):
                            return default_val
                        if raw_val is False:
                            return 0.0
                        try:
                            return max(0.0, float(raw_val))
                        except (TypeError, ValueError):
                            return default_val

                    has_heartbeat_entity = _valid(ls_raw)
                    stale_minutes = _parse_stale_min(p_cfg.get("stale_minutes"), 45.0)
                    # 空载(0W)不刷新功率/电量属正常现象：仅当设备存在独立心跳实体(_last_seen)或显式配置时才启用空载超时判离线
                    idle_default = 90.0 if has_heartbeat_entity else 0.0
                    idle_stale_minutes = _parse_stale_min(p_cfg.get("idle_stale_minutes"), idle_default)

                    reported_ts_list: list[float] = []
                    for st in (p_raw, sw_raw, en_raw):
                        if _valid(st):
                            ts_v = _ha_state_reported_ts(st)
                            if ts_v is not None:
                                reported_ts_list.append(ts_v)
                    if _valid(ls_raw):
                        ts_ls = _ha_state_reported_ts(ls_raw, allow_state_ts=True)
                        if ts_ls is not None:
                            reported_ts_list.append(ts_ls)
                    freshest_ts = max(reported_ts_list) if reported_ts_list else None
                    freshest_age = max(0.0, now_ts - freshest_ts) if freshest_ts is not None else None
                    last_reported_str = ""
                    last_reported_age = ""
                    if freshest_ts is not None:
                        rep_dt = datetime.fromtimestamp(freshest_ts, tz=TZ_CN)
                        now_cn_dt = datetime.fromtimestamp(now_ts, tz=TZ_CN)
                        last_reported_str = (
                            rep_dt.strftime("%H:%M")
                            if rep_dt.date() == now_cn_dt.date()
                            else rep_dt.strftime("%m-%d %H:%M")
                        )
                        last_reported_age = _format_report_age(freshest_age or 0.0)

                    # 双阈值防僵尸读数：带载 (>= active_above) 超 stale_minutes(默认45分) 或空载/待机/半僵死超 idle_stale_minutes(默认90分) 均判离线
                    is_active_reading = p_num is not None and p_num >= active_above
                    has_readable_state = (p_num is not None) or (sw_state in ("on", "off"))
                    effective_stale_min = stale_minutes if is_active_reading else idle_stale_minutes
                    is_stale = bool(
                        effective_stale_min > 0
                        and has_readable_state
                        and freshest_age is not None
                        and freshest_age >= effective_stale_min * 60.0
                    )
                    if is_stale:
                        state.plug_zero_since.pop(plug_ent_id, None)
                        if plug_ent_id and freshest_ts is not None:
                            _purge_plug_power_after(plug_ent_id, int(freshest_ts) + 60)
                        stale_age_txt = _format_stale_age(freshest_age or 0.0)
                        stale_age_label = f"超 {stale_age_txt}未上报"
                        sub_parts_stale = [stale_age_label]
                        if en_str:
                            sub_parts_stale.append(en_str)
                        stale_warn_reason = "请检查插座供电与网关连接" if warn_off else ""
                        return {
                            "type": "plug",
                            "name": p_name,
                            "short_name": p_short,
                            "configured": True,
                            "has_energy": bool(energy_ent_id),
                            "energy_stats": _get_plug_energy_summary_cached(
                                energy_ent_id,
                                unit_price,
                                month_usage_num,
                                prev_month_usage_num,
                                year_usage_num,
                                today_live_kwh_num=today_live_kwh_num,
                            ) if energy_ent_id else None,
                            "main": "离线",
                            "power_short": "离线",
                            "sub": " · ".join(sub_parts_stale),
                            "energy_short": en_short,
                            "power_w": None,
                            "switch_state": "",
                            "energy_kwh": en_kwh_val,
                            "active_above": round(active_above, 1),
                            "active": False,
                            "warn": warn_off,
                            "warn_short": stale_age_label if warn_off else "",
                            "warn_reason": stale_warn_reason,
                            "stale": True,
                            "offline": True,
                            "last_reported_ts": int(freshest_ts) if freshest_ts is not None else None,
                            "last_reported_str": last_reported_str,
                            "last_reported_age": stale_age_label,
                            "alert_level": "warn" if warn_off else "",
                        }
                    if plug_ent_id and freshest_ts is not None:
                        state.plug_stale_purged.pop(plug_ent_id, None)
                    if p_num is not None and plug_ent_id:
                        _record_plug_power_point(plug_ent_id, p_num)
                    if energy_ent_id and en_kwh_val is not None:
                        _record_plug_energy_reading(energy_ent_id, en_kwh_val)
                    is_working = p_num is not None and p_num >= active_above
                    is_plug_warn = False
                    warn_short = ""
                    warn_reason = ""
                    if warn_above_plug is not None and p_num is not None and p_num >= float(warn_above_plug):
                        is_plug_warn = True
                        warn_short = f"功率过高 ({p_num:.0f}W)"
                        warn_reason = f"实时功率 {p_num:.0f} W 已达阈值 {float(warn_above_plug):.0f} W"
                    if warn_off:
                        if sw_state == "off":
                            is_plug_warn = True
                            warn_short = "开关已关闭"
                            warn_reason = "插座开关处于关闭状态，请检查是否误断电"
                        elif p_num is None and sw_state in ("", "unavailable", "unknown"):
                            is_plug_warn = True
                            warn_short = "插座离线"
                            warn_reason = "未读到功率与开关状态，请检查插座供电或网关连接"
                    if warn_zero_hours > 0 and p_num is not None:
                        if p_num < active_above:
                            zero_since = state.plug_zero_since.setdefault(plug_ent_id, now_ts)
                            zero_elapsed = now_ts - zero_since
                            if zero_elapsed >= warn_zero_hours * 3600.0:
                                is_plug_warn = True
                                if not warn_reason:
                                    warn_short = "持续低功率"
                                    warn_reason = f"功率持续低于 {active_above:g} W 已超 {zero_elapsed / 3600.0:.1f} 小时，请检查是否异常停机"
                        else:
                            state.plug_zero_since.pop(plug_ent_id, None)
                    is_ha_offline = p_num is None and sw_state in ("", "unavailable", "unknown")
                    if is_ha_offline:
                        main_text = "离线"
                        power_short = "离线"
                    elif sw_state == "off" and (p_num is None or p_num < active_above):
                        main_text = "已关闭"
                        power_short = "已关"
                    elif p_num is not None:
                        if p_num >= 10:
                            main_text = f"{int(round(p_num))} W"
                            power_short = f"{int(round(p_num))}W"
                        elif p_num >= 0.05:
                            main_text = f"{p_num:.1f} W"
                            power_short = f"{p_num:.1f}W"
                        else:
                            main_text = "0 W"
                            power_short = "0W"
                    else:
                        main_text = "待机"
                        power_short = "待机"
                    sub_parts_plug: list[str] = []
                    if sw_state == "on":
                        sub_parts_plug.append("通电中" if is_working else "待机中")
                    elif sw_state == "off":
                        sub_parts_plug.append("插座断开")
                    if en_str:
                        sub_parts_plug.append(en_str)
                    return {
                        "type": "plug",
                        "name": p_name,
                        "short_name": p_short,
                        "configured": True,
                        "has_energy": bool(energy_ent_id),
                        "energy_stats": _get_plug_energy_summary_cached(
                            energy_ent_id,
                            unit_price,
                            month_usage_num,
                            prev_month_usage_num,
                            year_usage_num,
                            today_live_kwh_num=today_live_kwh_num,
                        ) if energy_ent_id else None,
                        "main": main_text,
                        "power_short": power_short,
                        "sub": " · ".join(sub_parts_plug) or "功率监测",
                        "energy_short": en_short,
                        "power_w": round(p_num, 1) if p_num is not None else None,
                        "switch_state": sw_state,
                        "energy_kwh": en_kwh_val,
                        "active_above": round(active_above, 1),
                        "active": is_working,
                        "warn": is_plug_warn,
                        "warn_short": warn_short,
                        "warn_reason": warn_reason,
                        "stale": False,
                        "offline": is_ha_offline,
                        "last_reported_ts": int(freshest_ts) if freshest_ts is not None else None,
                        "last_reported_str": last_reported_str,
                        "last_reported_age": last_reported_age,
                        "alert_level": "warn" if is_plug_warn else "",
                    }

                if kind == "plugs":
                    raw_items = [x for x in (dc.get("items") or []) if isinstance(x, dict)][:6]
                    built_items = await asyncio.gather(
                        *[_build_one_plug(item, f"插座 {i + 1}") for i, item in enumerate(raw_items)]
                    )
                    any_active = any(it.get("active") for it in built_items)
                    any_warn = any(it.get("warn") for it in built_items)
                    devices_out.append(
                        {
                            "type": "plugs",
                            "name": name or "智能插座",
                            "items": list(built_items),
                            "active": any_active,
                            "warn": any_warn,
                            "alert_level": "warn" if any_warn else "",
                        }
                    )
                else:
                    devices_out.append(await _build_one_plug(dc, name))
                continue

            # 4) 标准设备卡片（支持主实体 + 模式实体 + 副实体 + 第三指标 + 可选滤芯剩余天数）
            ent_id = str(dc.get("entity", "")).strip()
            mode_ent_id = str(dc.get("mode_entity", "")).strip()
            sub_ent_id = str(dc.get("sub_entity", "")).strip()
            extra_sub_id = str(dc.get("extra_sub_entity", "")).strip()
            sub_days_id = str(dc.get("sub_days_entity", "")).strip()
            extra_sub_days_id = str(dc.get("extra_sub_days_entity", "")).strip()
            st_data, mode_data, sub_data, extra_data, sub_days_data, extra_days_data = await asyncio.gather(
                get_state(ent_id),
                get_state(mode_ent_id),
                get_state(sub_ent_id),
                get_state(extra_sub_id),
                get_state(sub_days_id),
                get_state(extra_sub_days_id),
            )

            raw_s = st_data.get("state") if st_data else None
            attrs = (st_data or {}).get("attributes", {}) or {}
            unit = dc.get("unit") or attrs.get("unit_of_measurement", "")

            if raw_s in (None, "unavailable", "unknown"):
                main_text = "离线"
                active = False
            else:
                state_map = dc.get("state_map") or {
                    "on": "运行中",
                    "off": "待机",
                    "heat": "制热中",
                    "cool": "制冷中",
                    "idle": "待机",
                    "drying": "烘干中",
                    "washing": "洗涤中",
                    "spin": "脱水中",
                    "rinse": "漂洗中",
                }
                mapped = state_map.get(str(raw_s).lower())
                if mapped:
                    main_text = mapped
                else:
                    prefix = str(dc.get("prefix", ""))
                    main_text = f"{prefix}{raw_s}{unit}".strip()
                active = str(raw_s).lower() not in ("off", "idle", "standby", "unavailable")

            mode_badge = ""
            if active and _valid(mode_data):
                mode_badge = str(mode_data["state"]).strip()

            sub_parts: list[str] = []
            sub_items: list[dict[str, Any]] = []
            if _valid(sub_data):
                sub_prefix = str(dc.get("sub_prefix", ""))
                sub_unit = dc.get("sub_unit") or (sub_data.get("attributes") or {}).get(
                    "unit_of_measurement", ""
                )
                sub_parts.append(f"{sub_prefix}{sub_data['state']}{sub_unit}".strip())
                sub_items.append(
                    {
                        "label": sub_prefix.strip() or "指标",
                        "raw": str(sub_data["state"]),
                        "unit": sub_unit,
                    }
                )
            if _valid(extra_data):
                ex_prefix = str(dc.get("extra_sub_prefix", ""))
                ex_unit = dc.get("extra_sub_unit") or (extra_data.get("attributes") or {}).get(
                    "unit_of_measurement", ""
                )
                sub_parts.append(f"{ex_prefix}{extra_data['state']}{ex_unit}".strip())
                sub_items.append(
                    {
                        "label": ex_prefix.strip() or "指标",
                        "raw": str(extra_data["state"]),
                        "unit": ex_unit,
                    }
                )

            sub_text = " · ".join(sub_parts) if sub_parts else str(dc.get("static_sub", ""))

            warn_below = dc.get("warn_below")
            warn_above = dc.get("warn_above")
            is_warn = bool(dc.get("warn", False))
            alert_level = ""
            is_tds_dev = "tds" in str(dc.get("prefix", "")).lower() or "净水" in name
            try:
                num_check = float(sub_data["state"]) if _valid(sub_data) else float(raw_s)
                if warn_below is not None and num_check <= float(warn_below):
                    is_warn = True
                if warn_above is not None and num_check >= float(warn_above):
                    is_warn = True
            except (TypeError, ValueError):
                pass

            # 净水器出水 TDS 专属阶梯告警与水质/脱盐率评估（单次解析复用）
            tds_out_num: float | None = None
            tds_in_num: float | None = None
            purify_rate = ""
            water_grade = ""
            if is_tds_dev and _valid(st_data):
                try:
                    tds_out_num = float(st_data["state"])
                    if tds_out_num >= 30.0:
                        is_warn = True
                        alert_level = "err"
                        water_grade = "超标 (建议换芯)"
                    elif tds_out_num >= 20.0:
                        is_warn = True
                        alert_level = "warn"
                        water_grade = "偏高 (关注滤芯)"
                    elif tds_out_num <= 10.0:
                        water_grade = "极佳 (直饮推荐)"
                    else:
                        water_grade = "良好 (可直饮)"
                    if _valid(sub_data):
                        tds_in_num = float(sub_data["state"])
                        if tds_in_num > 0 and tds_out_num >= 0:
                            rate = max(0.0, min(100.0, (1.0 - tds_out_num / tds_in_num) * 100.0))
                            purify_rate = f"脱盐 {int(round(rate))}%"
                except (TypeError, ValueError):
                    pass

            # 自动提取：1) 双滤芯百分比进度条（含可选剩余天数）；2) 室内空气质量等级
            days_map_raw = [sub_days_data, extra_days_data]
            filters_out: list[dict[str, Any]] = []
            for idx_si, si in enumerate(sub_items):
                if si["unit"] == "%":
                    try:
                        pv = max(0, min(100, int(round(float(si["raw"])))))
                        f_warn = (warn_below is not None and pv <= float(warn_below))
                        d_left: int | None = None
                        d_raw_obj = days_map_raw[idx_si] if idx_si < len(days_map_raw) else None
                        if _valid(d_raw_obj):
                            try:
                                d_left = int(round(float(d_raw_obj["state"])))
                            except (TypeError, ValueError):
                                pass
                        filters_out.append(
                            {
                                "label": si["label"],
                                "pct": pv,
                                "days_left": d_left,
                                "warn": f_warn,
                            }
                        )
                    except ValueError:
                        pass
            if any(f["warn"] for f in filters_out):
                is_warn = True
            if is_warn and not alert_level:
                alert_level = "warn"
            if filters_out and any(f.get("days_left") is not None for f in filters_out):
                sub_text = " · ".join(
                    f"{f['label']} {f['pct']}%" + (f"({f['days_left']}天)" if f.get("days_left") is not None else "")
                    for f in filters_out
                )

            air_grade = ""
            if any("co2" in si["label"].lower() for si in sub_items):
                try:
                    co2_v = float(sub_items[0]["raw"])
                    pm_v = float(sub_items[1]["raw"]) if len(sub_items) > 1 else 0.0
                    if co2_v <= 800 and pm_v <= 35:
                        air_grade = "空气优"
                    elif co2_v <= 1000 and pm_v <= 75:
                        air_grade = "空气良"
                    else:
                        air_grade = "宜通风"
                except ValueError:
                    pass

            detail_filters_out: list[dict[str, Any]] = []
            water_stats: dict[str, Any] | None = None
            df_cfgs = dc.get("detail_filters") or []
            if isinstance(df_cfgs, list) and df_cfgs:
                df_tasks = []
                for dfc in df_cfgs[:6]:
                    df_tasks.append(get_state(str(dfc.get("used_time_entity", "")).strip()))
                    df_tasks.append(get_state(str(dfc.get("used_flow_entity", "")).strip()))
                df_states = await asyncio.gather(*df_tasks)
                role_metrics: dict[str, int | None] = {}
                for idx_f, dfc in enumerate(df_cfgs[:6]):
                    fname = str(dfc.get("name", f"滤芯 {idx_f + 1}")).strip()
                    flow_mode = str(dfc.get("flow_mode", "")).strip().lower()
                    flow_label = str(dfc.get("flow_label", "")).strip() or "制水"
                    flow_role = str(dfc.get("flow_role", "")).strip().lower()
                    t_st = df_states[idx_f * 2]
                    f_st = df_states[idx_f * 2 + 1]
                    hours_val: int | None = None
                    days_val: int | None = None
                    flow_val: int | None = None
                    if _valid(t_st):
                        try:
                            hours_val = int(round(float(t_st["state"])))
                            days_val = int(round(hours_val / 24.0))
                        except (TypeError, ValueError):
                            pass
                    if _valid(f_st):
                        try:
                            flow_val = int(round(float(f_st["state"])))
                        except (TypeError, ValueError):
                            pass
                    if flow_role:
                        role_metrics[flow_role] = flow_val
                    parts_df: list[str] = []
                    if hours_val is not None:
                        parts_df.append(f"已用 {days_val:,} 天 ({hours_val:,}h)")
                    if flow_mode == "unsupported" and (flow_val is None or flow_val == 0):
                        parts_df.append("固件不计流量")
                    elif flow_val is not None:
                        parts_df.append(f"{flow_label} {flow_val:,} L" if flow_val > 0 else "流量 0 L")
                    if parts_df:
                        detail_filters_out.append(
                            {
                                "name": fname,
                                "used_hours": hours_val,
                                "used_days": days_val,
                                "used_flow_l": flow_val,
                                "summary": " · ".join(parts_df),
                            }
                        )
                tap_l = role_metrics.get("tap_total")
                pure_l = role_metrics.get("pure_output")
                if tap_l is not None and tap_l > 0 and pure_l is not None and pure_l >= 0:
                    yield_pct = int(round(min(100.0, max(0.0, (pure_l / tap_l) * 100.0))))
                    water_stats = {
                        "label": "换芯以来水量统计",
                        "summary": f"纯水 {pure_l:,} L · 耗水 {tap_l:,} L · 产水率 {yield_pct}%",
                        "pure_l": pure_l,
                        "tap_l": tap_l,
                        "yield_pct": yield_pct,
                    }

            devices_out.append(
                {
                    "type": "standard",
                    "name": name,
                    "main": main_text,
                    "mode_badge": mode_badge,
                    "air_grade": air_grade,
                    "purify_rate": purify_rate,
                    "water_grade": water_grade,
                    "tds_out": int(round(tds_out_num)) if tds_out_num is not None else None,
                    "tds_in": int(round(tds_in_num)) if tds_in_num is not None else None,
                    "water_stats": water_stats,
                    "filters": filters_out,
                    "detail_filters": detail_filters_out,
                    "sub_items": sub_items,
                    "sub": sub_text or "状态正常",
                    "active": active,
                    "warn": is_warn,
                    "alert_level": alert_level,
                }
            )

        # 尽力提取国网月账单历史属性 + 当期上结算月，签名变化时才写入 SQLite
        try:
            sg_bills_batch: dict[str, tuple[float, float | None]] = {}
            for sg_st in (prev_month_u_raw, month_raw, month_u_raw, year_u_raw):
                extracted = _extract_state_grid_bills_from_attrs(sg_st)
                for b_ym, b_pair in extracted.items():
                    prev_b = sg_bills_batch.get(b_ym)
                    if prev_b is None or (prev_b[1] is None and b_pair[1] is not None):
                        sg_bills_batch[b_ym] = b_pair
            if prev_month_usage_num is not None and prev_month_usage_num > 0:
                settled_ym: str | None = None
                for st_cand in (prev_month_u_raw, month_raw):
                    attrs_cand = (st_cand or {}).get("attributes") or {}
                    for m_key in ("latest_bill_month", "latest_month", "bill_month", "month", "date", "month_date"):
                        settled_ym = _normalize_ym_str(attrs_cand.get(m_key))
                        if settled_ym:
                            break
                    if settled_ym:
                        break
                if not settled_ym:
                    settled_ym = _prev_month_ym(datetime.now(TZ_CN))
                sg_bills_batch[settled_ym] = (round(prev_month_usage_num, 2), round(month_charge_num, 2) if month_charge_num is not None else None)
            if sg_bills_batch:
                sig = tuple(sorted((ym, round(k, 2), round(c, 2) if c is not None else None) for ym, (k, c) in sg_bills_batch.items()))
                if sig != state.home_bills_sig:
                    _record_state_grid_monthly_bills(sg_bills_batch)
                    state.home_bills_sig = sig
        except Exception as exc:
            logger.debug("提取国网月账单失败: %s", exc)

        state.cache["home_assistant"] = {
            "status": "ok",
            "power_w": power_val,
            "power_history": power_hist,
            "voltage_v": voltage_v,
            "current_a": current_a,
            "today_cost": today_cost,
            "today_live_kwh": today_live_kwh,
            "today_live_kwh_num": today_live_kwh_num,
            "today_live_cost": today_live_cost,
            "yesterday_live_kwh": yesterday_live_kwh,
            "yesterday_live_cost": yesterday_live_cost,
            "sg_daily_kwh": sg_daily_kwh,
            "sg_daily_date": sg_daily_date,
            "unit_price": f"¥{unit_price:.3f}/度",
            "unit_price_num": round(float(unit_price), 4),
            "ep_cost_reset": ep_cost_reset,
            "account_balance": balance_str,
            "balance_num": balance_num,
            "energy_label": energy_label,
            "energy_today_kwh": energy_val,
            "month_usage_kwh": month_usage_kwh,
            "prev_month_usage_kwh": prev_month_usage_kwh,
            "year_usage_kwh": year_usage_kwh,
            "month_usage_num": month_usage_num,
            "prev_month_usage_num": prev_month_usage_num,
            "year_usage_num": year_usage_num,
            "year_billing_year": year_billing_year,
            "month_charge_num": month_charge_num,
            "year_charge_num": year_charge_num,
            "month_short": month_short,
            "year_charge_short": year_charge_short,
            "pf": pf_val,
            "freq_hz": freq_hz,
            "apparent_va": apparent_va,
            "reactive_var": reactive_var,
            "total_ep_kwh": total_ep_kwh,
            "meter_chip_temp": meter_chip_temp,
            "meter_chip_temp_c": meter_chip_temp_c,
            "meter_chip_temp_level": meter_chip_temp_level,
            "meter_wifi_signal": meter_wifi_signal,
            "meter_wifi_dbm": meter_wifi_dbm,
            "meter_wifi_level": meter_wifi_level,
            "meter_uptime": meter_uptime,
            "devices": devices_out,
        }

        # 复用已拉取的 HA states_map 自动提取 QNAP 官方集成传感器（零额外 HTTP 请求）
        qnap_metrics = _extract_qnap_ha_metrics(states_map, ha_cfg.get("qnap") or {})
        if qnap_metrics:
            state.nas_ha_metrics = qnap_metrics
            _apply_qnap_ha_to_servers()

        # 复用已拉取的 HA states_map 自动提取九号 V30C 电动车实时数据（动态耗电系数 5 分钟缓存同步自九号看板）
        sc_cfg = ha_cfg.get("scooter") or {}
        await _refresh_scooter_dynamic_ref(sc_cfg)
        scooter_data = _extract_scooter_ha_metrics(states_map, sc_cfg)
        if scooter_data:
            state.cache["scooter"] = scooter_data

        weather_ent = str(ha_cfg.get("weather_entity", "")).strip()
        if weather_ent:
            w_data = await get_state(weather_ent)
            if _valid(w_data):
                w_attrs = w_data.get("attributes") or {}
                city = str((state.config.get("weather") or {}).get("city", "武汉"))
                state.cache["weather"].update(
                    {
                        "status": "ok",
                        "city": city,
                        "temp": str(int(round(float(w_attrs.get("temperature", 0)))))
                        if w_attrs.get("temperature") is not None
                        else "--",
                        "condition": str(w_data.get("state")),
                        "humidity": str(w_attrs.get("humidity", "--")),
                    }
                )
    except Exception as exc:
        logger.warning("Home Assistant 聚合失败: %s", exc)
        state.cache["home_assistant"]["status"] = "error"


# =============================================================================
# 2.5 九号 V30C 电动车实时状态（复用 HA states_map，零额外请求）
# =============================================================================
_SCOOTER_IMG_CACHE: dict[str, Any] = {"ts": 0.0, "bytes": b"", "ctype": "image/png", "url": ""}
_SCOOTER_REF_CACHE: dict[str, Any] = {
    "attempt_ts": 0.0,
    "ref_pct_per_km": None,
    "safe_reserve_pct": None,
    "source": "config",
}
_SCOOTER_REF_TTL_SEC = 300.0
_SCOOTER_REF_RETRY_SEC = 60.0


async def _refresh_scooter_dynamic_ref(sc_cfg: dict[str, Any] | None = None) -> None:
    """从九号 V30C 看板 /api/live 同步动态冬季耗电系数与补电保护线（5分钟缓存，直连绕代理，失败保留旧值/回落配置）。"""
    cfg = sc_cfg or {}
    if cfg.get("enabled") is False:
        return
    now = time.monotonic()
    has_val = _SCOOTER_REF_CACHE["ref_pct_per_km"] is not None
    ttl = _SCOOTER_REF_TTL_SEC if has_val else _SCOOTER_REF_RETRY_SEC
    if _SCOOTER_REF_CACHE["attempt_ts"] > 0 and (now - _SCOOTER_REF_CACHE["attempt_ts"]) < ttl:
        return

    base_url = str(cfg.get("lan_url") or cfg.get("dashboard_url") or cfg.get("url") or "http://192.168.2.20:8100").strip().rstrip("/")
    if not (base_url.startswith("http://") or base_url.startswith("https://")):
        return

    _SCOOTER_REF_CACHE["attempt_ts"] = now
    try:
        async with httpx.AsyncClient(trust_env=False, timeout=2.5) as local_client:
            resp = await local_client.get(f"{base_url}/api/live")
            if resp.status_code != 200:
                return
            payload = resp.json()
            if not isinstance(payload, dict):
                return
            raw_pkm = payload.get("ref_pct_per_km")
            if raw_pkm is not None:
                pkm = float(raw_pkm)
                if 0.3 <= pkm <= 20.0:
                    _SCOOTER_REF_CACHE["ref_pct_per_km"] = round(pkm, 2)
                    _SCOOTER_REF_CACHE["source"] = "ninebot_api"
            raw_res = payload.get("safe_reserve_pct")
            if raw_res is not None:
                res = int(round(float(raw_res)))
                if 0 <= res <= 80:
                    _SCOOTER_REF_CACHE["safe_reserve_pct"] = res
    except Exception as exc:
        logger.debug("同步九号看板动态耗电系数失败（保留缓存/回落配置）: %s", exc)


def _extract_scooter_ha_metrics(
    states_map: dict[str, dict[str, Any]] | None,
    sc_cfg: dict[str, Any] | None = None,
) -> dict[str, Any] | None:
    if not states_map:
        return None
    cfg = sc_cfg or {}
    if cfg.get("enabled") is False:
        return None

    prefix = str(cfg.get("entity_prefix", "")).strip()
    if not prefix:
        for eid in states_map:
            if "ninebot_emoped_v30c" in eid and eid.startswith("sensor.") and eid.endswith("_battery"):
                prefix = eid[len("sensor."):-len("_battery")]
                break
    if not prefix:
        for eid, st in states_map.items():
            fn = str((st.get("attributes") or {}).get("friendly_name", ""))
            if eid.startswith("sensor.") and eid.endswith("_battery") and ("V30C" in fn.upper() or "遛弯专用" in fn):
                prefix = eid[len("sensor."):-len("_battery")]
                break
    if not prefix:
        return None

    def _get(domain: str, suffix: str) -> dict[str, Any] | None:
        return states_map.get(f"{domain}.{prefix}_{suffix}")

    def _num(st: dict[str, Any] | None, ndigits: int | None = None) -> float | None:
        if not st:
            return None
        raw = st.get("state")
        if raw in (None, "", "unknown", "unavailable"):
            return None
        try:
            v = float(raw)
            return round(v, ndigits) if ndigits is not None else v
        except (TypeError, ValueError):
            return None

    batt_st = _get("sensor", "battery")
    volt_st = _get("sensor", "bms_voltage")
    temp_st = _get("sensor", "batt_temp")
    chg_st = _get("binary_sensor", "charging")
    lock_st = _get("lock", "vehicle_lock")
    acc_st = _get("sensor", "acc")
    trk_st = _get("device_tracker", "location")
    ride_ev = _get("event", "ride")

    batt_val = _num(batt_st, 0)
    batt_pct = int(round(batt_val)) if batt_val is not None else None
    voltage_v = _num(volt_st, 1)
    batt_temp_c = _num(temp_st, 1)
    charging = bool(chg_st and chg_st.get("state") == "on")
    lock_raw = str(lock_st.get("state") or "") if lock_st else ""
    locked = (lock_raw == "locked") if lock_raw in ("locked", "unlocked") else None
    acc = str(acc_st.get("state") or "") if acc_st else ""

    dyn_res = _SCOOTER_REF_CACHE.get("safe_reserve_pct")
    dyn_pkm = _SCOOTER_REF_CACHE.get("ref_pct_per_km")
    safe_reserve = int(dyn_res) if dyn_res is not None else int(cfg.get("safe_reserve_pct", 25))
    winter_pkm = float(dyn_pkm) if dyn_pkm is not None else float(cfg.get("winter_pct_per_km", 2.15))
    range_ref_source = str(_SCOOTER_REF_CACHE.get("source") or "config") if dyn_pkm is not None else "config"
    warn_pct = int(cfg.get("battery_warn_pct", 30))
    safe_range_km = (
        round(max(0.0, batt_pct - safe_reserve) / winter_pkm, 1)
        if (batt_pct is not None and winter_pkm > 0)
        else None
    )

    if charging:
        status_text, status_level = "充电中", "charging"
    elif acc == "on":
        status_text, status_level = "骑行中", "riding"
    elif batt_pct is not None and batt_pct <= safe_reserve:
        status_text, status_level = "急需补电", "warn"
    elif batt_pct is not None and batt_pct <= warn_pct:
        status_text, status_level = "低电量", "warn"
    elif locked is True:
        status_text, status_level = "已锁车", "ok"
    elif locked is False:
        status_text, status_level = "未锁车", "warn"
    else:
        status_text, status_level = "在线", "ok"

    if charging:
        advice = "正在充电中，跳绿灯后建议保持 30–60 分钟浮充均衡。"
    elif batt_pct is None:
        advice = "暂未获取到实时电量。"
    elif batt_pct <= safe_reserve:
        advice = f"电量已触及 {safe_reserve}% 铅酸保护线，建议尽快补电。"
    elif batt_pct <= warn_pct:
        advice = f"接近补电线，至 {safe_reserve}% 稳妥可用约 {safe_range_km} km，今日宜补电。"
    elif batt_pct >= 95:
        advice = "电量充沛；充后首趟因铅酸浮电回落常扣电 13%–18%，属正常现象。"
    else:
        advice = f"60V 22Ah 冬季实测 {winter_pkm:.2f}%/km，至 {safe_reserve}% 稳妥可用约 {safe_range_km} km。"

    # 最近更新时间
    ts_list: list[float] = []
    for s_obj in (batt_st, volt_st, chg_st, lock_st, acc_st):
        if isinstance(s_obj, dict):
            for k in ("last_updated", "last_changed"):
                tsv = _parse_iso_ts(s_obj.get(k))
                if tsv is not None:
                    ts_list.append(tsv)
                    break
    updated_age = ""
    if ts_list:
        age_sec = max(0.0, time.time() - max(ts_list))
        updated_age = "刚刚" if age_sec < 60 else f"{_format_stale_age(age_sec)}前"

    # 最近一趟行程
    r_attrs = (ride_ev.get("attributes") or {}) if ride_ev else {}
    r_st_ts = _parse_iso_ts(r_attrs.get("start_time"))
    r_ed_ts = _parse_iso_ts(r_attrs.get("end_time"))
    last_dur_h = _num(_get("sensor", "last_ride_duration"))
    last_ride = {
        "date": datetime.fromtimestamp(r_ed_ts, tz=TZ_CN).strftime("%m-%d") if r_ed_ts else "",
        "time_range": (
            f"{datetime.fromtimestamp(r_st_ts, tz=TZ_CN).strftime('%H:%M')}–"
            f"{datetime.fromtimestamp(r_ed_ts, tz=TZ_CN).strftime('%H:%M')}"
            if (r_st_ts and r_ed_ts)
            else ""
        ),
        "distance_km": _num(_get("sensor", "last_mileage"), 2),
        "duration_min": int(round(last_dur_h * 60.0)) if last_dur_h is not None else None,
        "avg_speed_kmh": _num(_get("sensor", "last_ride_average_speed"), 1),
        "max_speed_kmh": _num(_get("sensor", "last_ride_max_speed"), 1),
    }

    img_url = str(((trk_st or {}).get("attributes") or {}).get("entity_picture", "")).strip()
    dash_url = str(cfg.get("dashboard_url") or cfg.get("url") or "http://192.168.2.20:8100").rstrip("/")
    lan_url = str(cfg.get("lan_url") or dash_url).rstrip("/")
    display_name = str(cfg.get("name") or "九号 V30C").strip()

    today_cnt = _num(_get("sensor", "today_ride_count"))
    yest_cnt = _num(_get("sensor", "yesterday_ride_count"))
    mon_cnt = _num(_get("sensor", "month_ride_count"))

    return {
        "status": "ok",
        "name": display_name,
        "battery_spec": "60V 22Ah 铅酸 (6-DZF-22)",
        "battery_pct": batt_pct,
        "voltage_v": voltage_v,
        "batt_temp_c": batt_temp_c,
        "charging": charging,
        "locked": locked,
        "acc": acc,
        "status_text": status_text,
        "status_level": status_level,
        "safe_range_km": safe_range_km,
        "range_ref_source": range_ref_source,
        "endurance_km": _num(_get("sensor", "endurance"), 1),
        "safe_reserve_pct": safe_reserve,
        "winter_pct_per_km": winter_pkm,
        "today_mileage_km": _num(_get("sensor", "today_mileage"), 1),
        "today_ride_count": int(round(today_cnt)) if today_cnt is not None else None,
        "yesterday_mileage_km": _num(_get("sensor", "yesterday_mileage"), 1),
        "yesterday_ride_count": int(round(yest_cnt)) if yest_cnt is not None else None,
        "month_mileage_km": _num(_get("sensor", "month_mileage"), 1),
        "month_ride_count": int(round(mon_cnt)) if mon_cnt is not None else None,
        "last_ride": last_ride,
        "advice": advice,
        "image_url": img_url,
        "has_image": bool(img_url),
        "updated_age": updated_age,
        "url": dash_url,
        "lan_url": lan_url,
    }


# =============================================================================
# 3. 天气：Open-Meteo 免费免 Key（实时天气 + 日出日落 + 未来3天趋势 + 明日助眠预报）
# =============================================================================
_WEEKDAY_SHORT = ("周一", "周二", "周三", "周四", "周五", "周六", "周日")


def _uv_level(uv: float | None) -> str:
    if uv is None:
        return ""
    if uv < 3:
        return "弱"
    if uv < 6:
        return "中等"
    if uv < 8:
        return "较强"
    if uv < 11:
        return "很强"
    return "极强"


def _b64url(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def _build_qweather_jwt(
    project_id: str,
    credential_id: str,
    private_key_pem: str,
    developer_id: str = "",
) -> str:
    """使用 Ed25519 私钥签发符合和风天气最新规范的 EdDSA JWT（含 iss 开发者ID 与 sub 项目ID）"""
    from cryptography.hazmat.primitives.serialization import load_pem_private_key

    now_i = int(time.time())
    header = {"alg": "EdDSA", "kid": credential_id}
    payload: dict[str, Any] = {}
    if developer_id:
        payload["iss"] = developer_id
    payload["sub"] = project_id
    payload["iat"] = now_i - 30
    payload["exp"] = now_i + 900
    signing_input = (
        f"{_b64url(json.dumps(header, separators=(',', ':')).encode('utf-8'))}."
        f"{_b64url(json.dumps(payload, separators=(',', ':')).encode('utf-8'))}"
    )
    key = load_pem_private_key(private_key_pem.encode("utf-8"), password=None)
    sig = key.sign(signing_input.encode("ascii"))
    return f"{signing_input}.{_b64url(sig)}"


def _load_qweather_private_key(q_cfg: dict[str, Any]) -> str:
    pem_inline = str(q_cfg.get("private_key_pem", "") or "").strip()
    if pem_inline and "BEGIN PRIVATE KEY" in pem_inline:
        return pem_inline
    pem_path_raw = str(q_cfg.get("private_key_path", "") or "").strip()
    if pem_path_raw:
        p = Path(pem_path_raw)
        if not p.is_absolute():
            p = CONFIG_PATH.parent / pem_path_raw
        if p.is_file():
            return p.read_text(encoding="utf-8").strip()
    return ""


def _qweather_quota_path(q_cfg: dict[str, Any]) -> Path:
    custom = str(q_cfg.get("quota_file", "") or "").strip()
    if custom:
        return Path(custom)
    target = DATA_DIR / "qweather_quota.json"
    legacy = Path("/tmp/boe_qweather_quota.json")
    if (not target.is_file()) and legacy.is_file() and target != legacy:
        try:
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(legacy.read_text(encoding="utf-8"), encoding="utf-8")
        except Exception:
            pass
    return target


def _qweather_load_quota(q_cfg: dict[str, Any]) -> tuple[str, int]:
    cur_month = datetime.now(TZ_CN).strftime("%Y-%m")
    if state.qweather_month == cur_month and state.qweather_month_count > 0:
        return cur_month, state.qweather_month_count
    p = _qweather_quota_path(q_cfg)
    if p.is_file():
        try:
            obj = json.loads(p.read_text(encoding="utf-8"))
            if str(obj.get("month", "")) == cur_month:
                cnt = max(0, int(obj.get("count", 0)))
                state.qweather_month = cur_month
                state.qweather_month_count = cnt
                return cur_month, cnt
        except Exception:
            pass
    if state.qweather_month != cur_month:
        state.qweather_month = cur_month
        state.qweather_month_count = 0
    return cur_month, state.qweather_month_count


def _qweather_save_quota(q_cfg: dict[str, Any], month: str, count: int) -> None:
    p = _qweather_quota_path(q_cfg)
    try:
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(
            json.dumps(
                {
                    "month": month,
                    "count": count,
                    "updated_at": datetime.now(TZ_CN).isoformat(timespec="seconds"),
                },
                ensure_ascii=False,
            ),
            encoding="utf-8",
        )
    except Exception:
        pass


def _qweather_try_acquire(q_cfg: dict[str, Any]) -> tuple[bool, str]:
    """三重防超限闸门：1) 月度硬熔断(默认45,000/50,000) 2) 60秒滑动窗口限流(默认4次/分) 3) 异常冷却"""
    now_t = time.time()
    if now_t < state.qweather_error_until:
        left = int(state.qweather_error_until - now_t)
        return False, f"异常退避冷却中（剩 {left}s）"

    monthly_limit = max(100, min(49000, int(q_cfg.get("monthly_limit", 45000))))
    month, used = _qweather_load_quota(q_cfg)
    if used >= monthly_limit:
        state.qweather_circuit_open = True
        return False, f"月度额度硬熔断已触发 ({used}/{monthly_limit})"
    state.qweather_circuit_open = False

    max_per_min = max(1, min(10, int(q_cfg.get("rate_limit_per_min", 4))))
    while state.qweather_rate_ts and (now_t - state.qweather_rate_ts[0]) > 60.0:
        state.qweather_rate_ts.popleft()
    if len(state.qweather_rate_ts) >= max_per_min:
        return False, f"触发单分钟防刷限流 ({len(state.qweather_rate_ts)}/{max_per_min})"

    state.qweather_rate_ts.append(now_t)
    state.qweather_month = month
    state.qweather_month_count = used + 1
    _qweather_save_quota(q_cfg, month, state.qweather_month_count)
    return True, ""


async def _qw_guarded_get(
    client: httpx.AsyncClient,
    q_cfg: dict[str, Any],
    url: str,
    params: dict[str, Any],
    headers: dict[str, str],
    timeout: float = 6.0,
) -> httpx.Response | None:
    ok, reason = _qweather_try_acquire(q_cfg)
    if not ok:
        state.qweather_last_error = reason
        logger.warning("和风天气请求被防超限闸门拦截: %s", reason)
        return None
    return await client.get(url, params=params, headers=headers, timeout=timeout)


def _wind_dir_cn(deg: float | int | None) -> str:
    if deg is None:
        return ""
    dirs = ["北风", "东北风", "东风", "东南风", "南风", "西南风", "西风", "西北风"]
    try:
        idx = int((float(deg) + 22.5) // 45) % 8
        return dirs[idx]
    except (TypeError, ValueError):
        return ""


def _wind_scale_cn(kmh: float | int | None) -> str:
    if kmh is None:
        return ""
    try:
        v = float(kmh)
    except (TypeError, ValueError):
        return ""
    # 蒲福风级 km/h 阈值
    thresholds = [1, 6, 12, 20, 29, 39, 50, 62, 75, 89, 103, 118]
    lvl = 0
    for i, th in enumerate(thresholds):
        if v >= th:
            lvl = i + 1
        else:
            break
    return f"{lvl} 级"


def _fmt_day_label_7d(idx: int, iso_date: str) -> tuple[str, str]:
    short_date = iso_date[5:10].replace("-", "/") if len(iso_date) >= 10 else ""
    if idx == 0:
        return "今天", short_date
    if idx == 1:
        return "明天", short_date
    try:
        dt_obj = date.fromisoformat(iso_date[:10])
        return _WEEKDAY_SHORT[dt_obj.weekday()], short_date
    except Exception:
        return f"第 {idx + 1} 天", short_date


async def _fetch_qweather(
    client: httpx.AsyncClient, w_cfg: dict[str, Any], city: str, lat: float, lon: float
) -> bool:
    """和风天气（QWeather）优先采集：Ed25519 JWT + 三重防超限保护（分级强缓存 / 月度硬熔断 / 单分限流与退避）"""
    q_cfg = w_cfg.get("qweather") or {}
    if not isinstance(q_cfg, dict) or q_cfg.get("enabled") is False:
        return False

    raw_host = str(q_cfg.get("api_host", "") or "").strip().rstrip("/")
    if not raw_host or "YOUR_" in raw_host:
        return False
    base_url = raw_host if raw_host.startswith(("http://", "https://")) else f"https://{raw_host}"

    developer_id = str(q_cfg.get("developer_id", "") or q_cfg.get("iss", "") or "").strip()
    if "YOUR_" in developer_id:
        developer_id = ""
    project_id = str(q_cfg.get("project_id", "") or "").strip()
    credential_id = str(q_cfg.get("credential_id", "") or "").strip()
    api_key = str(q_cfg.get("api_key", "") or "").strip()
    private_key_pem = _load_qweather_private_key(q_cfg)

    headers = {"Accept": "application/json", "Accept-Encoding": "gzip"}
    if project_id and credential_id and private_key_pem and "YOUR_" not in project_id and "YOUR_" not in credential_id:
        try:
            jwt_tok = _build_qweather_jwt(project_id, credential_id, private_key_pem, developer_id=developer_id)
            headers["Authorization"] = f"Bearer {jwt_tok}"
        except Exception as exc:
            state.qweather_last_error = f"JWT 签发失败: {exc}"
            logger.warning("和风天气 JWT 签发失败: %s", exc)
            return False
    elif api_key and "YOUR_" not in api_key:
        headers["X-QW-Api-Key"] = api_key
    else:
        return False

    location = str(q_cfg.get("location", "") or "").strip() or f"{lon:.2f},{lat:.2f}"
    loc_key = f"{location}|{lat:.2f},{lon:.2f}"
    now_t = time.time()

    # 强制分级缓存下限：实况/AQI >= 15分钟(默认20分钟)，预报 >= 1小时(默认2小时)
    now_ttl = max(900, int(q_cfg.get("now_cache_seconds", 1200)))
    daily_ttl = max(3600, int(q_cfg.get("daily_cache_seconds", 7200)))
    err_cooldown = max(120, int(q_cfg.get("error_cooldown_seconds", 300)))

    same_loc = (state.qweather_loc_key == loc_key) and (state.cache["weather"].get("source") == "qweather")
    need_now = (not same_loc) or (now_t - state.qweather_now_ts >= now_ttl)
    need_daily = (not same_loc) or (now_t - state.qweather_daily_ts >= daily_ttl)
    need_hourly = (not same_loc) or (now_t - state.qweather_hourly_ts >= daily_ttl)

    # 命中本地缓存，零外部请求直接返回
    if not need_now and not need_daily and not need_hourly:
        return True

    # 若触发月度硬熔断或异常冷却：已有和风缓存则继续服务缓存，无缓存时回退 Open-Meteo
    monthly_limit = max(100, min(49000, int(q_cfg.get("monthly_limit", 45000))))
    _, used_cnt = _qweather_load_quota(q_cfg)
    if used_cnt >= monthly_limit:
        state.qweather_circuit_open = True
        state.qweather_last_error = f"月度额度硬熔断 ({used_cnt}/{monthly_limit})"
        return same_loc
    if now_t < state.qweather_error_until:
        return same_loc

    try:
        r_now: httpx.Response | None = None
        r_daily: httpx.Response | None = None
        r_air_v1: httpx.Response | None = None

        if need_now:
            r_now = await _qw_guarded_get(
                client, q_cfg, f"{base_url}/v7/weather/now", {"location": location, "lang": "zh"}, headers
            )
            if r_now is None or r_now.status_code != 200:
                code_msg = r_now.status_code if isinstance(r_now, httpx.Response) else (state.qweather_last_error or "blocked")
                detail = ""
                if isinstance(r_now, httpx.Response):
                    try:
                        ej = r_now.json()
                        if isinstance(ej, dict):
                            err_obj = ej.get("error") if isinstance(ej.get("error"), dict) else ej
                            detail = str(err_obj.get("detail") or err_obj.get("title") or "").strip()
                    except Exception:
                        detail = (r_now.text or "").strip()[:120]
                    if r_now.status_code == 401 and not developer_id:
                        detail = f"{detail} | 缺少 developer_id(iss)" if detail else "缺少 developer_id(iss)"
                state.qweather_last_error = f"/v7/weather/now 失败 ({code_msg})" + (f": {detail}" if detail else "")
                state.qweather_error_until = time.time() + err_cooldown
                logger.warning("和风天气请求失败: %s，进入 %ds 冷却", state.qweather_last_error, err_cooldown)
                return same_loc
            now_j = r_now.json() or {}
            if str(now_j.get("code", "")) != "200":
                state.qweather_last_error = f"和风返回码 {now_j.get('code')}"
                state.qweather_error_until = time.time() + err_cooldown
                logger.warning("和风天气状态异常: %s，进入 %ds 冷却", state.qweather_last_error, err_cooldown)
                return same_loc
            cur = now_j.get("now") or {}
            temp = str(cur.get("temp", "--"))
            feels_like = str(cur.get("feelsLike", temp))
            cond = str(cur.get("text", "多云"))
            hum = str(cur.get("humidity", "--"))
            w_dir = str(cur.get("windDir") or "").strip()
            w_sc = str(cur.get("windScale") or "").strip()
            wind_text = f"{w_dir} {w_sc} 级".strip() if (w_dir or w_sc) else ""
            wind_speed = f"{cur['windSpeed']} km/h" if cur.get("windSpeed") not in (None, "") else ""
            pressure = f"{cur['pressure']} hPa" if cur.get("pressure") not in (None, "") else ""
            visibility = f"{cur['vis']} km" if cur.get("vis") not in (None, "") else ""
            r_air_v1 = await _qw_guarded_get(
                client, q_cfg, f"{base_url}/airquality/v1/current/{lat:.2f}/{lon:.2f}", {"lang": "zh"}, headers
            )
        else:
            temp = str(state.cache["weather"].get("temp", "--"))
            feels_like = str(state.cache["weather"].get("feels_like", "--"))
            cond = str(state.cache["weather"].get("condition", "多云"))
            hum = str(state.cache["weather"].get("humidity", "--"))
            wind_text = str(state.cache["weather"].get("wind_text", ""))
            wind_speed = str(state.cache["weather"].get("wind_speed", ""))
            pressure = str(state.cache["weather"].get("pressure", ""))
            visibility = str(state.cache["weather"].get("visibility", ""))

        uv_index = state.cache["weather"].get("uv_index")
        uv_label = state.cache["weather"].get("uv_label", "")
        today_precip_prob = state.cache["weather"].get("today_precip_prob")
        sunrise = state.cache["weather"].get("sunrise", "--:--")
        sunset = state.cache["weather"].get("sunset", "--:--")
        today_min = state.cache["weather"].get("today_min", "--")
        today_max = state.cache["weather"].get("today_max", "--")
        forecast_out = state.cache["weather"].get("forecast", [])
        hourly_24h = state.cache["weather"].get("hourly_24h", [])
        daily_7d = state.cache["weather"].get("daily_7d", [])
        tomorrow = state.cache["weather"].get("tomorrow", {})

        if need_daily:
            r_daily = await _qw_guarded_get(
                client, q_cfg, f"{base_url}/v7/weather/7d", {"location": location, "lang": "zh"}, headers
            )
        if isinstance(r_daily, httpx.Response) and r_daily.status_code == 200:
            dj = r_daily.json() or {}
            days = dj.get("daily") or []
            if days:
                d0 = days[0]
                if d0.get("uvIndex") not in (None, ""):
                    try:
                        uv_v = float(d0["uvIndex"])
                        uv_index = int(round(uv_v))
                        uv_label = _uv_level(uv_v)
                    except ValueError:
                        pass
                sunrise = str(d0.get("sunrise") or sunrise)[:5]
                sunset = str(d0.get("sunset") or sunset)[:5]
                today_min = str(d0.get("tempMin", today_min))
                today_max = str(d0.get("tempMax", today_max))
                try:
                    p0_mm = float(d0.get("precip") or 0)
                except (TypeError, ValueError):
                    p0_mm = 0.0
                d0_txt = str(d0.get("textDay") or "")
                today_precip_prob = 80 if p0_mm >= 2.0 else (50 if (p0_mm > 0 or "雨" in d0_txt or "雪" in d0_txt) else 0)

                fc_list: list[dict[str, Any]] = []
                d7_list: list[dict[str, Any]] = []
                for idx in range(min(7, len(days))):
                    di = days[idx]
                    fx_date = str(di.get("fxDate", ""))
                    c_txt = str(di.get("textDay") or "多云")
                    mn = str(di.get("tempMin", "--"))
                    mx = str(di.get("tempMax", "--"))
                    precip_mm = 0.0
                    try:
                        precip_mm = float(di.get("precip") or 0)
                    except (TypeError, ValueError):
                        pass
                    pr_pct = 80 if precip_mm >= 2.0 else (50 if (precip_mm > 0 or "雨" in c_txt or "雪" in c_txt) else 0)
                    d_lbl7, d_short = _fmt_day_label_7d(idx, fx_date)
                    uv_di = None
                    if di.get("uvIndex") not in (None, ""):
                        try:
                            uv_di = int(round(float(di["uvIndex"])))
                        except (TypeError, ValueError):
                            pass
                    d7_list.append(
                        {
                            "label": d_lbl7,
                            "date": d_short,
                            "condition": c_txt,
                            "temp_min": mn,
                            "temp_max": mx,
                            "precip_prob": pr_pct,
                            "uv_index": uv_di,
                            "sunrise": str(di.get("sunrise") or "")[:5],
                            "sunset": str(di.get("sunset") or "")[:5],
                        }
                    )
                    if 1 <= idx <= 3:
                        if idx == 1:
                            day_label = "明"
                        elif idx == 2:
                            day_label = "后"
                        else:
                            day_label = d_lbl7
                        fc_list.append(
                            {
                                "label": day_label,
                                "condition": c_txt,
                                "temp_min": mn,
                                "temp_max": mx,
                                "precip_prob": pr_pct,
                            }
                        )
                if fc_list:
                    forecast_out = fc_list
                if d7_list:
                    daily_7d = d7_list
                if len(days) >= 2:
                    d1 = days[1]
                    tm_cond = str(d1.get("textDay") or "多云")
                    try:
                        tm_min_i = int(round(float(d1["tempMin"])))
                    except (TypeError, ValueError, KeyError):
                        tm_min_i = None
                    try:
                        tm_max_i = int(round(float(d1["tempMax"])))
                    except (TypeError, ValueError, KeyError):
                        tm_max_i = None
                    tm_pr = fc_list[0]["precip_prob"] if fc_list else 0
                    tomorrow = {
                        "condition": tm_cond,
                        "temp_min": str(tm_min_i) if tm_min_i is not None else "--",
                        "temp_max": str(tm_max_i) if tm_max_i is not None else "--",
                        "precip_prob": str(tm_pr),
                        "tip": build_tomorrow_tip(tm_min_i, tm_max_i, tm_pr),
                    }
                state.qweather_daily_ts = now_t

        if need_hourly:
            r_hourly = await _qw_guarded_get(
                client, q_cfg, f"{base_url}/v7/weather/24h", {"location": location, "lang": "zh"}, headers
            )
            if isinstance(r_hourly, httpx.Response) and r_hourly.status_code == 200:
                hj = r_hourly.json() or {}
                hrs = hj.get("hourly") or []
                h_out: list[dict[str, Any]] = []
                today_iso = datetime.now(TZ_CN).strftime("%Y-%m-%d")
                today_pops: list[int] = []
                for idx_h, hi in enumerate(hrs[:24]):
                    fx_t = str(hi.get("fxTime") or "")
                    hhmm = fx_t[11:16] if len(fx_t) >= 16 else f"+{idx_h}h"
                    day_prefix = "今天 " if fx_t.startswith(today_iso) else "明日 "
                    t_v = None
                    try:
                        t_v = int(round(float(hi.get("temp"))))
                    except (TypeError, ValueError):
                        pass
                    pop_v = 0
                    try:
                        pop_v = int(round(float(hi.get("pop") or 0)))
                    except (TypeError, ValueError):
                        pass
                    if fx_t.startswith(today_iso):
                        today_pops.append(pop_v)
                    w_str = f"{hi.get('windDir', '')} {hi.get('windScale', '')} 级".strip() if hi.get("windScale") else ""
                    h_out.append(
                        {
                            "time": "现在" if idx_h == 0 else hhmm,
                            "full_time": day_prefix + hhmm,
                            "temp": t_v,
                            "condition": str(hi.get("text") or "多云"),
                            "precip_prob": pop_v,
                            "wind": w_str,
                        }
                    )
                if h_out:
                    hourly_24h = h_out
                    if today_pops:
                        today_precip_prob = max(today_pops)
                        if daily_7d:
                            daily_7d[0]["precip_prob"] = today_precip_prob
                state.qweather_hourly_ts = now_t

        pm25 = str(state.cache["weather"].get("pm25", "--")) if not need_now else "--"
        if need_now:
            if isinstance(r_air_v1, httpx.Response) and r_air_v1.status_code == 200:
                aj = r_air_v1.json() or {}
                for pol in aj.get("pollutants") or []:
                    if str(pol.get("code", "")).lower() in ("pm2p5", "pm2.5", "pm25"):
                        conc = (pol.get("concentration") or {}).get("value")
                        if conc is not None:
                            pm25 = str(int(round(float(conc))))
                            break
            if pm25 == "--":
                try:
                    r_air_v7 = await _qw_guarded_get(
                        client, q_cfg, f"{base_url}/v7/air/now", {"location": location, "lang": "zh"}, headers, timeout=4.0
                    )
                    if isinstance(r_air_v7, httpx.Response) and r_air_v7.status_code == 200:
                        a7 = (r_air_v7.json() or {}).get("now") or {}
                        if a7.get("pm2p5") not in (None, ""):
                            pm25 = str(int(round(float(a7["pm2p5"]))))
                except Exception:
                    pass
            state.qweather_now_ts = now_t

        state.qweather_loc_key = loc_key
        state.qweather_last_error = ""
        state.cache["weather"] = {
            "status": "ok",
            "source": "qweather",
            "city": city,
            "temp": temp,
            "feels_like": feels_like,
            "condition": cond,
            "humidity": hum,
            "pm25": pm25,
            "uv_index": uv_index,
            "uv_label": uv_label,
            "today_precip_prob": today_precip_prob,
            "wind_text": wind_text,
            "wind_speed": wind_speed,
            "pressure": pressure,
            "visibility": visibility,
            "sunrise": sunrise,
            "sunset": sunset,
            "today_min": today_min,
            "today_max": today_max,
            "forecast": forecast_out,
            "hourly_24h": hourly_24h,
            "daily_7d": daily_7d,
            "tomorrow": tomorrow,
        }
        return True
    except Exception as exc:
        state.qweather_last_error = f"{type(exc).__name__}: {exc}"
        state.qweather_error_until = time.time() + err_cooldown
        logger.warning("和风天气拉取异常: %s，进入 %ds 冷却", state.qweather_last_error, err_cooldown)
        return same_loc


async def fetch_weather_fallback(client: httpx.AsyncClient) -> None:
    w_cfg = state.config.get("weather", {}) or {}
    city = str(w_cfg.get("city", "武汉"))
    lat = float(w_cfg.get("lat", 30.5928))
    lon = float(w_cfg.get("lon", 114.3055))

    if await _fetch_qweather(client, w_cfg, city, lat, lon):
        return

    om_loc_key = f"{lat:.4f},{lon:.4f}"
    if (
        state.cache["weather"].get("source") == "open-meteo"
        and state.openmeteo_loc_key == om_loc_key
        and (time.time() - state.openmeteo_last_ts) < 900.0
    ):
        return

    try:
        r_meteo, r_aqi = await asyncio.gather(
            client.get(
                "https://api.open-meteo.com/v1/forecast",
                params={
                    "latitude": lat,
                    "longitude": lon,
                    "current": "temperature_2m,apparent_temperature,relative_humidity_2m,weather_code,wind_speed_10m,wind_direction_10m,surface_pressure",
                    "hourly": "temperature_2m,weather_code,precipitation_probability,wind_speed_10m",
                    "daily": "weather_code,temperature_2m_max,temperature_2m_min,precipitation_probability_max,uv_index_max,sunrise,sunset",
                    "forecast_days": 7,
                    "timezone": "Asia/Shanghai",
                },
                timeout=6.0,
            ),
            client.get(
                "https://air-quality-api.open-meteo.com/v1/air-quality",
                params={
                    "latitude": lat,
                    "longitude": lon,
                    "current": "pm2_5",
                    "timezone": "Asia/Shanghai",
                },
                timeout=6.0,
            ),
            return_exceptions=True,
        )

        temp = "--"
        feels_like = "--"
        hum = "--"
        cond = "--"
        uv_index = state.cache["weather"].get("uv_index")
        uv_label = state.cache["weather"].get("uv_label", "")
        today_precip_prob = state.cache["weather"].get("today_precip_prob")
        wind_text = state.cache["weather"].get("wind_text", "")
        wind_speed = state.cache["weather"].get("wind_speed", "")
        pressure = state.cache["weather"].get("pressure", "")
        visibility = ""
        sunrise = state.cache["weather"].get("sunrise", "--:--")
        sunset = state.cache["weather"].get("sunset", "--:--")
        today_min = state.cache["weather"].get("today_min", "--")
        today_max = state.cache["weather"].get("today_max", "--")
        forecast_out = state.cache["weather"].get("forecast", [])
        hourly_24h = state.cache["weather"].get("hourly_24h", [])
        daily_7d = state.cache["weather"].get("daily_7d", [])
        tomorrow = state.cache["weather"].get("tomorrow", {})

        if isinstance(r_meteo, httpx.Response) and r_meteo.status_code == 200:
            mj = r_meteo.json() or {}
            cur = mj.get("current", {})
            if cur.get("temperature_2m") is not None:
                temp = str(int(round(float(cur["temperature_2m"]))))
            if cur.get("apparent_temperature") is not None:
                feels_like = str(int(round(float(cur["apparent_temperature"]))))
            if cur.get("relative_humidity_2m") is not None:
                hum = str(int(round(float(cur["relative_humidity_2m"]))))
            code = int(cur.get("weather_code", -1))
            cond = WMO_WEATHER_MAP.get(code, "多云")
            w_spd_val = cur.get("wind_speed_10m")
            w_dir_val = cur.get("wind_direction_10m")
            if w_spd_val is not None:
                try:
                    w_spd_f = float(w_spd_val)
                    wind_speed = f"{int(round(w_spd_f))} km/h"
                    wd_cn = _wind_dir_cn(w_dir_val)
                    ws_cn = _wind_scale_cn(w_spd_f)
                    wind_text = f"{wd_cn} {ws_cn}".strip()
                except (TypeError, ValueError):
                    pass
            if cur.get("surface_pressure") is not None:
                try:
                    pressure = f"{int(round(float(cur['surface_pressure'])))} hPa"
                except (TypeError, ValueError):
                    pass

            # 解析未来 24 小时逐整点预报
            hourly = mj.get("hourly") or {}
            h_times = hourly.get("time") or []
            h_temps = hourly.get("temperature_2m") or []
            h_codes = hourly.get("weather_code") or []
            h_precs = hourly.get("precipitation_probability") or []
            h_winds = hourly.get("wind_speed_10m") or []
            if h_times:
                now_cn = datetime.now(TZ_CN)
                now_hour_key = now_cn.strftime("%Y-%m-%dT%H:00")
                today_iso = now_cn.strftime("%Y-%m-%d")
                start_h = 0
                for hi, ht in enumerate(h_times):
                    if str(ht) >= now_hour_key:
                        start_h = hi
                        break
                h_out: list[dict[str, Any]] = []
                for offset_h in range(24):
                    idx_h = start_h + offset_h
                    if idx_h >= len(h_times):
                        break
                    t_str = str(h_times[idx_h])
                    hhmm = t_str[11:16] if len(t_str) >= 16 else f"+{offset_h}h"
                    day_prefix = "今天 " if t_str.startswith(today_iso) else "明日 "
                    tv = int(round(float(h_temps[idx_h]))) if idx_h < len(h_temps) and h_temps[idx_h] is not None else None
                    cv = WMO_WEATHER_MAP.get(int(h_codes[idx_h]), "多云") if idx_h < len(h_codes) and h_codes[idx_h] is not None else "多云"
                    pv = int(round(float(h_precs[idx_h]))) if idx_h < len(h_precs) and h_precs[idx_h] is not None else 0
                    wv = _wind_scale_cn(h_winds[idx_h]) if idx_h < len(h_winds) and h_winds[idx_h] is not None else ""
                    h_out.append(
                        {
                            "time": "现在" if offset_h == 0 else hhmm,
                            "full_time": day_prefix + hhmm,
                            "temp": tv,
                            "condition": cv,
                            "precip_prob": pv,
                            "wind": wv,
                        }
                    )
                if h_out:
                    hourly_24h = h_out

            daily = mj.get("daily") or {}
            times = daily.get("time") or []
            codes = daily.get("weather_code") or []
            tmaxs = daily.get("temperature_2m_max") or []
            tmins = daily.get("temperature_2m_min") or []
            precs = daily.get("precipitation_probability_max") or []
            uvs = daily.get("uv_index_max") or []
            sunrises = daily.get("sunrise") or []
            sunsets = daily.get("sunset") or []

            if uvs and uvs[0] is not None:
                try:
                    uv_v = round(float(uvs[0]), 1)
                    uv_index = int(round(uv_v))
                    uv_label = _uv_level(uv_v)
                except ValueError:
                    pass
            if precs and precs[0] is not None:
                try:
                    today_precip_prob = int(round(float(precs[0])))
                except (TypeError, ValueError):
                    pass
            if sunrises and len(str(sunrises[0])) >= 16:
                sunrise = str(sunrises[0])[11:16]
            if sunsets and len(str(sunsets[0])) >= 16:
                sunset = str(sunsets[0])[11:16]
            if tmins and tmins[0] is not None:
                today_min = str(int(round(float(tmins[0]))))
            if tmaxs and tmaxs[0] is not None:
                today_max = str(int(round(float(tmaxs[0]))))

            fc_list: list[dict[str, Any]] = []
            d7_list: list[dict[str, Any]] = []
            for idx in range(min(7, len(codes))):
                c_txt = WMO_WEATHER_MAP.get(int(codes[idx]), "多云")
                mn = int(round(float(tmins[idx]))) if idx < len(tmins) and tmins[idx] is not None else None
                mx = int(round(float(tmaxs[idx]))) if idx < len(tmaxs) and tmaxs[idx] is not None else None
                pr = int(round(float(precs[idx]))) if idx < len(precs) and precs[idx] is not None else 0
                uv_di = int(round(float(uvs[idx]))) if idx < len(uvs) and uvs[idx] is not None else None
                iso_d = str(times[idx]) if idx < len(times) else ""
                d_lbl7, d_short = _fmt_day_label_7d(idx, iso_d)
                sr_i = str(sunrises[idx])[11:16] if idx < len(sunrises) and len(str(sunrises[idx])) >= 16 else ""
                ss_i = str(sunsets[idx])[11:16] if idx < len(sunsets) and len(str(sunsets[idx])) >= 16 else ""
                d7_list.append(
                    {
                        "label": d_lbl7,
                        "date": d_short,
                        "condition": c_txt,
                        "temp_min": str(mn) if mn is not None else "--",
                        "temp_max": str(mx) if mx is not None else "--",
                        "precip_prob": pr,
                        "uv_index": uv_di,
                        "sunrise": sr_i,
                        "sunset": ss_i,
                    }
                )
                if 1 <= idx <= 3:
                    day_label = "明" if idx == 1 else ("后" if idx == 2 else d_lbl7)
                    fc_list.append(
                        {
                            "label": day_label,
                            "condition": c_txt,
                            "temp_min": str(mn) if mn is not None else "--",
                            "temp_max": str(mx) if mx is not None else "--",
                            "precip_prob": pr,
                        }
                    )
            if fc_list:
                forecast_out = fc_list
            if d7_list:
                daily_7d = d7_list

            if len(codes) >= 2:
                tm_cond = WMO_WEATHER_MAP.get(int(codes[1]), "多云")
                tm_min = int(round(float(tmins[1]))) if len(tmins) >= 2 and tmins[1] is not None else None
                tm_max = int(round(float(tmaxs[1]))) if len(tmaxs) >= 2 and tmaxs[1] is not None else None
                tm_prec = int(round(float(precs[1]))) if len(precs) >= 2 and precs[1] is not None else None
                tomorrow = {
                    "condition": tm_cond,
                    "temp_min": str(tm_min) if tm_min is not None else "--",
                    "temp_max": str(tm_max) if tm_max is not None else "--",
                    "precip_prob": str(tm_prec) if tm_prec is not None else "--",
                    "tip": build_tomorrow_tip(tm_min, tm_max, tm_prec),
                }

        pm25 = "--"
        if isinstance(r_aqi, httpx.Response) and r_aqi.status_code == 200:
            cur_a = (r_aqi.json() or {}).get("current", {})
            if cur_a.get("pm2_5") is not None:
                pm25 = str(int(round(float(cur_a["pm2_5"]))))

        if not (state.config.get("home_assistant") or {}).get("weather_entity"):
            state.cache["weather"] = {
                "status": "ok",
                "source": "open-meteo",
                "city": city,
                "temp": temp,
                "feels_like": feels_like,
                "condition": cond,
                "humidity": hum,
                "pm25": pm25,
                "uv_index": uv_index,
                "uv_label": uv_label,
                "today_precip_prob": today_precip_prob,
                "wind_text": wind_text,
                "wind_speed": wind_speed,
                "pressure": pressure,
                "visibility": visibility,
                "sunrise": sunrise,
                "sunset": sunset,
                "today_min": today_min,
                "today_max": today_max,
                "forecast": forecast_out,
                "hourly_24h": hourly_24h,
                "daily_7d": daily_7d,
                "tomorrow": tomorrow,
            }
        else:
            state.cache["weather"].update(
                {
                    "feels_like": feels_like,
                    "pm25": pm25,
                    "uv_index": uv_index,
                    "uv_label": uv_label,
                    "sunrise": sunrise,
                    "sunset": sunset,
                    "today_min": today_min,
                    "today_max": today_max,
                    "forecast": forecast_out,
                    "tomorrow": tomorrow,
                }
            )
        if isinstance(r_meteo, httpx.Response) and r_meteo.status_code == 200:
            state.openmeteo_last_ts = time.time()
            state.openmeteo_loc_key = om_loc_key
    except Exception as exc:
        logger.warning("Open-Meteo 天气拉取失败: %s", exc)


# =============================================================================
# 4. Beszel Hub (PocketBase REST API)：QNAP NAS + RackNerd VPS
# =============================================================================
_SKIP_IFACE_PREFIXES: tuple[str, ...] = (
    "lo", "docker", "veth", "br-", "virbr", "tailscale", "tun", "wg",
)


async def _ensure_beszel_token(client: httpx.AsyncClient, base_url: str, email: str, password: str) -> str:
    if state.beszel_token and (time.time() - state.beszel_token_ts) < 3600:
        return state.beszel_token

    for collection in ("users", "_superusers"):
        try:
            r = await client.post(
                f"{base_url}/api/collections/{collection}/auth-with-password",
                json={"identity": email, "password": password},
                timeout=5.0,
            )
            if r.status_code == 200:
                token = r.json().get("token", "")
                if token:
                    state.beszel_token = token
                    state.beszel_token_ts = time.time()
                    return token
        except Exception:
            continue
    return ""


async def _fetch_beszel_latest_net(
    client: httpx.AsyncClient, base_url: str, token: str, system_id: str
) -> dict[str, Any]:
    """从 Beszel system_stats 最新 1m 记录提取主网卡开机累计总流量与实时分向速率（20秒缓存）"""
    if not system_id:
        return {}
    now = time.time()
    cached = state.beszel_traffic_cache.get(system_id)
    if cached and (now - cached[0]) < 20.0:
        return cached[1]
    result: dict[str, Any] = dict(cached[1]) if cached else {}
    try:
        r = await client.get(
            f"{base_url}/api/collections/system_stats/records",
            params={
                "perPage": 1,
                "sort": "-created",
                "filter": f'system="{system_id}" && type="1m"',
            },
            headers={"Authorization": f"Bearer {token}"},
            timeout=4.0,
        )
        if r.status_code == 200:
            items = (r.json() or {}).get("items") or []
            stats = (items[0].get("stats") or {}) if items else {}
            ni = stats.get("ni") or {}
            best_bytes = -1.0
            best_arr: list[Any] | None = None
            if isinstance(ni, dict) and ni:
                for ifname, arr in ni.items():
                    if not isinstance(arr, list) or len(arr) < 4:
                        continue
                    low = str(ifname).lower()
                    if any(low.startswith(p) for p in _SKIP_IFACE_PREFIXES):
                        continue
                    total_b = float(arr[2] or 0) + float(arr[3] or 0)
                    if total_b > best_bytes:
                        best_bytes = total_b
                        best_arr = arr
            if best_arr is not None:
                # Beszel ni[iface] = [tx_bps, rx_bps, total_tx_bytes, total_rx_bytes]
                result = {
                    "tx_bps": max(0.0, float(best_arr[0] or 0)),
                    "rx_bps": max(0.0, float(best_arr[1] or 0)),
                    "traffic_total": f"流量 {_format_bytes_compact(best_bytes)}" if best_bytes > 0 else "",
                }
            elif stats.get("ns") is not None or stats.get("nr") is not None:
                result = {
                    "tx_bps": max(0.0, float(stats.get("ns") or 0)),
                    "rx_bps": max(0.0, float(stats.get("nr") or 0)),
                    "traffic_total": result.get("traffic_total", ""),
                }
    except Exception:
        pass
    state.beszel_traffic_cache[system_id] = (now, result)
    return result


async def _fetch_beszel_monthly_traffic(
    client: httpx.AsyncClient, base_url: str, token: str, system_id: str, limit_gb: float
) -> dict[str, Any]:
    """从 Beszel type='120m' 历史序列汇总本月 ↑上行 / ↓下行分开流量及月配额进度（5分钟缓存）"""
    if not system_id:
        return {}
    now_ts = time.time()
    cached = state.beszel_monthly_cache.get(system_id)
    if cached and (now_ts - cached[0]) < 300.0:
        return cached[1]
    res: dict[str, Any] = cached[1] if cached else {}
    try:
        now_cn = datetime.now(TZ_CN)
        month_start_utc = datetime(now_cn.year, now_cn.month, 1, 0, 0, tzinfo=TZ_CN).astimezone(timezone.utc)
        filter_str = f'system="{system_id}" && type="120m" && created>="{month_start_utc.strftime("%Y-%m-%d %H:%M:%S")}"'
        r120, r1m = await asyncio.gather(
            client.get(
                f"{base_url}/api/collections/system_stats/records",
                params={"perPage": 400, "sort": "created", "filter": filter_str},
                headers={"Authorization": f"Bearer {token}"},
                timeout=6.0,
            ),
            client.get(
                f"{base_url}/api/collections/system_stats/records",
                params={"perPage": 1, "sort": "-created", "filter": f'system="{system_id}" && type="1m"'},
                headers={"Authorization": f"Bearer {token}"},
                timeout=4.0,
            ),
        )
        pts: list[dict[str, Any]] = []
        if r120.status_code == 200:
            pts.extend((r120.json() or {}).get("items") or [])
        if r1m.status_code == 200:
            pts.extend((r1m.json() or {}).get("items") or [])

        # 选出主网卡累计字节序列并累加正向增量（兼容 VPS 月中重启计数归零）
        iface_series: dict[str, list[tuple[float, float]]] = {}
        for rec in pts:
            ni = (rec.get("stats") or {}).get("ni") or {}
            if not isinstance(ni, dict):
                continue
            for ifname, arr in ni.items():
                if not isinstance(arr, list) or len(arr) < 4:
                    continue
                low = str(ifname).lower()
                if any(low.startswith(p) for p in _SKIP_IFACE_PREFIXES):
                    continue
                iface_series.setdefault(ifname, []).append((float(arr[2] or 0), float(arr[3] or 0)))

        best_tx, best_rx = 0.0, 0.0
        for _, seq in iface_series.items():
            if len(seq) < 2:
                continue
            tx_sum, rx_sum = 0.0, 0.0
            prev_tx, prev_rx = seq[0]
            for cur_tx, cur_rx in seq[1:]:
                tx_sum += (cur_tx - prev_tx) if cur_tx >= prev_tx else cur_tx
                rx_sum += (cur_rx - prev_rx) if cur_rx >= prev_rx else cur_rx
                prev_tx, prev_rx = cur_tx, cur_rx
            if (tx_sum + rx_sum) > (best_tx + best_rx):
                best_tx, best_rx = tx_sum, rx_sum

        if best_tx > 0 or best_rx > 0:
            total_b = best_tx + best_rx
            total_gb = total_b / (1024 ** 3)
            pct = round(min(100.0, total_gb / limit_gb * 100.0), 1) if limit_gb > 0 else 0.0
            res = {
                "month_tx": f"↑{_format_bytes_compact(best_tx)}",
                "month_rx": f"↓{_format_bytes_compact(best_rx)}",
                "month_total": _format_bytes_compact(total_b, with_space=True),
                "month_limit_tb": f"{limit_gb / 1024:.2f}TB" if limit_gb >= 1024 else f"{int(limit_gb)}GB",
                "month_pct": pct,
            }
    except Exception:
        pass
    state.beszel_monthly_cache[system_id] = (now_ts, res)
    return res


async def fetch_beszel(client: httpx.AsyncClient) -> None:
    bz_cfg = state.config.get("beszel", {}) or {}
    base_url = str(bz_cfg.get("url", "")).rstrip("/")
    email = str(bz_cfg.get("email", "")).strip()
    password = str(bz_cfg.get("password", "")).strip()
    if not base_url or not email or not password:
        return

    try:
        token = await _ensure_beszel_token(client, base_url, email, password)
        if not token:
            state.cache["servers"]["status"] = "auth_error"
            return

        r = await client.get(
            f"{base_url}/api/collections/systems/records",
            params={"perPage": 10, "sort": "name"},
            headers={"Authorization": f"Bearer {token}"},
            timeout=5.0,
        )
        if r.status_code == 401:
            state.beszel_token = ""
            token = await _ensure_beszel_token(client, base_url, email, password)
            r = await client.get(
                f"{base_url}/api/collections/systems/records",
                params={"perPage": 10, "sort": "name"},
                headers={"Authorization": f"Bearer {token}"},
                timeout=5.0,
            )
        if r.status_code != 200:
            state.cache["servers"]["status"] = "error"
            return

        records = (r.json() or {}).get("items", [])
        servers_out: list[dict[str, Any]] = []
        for rec in records:
            info = rec.get("info") or {}
            sname = str(rec.get("name", "节点"))
            cpu = float(info.get("cpu", 0) or 0)
            mem = float(info.get("mp", 0) or 0)
            disk = float(info.get("dp", 0) or 0)
            # 新版 Beszel 中 info.t 为 CPU 线程数，真实温度字段为 dt
            raw_temp = info.get("dt")
            temp_val = None
            if raw_temp is not None:
                try:
                    tv = float(raw_temp)
                    if 10 <= tv <= 115:
                        temp_val = int(round(tv))
                except (TypeError, ValueError):
                    pass

            sys_id = str(rec.get("id", ""))
            # 优先从 system_stats.ni 主网卡获取精准分向速率 (tx/rx) 与累计流量；兼容旧版 info.ns/nr
            has_info_split = info.get("ns") is not None or info.get("nr") is not None
            latest_net: dict[str, Any] = {}
            monthly_net: dict[str, Any] = {}
            if temp_val is None:
                limit_gb = float(bz_cfg.get("monthly_limit_gb", 1495.04))
                latest_net, monthly_net = await asyncio.gather(
                    _fetch_beszel_latest_net(client, base_url, token, sys_id),
                    _fetch_beszel_monthly_traffic(client, base_url, token, sys_id, limit_gb),
                )
            elif not has_info_split:
                latest_net = await _fetch_beszel_latest_net(client, base_url, token, sys_id)

            tx_bps: float | None = None
            rx_bps: float | None = None
            if has_info_split:
                tx_bps = max(0.0, float(info.get("ns") or 0))
                rx_bps = max(0.0, float(info.get("nr") or 0))
            elif latest_net.get("tx_bps") is not None or latest_net.get("rx_bps") is not None:
                tx_bps = max(0.0, float(latest_net.get("tx_bps") or 0))
                rx_bps = max(0.0, float(latest_net.get("rx_bps") or 0))

            if tx_bps is not None and rx_bps is not None:
                bw_bytes = tx_bps + rx_bps
                net_tx = _format_speed_bytes(tx_bps)
                net_rx = _format_speed_bytes(rx_bps)
            else:
                bw_bytes = 0.0
                if info.get("bb") is not None:
                    bw_bytes = float(info.get("bb", 0) or 0)
                elif info.get("b") is not None:
                    bw_bytes = float(info.get("b", 0) or 0) * 1024 * 1024
                net_tx = ""
                net_rx = ""

            net_str = _format_speed_bytes(bw_bytes, zero_str="")

            load_arr = info.get("la") or []
            load_str = ""
            load_all = ""
            if isinstance(load_arr, list) and load_arr:
                load_str = f"负载 {float(load_arr[0]):.2f}"
                load_all = " / ".join(f"{float(x):.2f}" for x in load_arr[:3])
            elif info.get("l1") is not None:
                load_str = f"负载 {float(info['l1']):.2f}"
                load_all = f"{float(info['l1']):.2f}"

            uptime_str = _format_uptime(info.get("u"))
            # 无温度传感器的主机（如云 VPS），补充网卡开机累计总流量
            traffic_total = latest_net.get("traffic_total", "") if temp_val is None else ""

            sv_arr = info.get("sv") or []
            sv_count = int(sv_arr[0]) if isinstance(sv_arr, list) and sv_arr else None
            cpu_threads = info.get("t")
            host_str = str(rec.get("host", "") or "").strip()
            if host_str.startswith("/"):
                host_str = "本机 Socket"

            srv_url = ""
            if "racknerd" in sname.lower():
                srv_url = _sanitize_http_url(bz_cfg.get("racknerd_url") or "https://ctrl.racknerd.com/")

            servers_out.append(
                {
                    "name": sname,
                    "url": srv_url,
                    "online": str(rec.get("status", "")).lower() == "up",
                    "cpu": round(cpu, 1),
                    "mem": round(mem, 1),
                    "disk": round(disk, 1),
                    "temp": f"{temp_val}°C" if temp_val is not None else "",
                    "temp_c": temp_val,
                    "soc_temp_c": temp_val,
                    "disk_warn": bool(disk >= 85.0),
                    "mem_warn": bool(mem >= 90.0),
                    "traffic_total": traffic_total,
                    "month_tx": monthly_net.get("month_tx", ""),
                    "month_rx": monthly_net.get("month_rx", ""),
                    "month_total": monthly_net.get("month_total", ""),
                    "month_limit_tb": monthly_net.get("month_limit_tb", ""),
                    "month_pct": monthly_net.get("month_pct"),
                    "uptime": uptime_str,
                    "load": load_str,
                    "load_all": load_all,
                    "net": net_str,
                    "net_tx": net_tx,
                    "net_rx": net_rx,
                    "host": host_str,
                    "port": rec.get("port") or "",
                    "agent_ver": str(info.get("v", "") or ""),
                    "cpu_threads": int(cpu_threads) if cpu_threads is not None else None,
                    "services_num": sv_count,
                }
            )

        state.cache["servers"] = {"status": "ok", "items": servers_out[:3]}
        _apply_qnap_ha_to_servers()
    except Exception as exc:
        logger.warning("Beszel 拉取失败: %s", exc)
        state.cache["servers"]["status"] = "error"


# =============================================================================
# 4B. UniFi Controller API (:8443)：USG-3P / US-8-150W / U6-Pro / AC-IW
# =============================================================================
def _format_uptime(seconds: int | float | None) -> str:
    if not seconds:
        return ""
    sec = int(seconds)
    days = sec // 86400
    hours = (sec % 86400) // 3600
    if days >= 1:
        return f"运行 {days} 天"
    return f"运行 {max(1, hours)} 时"


def _extract_cookies_safe(resp: httpx.Response) -> dict[str, str]:
    """安全提取响应 Cookie，避免 httpx.Cookies 在同名多路径时触发 CookieConflict"""
    jar_cookies: dict[str, str] = {}
    for c in resp.cookies.jar:
        if c.name and c.value is not None:
            jar_cookies[c.name] = c.value
    return jar_cookies


def _parse_unifi_error_msg(resp: httpx.Response) -> str:
    try:
        body = resp.json() or {}
        meta = body.get("meta")
        if isinstance(meta, dict) and meta.get("msg"):
            return str(meta["msg"])
        if body.get("message"):
            return str(body["message"])
        if body.get("error"):
            return str(body["error"])
    except Exception:
        pass
    return f"HTTP {resp.status_code}"


async def _unifi_login(
    base_url: str, username: str, password: str
) -> tuple[dict[str, str], str, str, list[dict[str, Any]]]:
    """尝试登录自托管 UniFi Controller (:8443) 与 UniFi OS (/api/auth/login)，返回详细诊断"""
    attempts: list[dict[str, Any]] = []
    login_candidates = (
        ("/api/login", "", {"username": username, "password": password, "remember": True}),
        ("/api/auth/login", "/proxy/network", {"username": username, "password": password, "rememberMe": True}),
    )

    async with httpx.AsyncClient(verify=False, follow_redirects=False) as uclient:
        for login_path, api_prefix, payload in login_candidates:
            rec: dict[str, Any] = {"path": login_path, "api_prefix": api_prefix}
            try:
                r = await uclient.post(
                    f"{base_url}{login_path}",
                    json=payload,
                    headers={"Accept": "application/json"},
                    timeout=6.0,
                )
                rec["http_status"] = r.status_code
                cookies = _extract_cookies_safe(r)
                csrf = r.headers.get("x-csrf-token", "") or cookies.get("csrf_token", "")
                rec["cookies_count"] = len(cookies)
                if r.status_code == 200 and cookies:
                    rec["ok"] = True
                    attempts.append(rec)
                    return cookies, csrf, api_prefix, attempts
                rec["ok"] = False
                rec["message"] = _parse_unifi_error_msg(r)
            except Exception as exc:
                rec["ok"] = False
                rec["error"] = f"{type(exc).__name__}: {exc}"
            attempts.append(rec)

    return {}, "", "", attempts


async def _ensure_unifi_session(
    base_url: str, username: str, password: str, force: bool = False
) -> tuple[dict[str, str], str, str, list[dict[str, Any]]]:
    if (
        not force
        and state.unifi_cookies
        and (time.time() - state.unifi_login_ts) < 1800
    ):
        return state.unifi_cookies, state.unifi_csrf, state.unifi_prefix, []

    cookies, csrf, api_prefix, attempts = await _unifi_login(base_url, username, password)
    if cookies:
        state.unifi_cookies = cookies
        state.unifi_csrf = csrf
        state.unifi_prefix = api_prefix
        state.unifi_login_ts = time.time()
        state.unifi_last_error = ""
    else:
        first_err = ""
        for a in attempts:
            if a.get("message"):
                first_err = f"{a['path']}: {a['message']}"
                break
            if a.get("error"):
                first_err = f"{a['path']}: {a['error']}"
                break
        state.unifi_last_error = first_err or "登录失败"
    return cookies, csrf, api_prefix, attempts


def _classify_unifi_error(attempts: list[dict[str, Any]]) -> tuple[str, str]:
    msgs = " | ".join(str(a.get("message") or a.get("error") or "") for a in attempts)
    lower = msgs.lower()
    if "2fa" in lower or "ubic2fa" in lower or "mfa" in lower:
        return "auth_error", "账号开启了 2FA，请在 UniFi 后台创建无 2FA 的 Local Access Only 只读账号"
    if "invalid" in lower or "401" in lower or "403" in lower:
        return "auth_error", "UniFi 账号或密码错误（本地账号请填用户名而非邮箱，并确认已设密码）"
    if "connect" in lower or "timeout" in lower or "refused" in lower or "ssl" in lower:
        return "connect_error", f"无法连接 UniFi Controller（{msgs[:90]}）"
    return "auth_error", f"UniFi 鉴权失败（{msgs[:90] or '请访问 /api/discover/unifi 排查'}）"


def _extract_unifi_temp(dev: dict[str, Any]) -> int | None:
    """提取 UniFi 设备有效温度（°C），兼容 general_temperature 与 temperatures 数组"""
    raw = dev.get("general_temperature")
    if raw is not None:
        try:
            tv = float(raw)
            if 10 <= tv <= 115:
                return int(round(tv))
        except (TypeError, ValueError):
            pass
    temps = dev.get("temperatures")
    if isinstance(temps, list):
        vals: list[float] = []
        for item in temps:
            v = item.get("value") if isinstance(item, dict) else item
            if v is not None:
                try:
                    fv = float(v)
                    if 10 <= fv <= 115:
                        vals.append(fv)
                except (TypeError, ValueError):
                    pass
        if vals:
            return int(round(max(vals)))
    return None


async def fetch_unifi() -> None:
    u_cfg = state.config.get("unifi", {}) or {}
    base_url = str(u_cfg.get("url", "")).rstrip("/")
    username = str(u_cfg.get("username", "")).strip()
    password = str(u_cfg.get("password", "")).strip()
    site = str(u_cfg.get("site", "default")).strip() or "default"
    if not base_url or not username or not password:
        state.cache["network"]["status"] = "unconfigured"
        return

    try:
        r = None
        r_health = None
        cookies: dict[str, str] = {}
        csrf = ""
        api_prefix = ""
        async with httpx.AsyncClient(verify=False, follow_redirects=False) as uclient:
            for force_login in (False, True):
                if force_login:
                    state.unifi_cookies = {}
                cookies, csrf, api_prefix, attempts = await _ensure_unifi_session(
                    base_url, username, password, force=force_login
                )
                if not cookies:
                    err_status, err_msg = _classify_unifi_error(attempts)
                    state.cache["network"]["status"] = err_status
                    state.cache["network"]["error"] = err_msg
                    logger.warning("UniFi 登录失败: %s", state.unifi_last_error)
                    return
                req_headers = {"Accept": "application/json"}
                if csrf:
                    req_headers["X-Csrf-Token"] = csrf
                dev_url = f"{base_url}{api_prefix}/api/s/{site}/stat/device"
                health_url = f"{base_url}{api_prefix}/api/s/{site}/stat/health"
                r = await uclient.get(dev_url, cookies=cookies, headers=req_headers, timeout=6.0)
                if r.status_code not in (401, 403):
                    if r.status_code == 200:
                        try:
                            r_health = await uclient.get(
                                health_url, cookies=cookies, headers=req_headers, timeout=5.0
                            )
                        except Exception:
                            r_health = None
                        # 刚启动不足 20 点时，复用同一会话从 5minutes.site 报表补齐过去 1 小时真实 WAN 历史
                        if not state.wan_backfilled and len(state.wan_rx_history) < 20:
                            state.wan_backfilled = True
                            try:
                                end_ms = int(time.time() * 1000)
                                rep_rows = await _post_unifi_report(
                                    uclient, base_url, api_prefix, site, cookies, csrf,
                                    "5minutes.site", ["wan-rx_bytes", "wan-tx_bytes", "time"],
                                    end_ms - 3600 * 1000, end_ms, timeout=5.0,
                                )
                                if rep_rows:
                                    state.wan_rx_history.clear()
                                    state.wan_tx_history.clear()
                                    state.wan_ts_history.clear()
                                    for row in rep_rows:
                                        ts_ms = int(row.get("time") or 0)
                                        hm = datetime.fromtimestamp(ts_ms / 1000.0, TZ_CN).strftime("%H:%M") if ts_ms else "--:--"
                                        rx_bps = round(max(0.0, float(row.get("wan-rx_bytes") or 0) / 300.0), 1)
                                        tx_bps = round(max(0.0, float(row.get("wan-tx_bytes") or 0) / 300.0), 1)
                                        state.wan_rx_history.append(rx_bps)
                                        state.wan_tx_history.append(tx_bps)
                                        state.wan_ts_history.append(hm)
                            except Exception as exc:
                                logger.debug("UniFi 5分钟历史回填跳过: %s", exc)
                    break

        if r is None or r.status_code != 200:
            code = r.status_code if r is not None else 0
            msg = _parse_unifi_error_msg(r) if r is not None else "无响应"
            state.unifi_last_error = f"stat/device HTTP {code}: {msg}"
            state.cache["network"]["status"] = "forbidden" if code == 403 else "error"
            state.cache["network"]["error"] = f"读取设备失败 ({msg})"
            logger.warning("UniFi stat/device 拉取失败: %s", state.unifi_last_error)
            return

        # 解析 stat/health：WAN 实时吞吐、www 外网延迟、无线/有线客户端数
        wan_rx = ""
        wan_tx = ""
        wan_rx_bytes = 0.0
        wan_tx_bytes = 0.0
        wan_latency_ms = None
        wan_ip = ""
        wan_gateway = ""
        wan_uptime_s: int | None = None
        wan_drops: int | None = None
        wifi_clients = 0
        lan_clients = 0
        if r_health is not None and r_health.status_code == 200:
            for sub_item in (r_health.json() or {}).get("data", []) or []:
                sub_name = str(sub_item.get("subsystem", "")).lower()
                if sub_name == "wan":
                    if sub_item.get("rx_bytes-r") is not None:
                        wan_rx_bytes = float(sub_item.get("rx_bytes-r") or 0)
                        wan_rx = _format_speed_bytes(wan_rx_bytes)
                    if sub_item.get("tx_bytes-r") is not None:
                        wan_tx_bytes = float(sub_item.get("tx_bytes-r") or 0)
                        wan_tx = _format_speed_bytes(wan_tx_bytes)
                    if sub_item.get("wan_ip"):
                        wan_ip = str(sub_item.get("wan_ip")).strip()
                    gws = sub_item.get("gateways") or []
                    if isinstance(gws, list) and gws:
                        wan_gateway = str(gws[0]).strip()
                    lat_v = sub_item.get("latency")
                    if lat_v is not None:
                        try:
                            wan_latency_ms = int(round(float(lat_v)))
                        except (TypeError, ValueError):
                            pass
                elif sub_name == "www":
                    if wan_latency_ms is None and sub_item.get("latency") is not None:
                        try:
                            wan_latency_ms = int(round(float(sub_item["latency"])))
                        except (TypeError, ValueError):
                            pass
                    if sub_item.get("uptime") is not None:
                        try:
                            wan_uptime_s = int(float(sub_item["uptime"]))
                        except (TypeError, ValueError):
                            pass
                    if sub_item.get("drops") is not None:
                        try:
                            wan_drops = int(float(sub_item["drops"]))
                        except (TypeError, ValueError):
                            pass
                    if not wan_rx and sub_item.get("rx_bytes-r") is not None:
                        wan_rx_bytes = float(sub_item.get("rx_bytes-r") or 0)
                        wan_rx = _format_speed_bytes(wan_rx_bytes)
                    if not wan_tx and sub_item.get("tx_bytes-r") is not None:
                        wan_tx_bytes = float(sub_item.get("tx_bytes-r") or 0)
                        wan_tx = _format_speed_bytes(wan_tx_bytes)
                elif sub_name == "wlan":
                    wifi_clients = int(sub_item.get("num_user", 0) or 0)
                elif sub_name == "lan":
                    lan_clients = int(sub_item.get("num_user", 0) or 0)

        raw_devs = (r.json() or {}).get("data", []) or []
        aliases: dict[str, str] = u_cfg.get("device_aliases", {}) or {}
        type_order = {"ugw": 1, "udm": 1, "uxg": 1, "usw": 2, "uap": 3}

        devices_out: list[dict[str, Any]] = []
        uap_clients_sum = 0
        poe_total_w = 0.0

        for d in raw_devs:
            ip = str(d.get("ip", "")).strip()
            dtype = str(d.get("type", "")).lower()
            raw_name = str(d.get("name") or d.get("model") or ip or "UniFi")
            name = str(aliases.get(ip) or aliases.get(raw_name) or raw_name)
            online = int(d.get("state", 0) or 0) == 1
            upgradable = bool(d.get("upgradable", False))
            sys_stats = d.get("system-stats") or {}
            sys_stats_raw = d.get("sys_stats") or {}
            cpu = sys_stats.get("cpu")
            mem = sys_stats.get("mem")
            load_1_raw = sys_stats_raw.get("loadavg_1")
            load_1_str = ""
            if load_1_raw is not None:
                try:
                    load_1_str = f"{float(load_1_raw):.2f}"
                except (TypeError, ValueError):
                    pass
            temp_c = _extract_unifi_temp(d)
            uptime = d.get("uptime")

            num_sta = int(d.get("num_sta", 0) or 0)
            if dtype == "uap":
                uap_clients_sum += num_sta

            # 若 stat/health 未返回 WAN 吞吐，则从网关设备 wan1 字段兜底
            if dtype in ("ugw", "udm", "uxg") and (not wan_rx and not wan_tx):
                wan1 = d.get("wan1") or {}
                if wan1.get("rx_bytes-r") is not None:
                    wan_rx_bytes = float(wan1.get("rx_bytes-r") or 0)
                    wan_rx = _format_speed_bytes(wan_rx_bytes)
                if wan1.get("tx_bytes-r") is not None:
                    wan_tx_bytes = float(wan1.get("tx_bytes-r") or 0)
                    wan_tx = _format_speed_bytes(wan_tx_bytes)

            # 计算交换机 PoE 实时总供电瓦数与活跃端口数
            dev_poe = 0.0
            active_ports = 0
            total_ports = 0
            poe_ports: list[dict[str, Any]] = []
            for p in d.get("port_table") or []:
                total_ports += 1
                if p.get("up"):
                    active_ports += 1
                if p.get("poe_enable"):
                    try:
                        pw = float(p.get("poe_power", 0) or 0)
                        dev_poe += pw
                        if pw > 0:
                            poe_ports.append(
                                {
                                    "idx": p.get("port_idx"),
                                    "name": str(p.get("name") or f"Port {p.get('port_idx')}"),
                                    "watts": round(pw, 1),
                                }
                            )
                    except (TypeError, ValueError):
                        pass
            if dev_poe > 0:
                poe_total_w += dev_poe

            cpu_tag = f"CPU {int(round(float(cpu)))}%" if cpu is not None else ""
            mem_tag = f"RAM {int(round(float(mem)))}%" if mem is not None else ""
            up_tag = _format_uptime(uptime)
            load_tag = f"负载 {load_1_str}" if load_1_str else ""
            top_meta = " · ".join(x for x in (load_tag, up_tag) if x)

            if not online:
                hero_val = "离线"
                hero_label = ""
                right_lines = [ip]
            elif dtype in ("ugw", "udm", "uxg"):
                # 左下角显下行流量，右侧显 CPU 数据；右上角显系统负载与运行时长
                wan_obj = d.get("wan1") or d.get("uplink") or {}
                gw_rx = float(wan_obj.get("rx_bytes") or 0)
                gw_tx = float(wan_obj.get("tx_bytes") or 0)
                if gw_rx > 0:
                    hero_val = _format_bytes_compact(gw_rx, with_space=True)
                    hero_label = "下行流量"
                    flow_detail = f"↑{_format_bytes_compact(gw_tx)}" if gw_tx > 0 else ""
                    right_lines = [x for x in (cpu_tag or mem_tag or ip, flow_detail) if x]
                else:
                    hero_val = f"{int(round(float(cpu)))}%" if cpu is not None else "在线"
                    hero_label = "CPU" if cpu is not None else ""
                    right_lines = [x for x in (mem_tag, up_tag or ip) if x]
            elif dtype == "usw":
                p_str = f"{active_ports}口活跃" if active_ports > 0 else ""
                hero_val = f"{dev_poe:.1f}W" if dev_poe > 0 else "在线"
                hero_label = "PoE" if dev_poe > 0 else ""
                # 温度已统一在卡片右上角温区变色展示，右下角改显活跃端口与运行天数/内存
                right_lines = [x for x in (p_str, up_tag or mem_tag or ip) if x] or [ip]
            elif dtype == "uap":
                hero_val = f"{num_sta}"
                hero_label = "台连网"
                right_lines = [x for x in (cpu_tag, mem_tag) if x] or [up_tag or ip]
            else:
                hero_val = "在线"
                hero_label = ""
                right_lines = [ip]

            dev_rx_b = float(d.get("rx_bytes") or 0)
            dev_tx_b = float(d.get("tx_bytes") or 0)
            traffic_note = ""
            if dtype in ("ugw", "udm", "uxg"):
                wan_obj = d.get("wan1") or d.get("uplink") or {}
                if wan_obj.get("rx_bytes") or wan_obj.get("tx_bytes"):
                    dev_rx_b = float(wan_obj.get("rx_bytes") or 0)
                    dev_tx_b = float(wan_obj.get("tx_bytes") or 0)
                traffic_note = "WAN 累计 (开机起)"
            elif dtype == "usw":
                traffic_note = "上行口累计 (开机起)"
            elif dtype == "uap":
                ap_stat = (d.get("stat") or {}).get("ap") or {}
                if ap_stat.get("rx_bytes") is not None or ap_stat.get("tx_bytes") is not None:
                    # 带交换口的 AP（如 AC IW）顶层字段会叠加无线+有线造成重复计数，仅取纯无线射频流量
                    # 并转换为终端视角：ap.tx = 终端下行(↓)，ap.rx = 终端上行(↑)
                    dev_rx_b = float(ap_stat.get("tx_bytes") or 0)
                    dev_tx_b = float(ap_stat.get("rx_bytes") or 0)
                traffic_note = "无线端累计 (开机起)"

            devices_out.append(
                {
                    "name": name,
                    "ip": ip,
                    "mac": str(d.get("mac", "") or ""),
                    "model": str(d.get("model", "") or ""),
                    "version": str(d.get("version", "") or ""),
                    "type": dtype,
                    "order": type_order.get(dtype, 9),
                    "online": online,
                    "upgradable": upgradable,
                    "temp_c": temp_c,
                    "cpu_pct": int(round(float(cpu))) if cpu is not None else None,
                    "mem_pct": int(round(float(mem))) if mem is not None else None,
                    "load": load_tag,
                    "top_meta": top_meta,
                    "uptime_str": up_tag,
                    "num_sta": num_sta,
                    "active_ports": active_ports,
                    "total_ports": total_ports,
                    "poe_total_w": round(dev_poe, 1) if dev_poe > 0 else 0.0,
                    "poe_ports": poe_ports,
                    "rx_fmt": _format_bytes_compact(dev_rx_b, with_space=True),
                    "tx_fmt": _format_bytes_compact(dev_tx_b, with_space=True),
                    "traffic_note": traffic_note,
                    "hero_val": hero_val,
                    "hero_label": hero_label,
                    "right_lines": right_lines[:2],
                }
            )

        if wifi_clients == 0 and uap_clients_sum > 0:
            wifi_clients = uap_clients_sum
        total_clients = wifi_clients + lan_clients if (wifi_clients or lan_clients) else uap_clients_sum

        rx_hist, tx_hist, ts_hist = _record_wan_rate(wan_rx_bytes, wan_tx_bytes)

        devices_out.sort(key=lambda x: (x["order"], x["ip"]))
        clean_devices = [
            {k: v for k, v in item.items() if k != "order"}
            for item in devices_out[:6]
        ]
        gw_dev = next((x for x in devices_out if x.get("type") in ("ugw", "udm", "uxg")), None)
        state.unifi_last_error = ""
        state.cache["network"] = {
            "status": "ok",
            "error": "",
            "total_clients": total_clients,
            "wifi_clients": wifi_clients,
            "lan_clients": lan_clients,
            "wan_rx": wan_rx or "0 KB/s",
            "wan_tx": wan_tx or "0 KB/s",
            "wan_rx_history": rx_hist,
            "wan_tx_history": tx_hist,
            "wan_ts_history": ts_hist,
            "wan_latency_ms": wan_latency_ms,
            "wan_meta": {
                "wan_ip": wan_ip,
                "gateway": wan_gateway,
                "uptime_str": _format_uptime(wan_uptime_s) if wan_uptime_s else (gw_dev.get("uptime_str") if gw_dev else ""),
                "drops": wan_drops,
                "gw_rx_fmt": gw_dev.get("rx_fmt", "") if gw_dev else "",
                "gw_tx_fmt": gw_dev.get("tx_fmt", "") if gw_dev else "",
            },
            "poe_total_w": round(poe_total_w, 1),
            "devices": clean_devices,
        }
    except Exception as exc:
        state.unifi_last_error = f"{type(exc).__name__}: {exc}"
        logger.warning("UniFi Controller 拉取失败: %s", state.unifi_last_error)
        state.cache["network"]["status"] = "error"
        state.cache["network"]["error"] = f"连接异常: {type(exc).__name__}"


# =============================================================================
# 5. Immich 相册照片清单 + 预览图代理（3:4 竖框优先 + 横图自适应）
# =============================================================================
async def _list_immich_albums(
    client: httpx.AsyncClient, base_url: str, headers: dict[str, str]
) -> tuple[int, list[dict[str, Any]]]:
    """拉取自有与共享相册并按 id 去重"""
    seen: dict[str, dict[str, Any]] = {}
    status_code = 0
    for params in ({}, {"shared": "true"}):
        r = await client.get(
            f"{base_url}/api/albums", headers=headers, params=params, timeout=6.0
        )
        if not status_code:
            status_code = r.status_code
        if r.status_code == 200:
            for alb in r.json() or []:
                aid = str(alb.get("id", "")).strip()
                if aid and aid not in seen:
                    seen[aid] = alb
    return status_code, list(seen.values())


def _parse_immich_duration_sec(raw_dur: Any) -> float | None:
    """解析 Immich 视频时长字段（如 '0:00:15.320000' 或秒数）"""
    if raw_dur in (None, "", 0):
        return None
    if isinstance(raw_dur, (int, float)):
        return round(float(raw_dur), 1) if raw_dur > 0 else None
    text = str(raw_dur).strip()
    if not text:
        return None
    try:
        if ":" in text:
            parts = text.split(":")
            if len(parts) == 3:
                h, m, s = float(parts[0]), float(parts[1]), float(parts[2])
                total = h * 3600 + m * 60 + s
                return round(total, 1) if total > 0 else None
            if len(parts) == 2:
                m, s = float(parts[0]), float(parts[1])
                total = m * 60 + s
                return round(total, 1) if total > 0 else None
        val = float(text)
        return round(val, 1) if val > 0 else None
    except (TypeError, ValueError):
        return None


async def _search_immich_metadata_all(
    client: httpx.AsyncClient,
    base_url: str,
    headers: dict[str, str],
    base_query: dict[str, Any],
    max_pages: int = 10,
    page_size: int = 200,
) -> tuple[int, list[dict[str, Any]]]:
    """分页检索 Immich 元数据，避免单页 120 条上限截断相册"""
    collected: list[dict[str, Any]] = []
    last_status = 0
    for page in range(1, max_pages + 1):
        payload = {**base_query, "page": page, "size": page_size}
        r = await client.post(
            f"{base_url}/api/search/metadata",
            headers=headers,
            json=payload,
            timeout=10.0,
        )
        last_status = r.status_code
        if r.status_code != 200:
            break
        assets_obj = (r.json() or {}).get("assets") or {}
        items = assets_obj.get("items", []) or []
        collected.extend(items)
        if not assets_obj.get("nextPage") and len(items) < page_size:
            break
    return last_status, collected


async def fetch_immich_photos(client: httpx.AsyncClient) -> None:
    im_cfg = state.config.get("immich", {}) or {}
    base_url = str(im_cfg.get("url", "")).rstrip("/")
    api_key = str(im_cfg.get("api_key", "")).strip()
    if not base_url or not api_key:
        return

    headers = {"x-api-key": api_key, "Accept": "application/json"}
    album_id = str(im_cfg.get("album_id", "")).strip()
    album_name = str(im_cfg.get("album_name", "画屏精选")).strip()
    orientation_mode = str(im_cfg.get("orientation", "")).strip().lower()
    if not orientation_mode:
        orientation_mode = "landscape_only" if im_cfg.get("landscape_only") else "all"
    interval_sec = max(15, int(im_cfg.get("interval_sec", 60) or 60))
    include_videos = bool(im_cfg.get("include_videos", True))
    video_max_seconds = max(5, min(300, int(im_cfg.get("video_max_seconds", 30) or 30)))
    portrait_width_pct = max(42, min(100, int(im_cfg.get("portrait_width_pct", 65) or 65)))
    max_items = max(0, int(im_cfg.get("max_items", 0) or 0))

    try:
        if not album_id and album_name:
            _, albums = await _list_immich_albums(client, base_url, headers)
            for alb in albums:
                if str(alb.get("albumName", "")).strip().lower() == album_name.lower():
                    album_id = str(alb.get("id", ""))
                    break

        assets: list[dict[str, Any]] = []
        last_err = ""
        if album_id:
            r = await client.get(
                f"{base_url}/api/albums/{album_id}",
                params={"withoutAssets": "false"},
                headers=headers,
                timeout=10.0,
            )
            if r.status_code == 200:
                assets = (r.json() or {}).get("assets", []) or []
            else:
                last_err = f"GET /api/albums/{album_id} -> HTTP {r.status_code}"
                logger.warning("Immich 相册详情拉取失败: %s", last_err)

            # 若相册详情接口未返回 assets（部分版本或权限场景），回退按 albumIds 分页检索
            if not assets:
                alb_query: dict[str, Any] = {"albumIds": [album_id]}
                if not include_videos:
                    alb_query["type"] = "IMAGE"
                sr_status, sr_items = await _search_immich_metadata_all(
                    client, base_url, headers, alb_query
                )
                if sr_items:
                    assets = sr_items
                elif sr_status != 200 and not last_err:
                    last_err = f"POST /api/search/metadata(albumIds) -> HTTP {sr_status}"

        if not assets:
            fav_query: dict[str, Any] = {"isFavorite": True}
            if not include_videos:
                fav_query["type"] = "IMAGE"
            fav_status, fav_items = await _search_immich_metadata_all(
                client, base_url, headers, fav_query, max_pages=3, page_size=100
            )
            if fav_items:
                assets = fav_items
            elif fav_status != 200 and not last_err:
                last_err = f"POST /api/search/metadata(isFavorite) -> HTTP {fav_status}"

        photos_all: list[dict[str, Any]] = []
        photos_portrait: list[dict[str, Any]] = []
        photos_landscape: list[dict[str, Any]] = []
        skipped_non_media = 0

        today_d = datetime.now(TZ_CN).date()
        for a in assets:
            asset_type = str(a.get("type", "")).upper()
            if asset_type == "IMAGE":
                media_type = "image"
            elif asset_type == "VIDEO" and include_videos:
                media_type = "video"
            else:
                skipped_non_media += 1
                continue

            exif = a.get("exifInfo") or {}
            raw_w = int(exif.get("exifImageWidth") or 0)
            raw_h = int(exif.get("exifImageHeight") or 0)
            raw_ori = str(exif.get("orientation") or "").strip().lower()
            rotated_90 = raw_ori in {"5", "6", "7", "8"} or "90" in raw_ori or "270" in raw_ori
            w, h = (raw_h, raw_w) if (rotated_90 and raw_w and raw_h) else (raw_w, raw_h)
            is_landscape = bool(w and h and w > h * 1.05)

            raw_dt = str(exif.get("dateTimeOriginal") or a.get("fileCreatedAt") or "")
            date_label = raw_dt[:7].replace("-", ".") if len(raw_dt) >= 7 else ""
            ago_label = ""
            if len(raw_dt) >= 10:
                try:
                    p_date = date.fromisoformat(raw_dt[:10])
                    diff_days = (today_d - p_date).days
                    if diff_days >= 365:
                        ago_label = f"{diff_days // 365}年前"
                    elif diff_days >= 30:
                        ago_label = f"{diff_days // 30}个月前"
                    elif diff_days >= 1:
                        ago_label = f"{diff_days}天前"
                except ValueError:
                    pass
            city = str(exif.get("city") or exif.get("state") or "").strip()
            model = str(exif.get("model") or "").strip()
            meta_parts: list[str] = []
            if date_label:
                meta_parts.append(date_label)
            if ago_label:
                meta_parts.append(ago_label)
            if city:
                meta_parts.append(city)
            if model:
                meta_parts.append(model[:22])
            if not meta_parts:
                meta_parts.append("Immich 精选")

            aid = str(a.get("id", ""))
            if not aid:
                continue
            dur_sec = _parse_immich_duration_sec(a.get("duration")) if media_type == "video" else None
            item = {
                "id": aid,
                "media_type": media_type,
                "url": f"/api/photo/{aid}",
                "thumb_url": f"/api/photo/{aid}",
                "video_url": f"/api/video/{aid}" if media_type == "video" else "",
                "duration_sec": dur_sec,
                "meta": " · ".join(meta_parts),
                "w": w,
                "h": h,
                "is_landscape": is_landscape,
                "_sort_dt": raw_dt,
            }
            photos_all.append(item)
            if w and h:
                if is_landscape:
                    photos_landscape.append(item)
                else:
                    photos_portrait.append(item)
            else:
                photos_portrait.append(item)

        if orientation_mode == "portrait_only" and photos_portrait:
            photos_out = photos_portrait
        elif orientation_mode in ("landscape_only", "prefer_landscape") and photos_landscape:
            photos_out = photos_landscape
        else:
            photos_out = photos_all

        if photos_out:
            # 后端保持确定性排序，由前端维护不重复洗牌队列，避免 5 分钟轮询打断播放
            photos_out.sort(key=lambda x: (str(x.get("_sort_dt") or ""), str(x.get("id") or "")), reverse=True)
            for item in photos_out:
                item.pop("_sort_dt", None)
            if max_items > 0:
                photos_out = photos_out[:max_items]
            state.immich_last_error = ""
            state.cache["photos"] = {
                "status": "ok",
                "interval_sec": interval_sec,
                "portrait_width_pct": portrait_width_pct,
                "video_max_seconds": video_max_seconds,
                "items": photos_out,
            }
        else:
            if skipped_non_media > 0:
                last_err = f"相册内 {skipped_non_media} 个素材未纳入展示（非图片或未开启视频）"
            state.immich_last_error = last_err or "相册内暂无可展示内容"
            state.cache["photos"]["status"] = "empty"
            state.cache["photos"]["items"] = []
    except Exception as exc:
        state.immich_last_error = f"{type(exc).__name__}: {exc}"
        logger.warning("Immich 相册拉取失败: %s", state.immich_last_error)
        state.cache["photos"]["status"] = "error"


# =============================================================================
# 6. Mihomo (Clash Meta) REST API 聚合（策略组/节点 + 实时上下行 + 连接数）
# =============================================================================
_MIHOMO_SECRET_PLACEHOLDERS = ("", "YOUR_MIHOMO_SECRET", "CHANGE_ME")


def _extract_mihomo_delay(proxy_obj: dict[str, Any] | None) -> int | None:
    if not isinstance(proxy_obj, dict):
        return None
    hist = proxy_obj.get("history") or []
    for item in reversed(hist):
        if isinstance(item, dict):
            d = item.get("delay")
            if isinstance(d, (int, float)) and d > 0:
                return int(round(d))
    return None


def _resolve_mihomo_active(
    proxies: dict[str, Any], preferred_group: str = ""
) -> tuple[str, str, str, int | None, list[dict[str, Any]]]:
    """解析主策略组、二级策略组与最终生效节点，以及各主要策略组摘要"""
    group_types = {"selector", "urltest", "fallback", "loadbalance"}
    skip_names = {"GLOBAL", "DIRECT", "REJECT", "PASS"}

    def _find_group_key(name: str) -> str:
        if name in proxies:
            return name
        low = name.lower()
        for k in proxies:
            if k.lower() == low:
                return k
        return ""

    root_name = ""
    if preferred_group:
        root_name = _find_group_key(preferred_group)

    if not root_name:
        # 优先按 GLOBAL.all 的展示顺序找第一个非 DIRECT/REJECT 的 Selector
        global_obj = proxies.get("GLOBAL") or {}
        candidates: list[str] = []
        for cand in (global_obj.get("all") or []) + list(proxies.keys()):
            if cand in proxies and cand not in skip_names and cand not in candidates:
                candidates.append(cand)

        common_keywords = ("节点选择", "proxy", "select", "代理", "出国", "国外")
        for kw in common_keywords:
            for k in candidates:
                obj = proxies.get(k) or {}
                if str(obj.get("type", "")).lower() == "selector" and kw in k.lower():
                    root_name = k
                    break
            if root_name:
                break

        if not root_name:
            for k in candidates:
                obj = proxies.get(k) or {}
                if str(obj.get("type", "")).lower() == "selector" and str(obj.get("now", "")).upper() not in ("DIRECT", "REJECT", ""):
                    root_name = k
                    break

        if not root_name:
            for k in candidates:
                obj = proxies.get(k) or {}
                if str(obj.get("type", "")).lower() in group_types and obj.get("now"):
                    root_name = k
                    break

        if not root_name and "GLOBAL" in proxies and proxies["GLOBAL"].get("now"):
            root_name = "GLOBAL"

    via_group = ""
    leaf_node = ""
    delay_ms: int | None = None
    if root_name and root_name in proxies:
        cur = str((proxies[root_name] or {}).get("now") or "")
        visited = {root_name}
        hops: list[str] = []
        while cur and cur in proxies and cur not in visited and len(hops) < 5:
            visited.add(cur)
            p_obj = proxies[cur] or {}
            if p_obj.get("now"):
                hops.append(cur)
                cur = str(p_obj.get("now") or "")
            else:
                break
        leaf_node = cur or root_name
        if hops:
            via_group = hops[-1]
        delay_ms = _extract_mihomo_delay(proxies.get(leaf_node))

    groups_summary: list[dict[str, Any]] = []
    ordered_keys = (proxies.get("GLOBAL") or {}).get("all") or list(proxies.keys())
    seen_g: set[str] = set()
    for k in list(ordered_keys) + list(proxies.keys()):
        if k in seen_g or k in skip_names or k not in proxies:
            continue
        seen_g.add(k)
        obj = proxies.get(k) or {}
        ptype = str(obj.get("type", ""))
        if ptype.lower() not in group_types:
            continue
        now_sel = str(obj.get("now") or "")
        if not now_sel:
            continue
        groups_summary.append(
            {
                "name": k,
                "type": ptype,
                "now": now_sel,
                "delay_ms": _extract_mihomo_delay(proxies.get(now_sel)),
            }
        )
        if len(groups_summary) >= 8:
            break

    return root_name, via_group, leaf_node, delay_ms, groups_summary


async def fetch_mihomo(client: httpx.AsyncClient) -> None:
    m_cfg = state.config.get("mihomo", {}) or {}
    if m_cfg.get("enabled") is False:
        state.cache["mihomo"]["status"] = "disabled"
        return

    base_url = str(m_cfg.get("url", "")).rstrip("/")
    secret = str(m_cfg.get("secret", "")).strip()
    if secret in _MIHOMO_SECRET_PLACEHOLDERS:
        secret = ""
    preferred_group = str(m_cfg.get("group", "")).strip()
    ui_url = _sanitize_http_url(m_cfg.get("ui_url") or "https://metacubex.github.io/metacubexd/")
    node_panel_url = _sanitize_http_url(m_cfg.get("node_panel_url"))

    if not base_url:
        state.cache["mihomo"].update(
            {
                "status": "unconfigured",
                "url": ui_url,
                "node_panel_url": node_panel_url,
            }
        )
        return

    headers = {"Accept": "application/json"}
    if secret:
        headers["Authorization"] = f"Bearer {secret}"

    async def _read_one_traffic() -> tuple[float, float] | None:
        try:
            async with client.stream("GET", f"{base_url}/traffic", headers=headers, timeout=2.2) as sr:
                if sr.status_code != 200:
                    return None
                async for line in sr.aiter_lines():
                    s = line.strip()
                    if not s:
                        continue
                    obj = json.loads(s)
                    return float(obj.get("up", 0) or 0), float(obj.get("down", 0) or 0)
        except Exception:
            return None
        return None

    try:
        r_proxies, r_conns, traffic_sample = await asyncio.gather(
            client.get(f"{base_url}/proxies", headers=headers, timeout=4.0),
            client.get(f"{base_url}/connections", headers=headers, timeout=4.0),
            _read_one_traffic(),
        )

        if r_proxies.status_code in (401, 403) or r_conns.status_code in (401, 403):
            state.cache["mihomo"].update(
                {
                    "status": "auth_error",
                    "error": "需要配置 Mihomo Secret（401 未授权）",
                    "url": ui_url,
                    "node_panel_url": node_panel_url,
                }
            )
            return

        if r_proxies.status_code != 200:
            state.cache["mihomo"].update(
                {
                    "status": "error",
                    "error": f"Mihomo /proxies HTTP {r_proxies.status_code}",
                    "url": ui_url,
                    "node_panel_url": node_panel_url,
                }
            )
            return

        proxies = (r_proxies.json() or {}).get("proxies") or {}
        group_name, via_group, leaf_node, delay_ms, groups_summary = _resolve_mihomo_active(
            proxies, preferred_group
        )

        conns_count = 0
        up_total_b = 0.0
        down_total_b = 0.0
        mem_mb: float | None = None
        if r_conns.status_code == 200:
            cj = r_conns.json() or {}
            conns_list = cj.get("connections")
            if isinstance(conns_list, list):
                conns_count = len(conns_list)
            up_total_b = float(cj.get("uploadTotal") or 0)
            down_total_b = float(cj.get("downloadTotal") or 0)
            mem_raw = cj.get("memory")
            if isinstance(mem_raw, (int, float)) and mem_raw > 0:
                mem_mb = round(float(mem_raw) / (1024 * 1024), 1)

        now_t = time.time()
        if traffic_sample is not None:
            up_bps, down_bps = traffic_sample
        elif state.mihomo_prev_totals is not None and (now_t - state.mihomo_prev_totals[0]) >= 1.0:
            prev_t, prev_u, prev_d = state.mihomo_prev_totals
            dt = now_t - prev_t
            up_bps = max(0.0, (up_total_b - prev_u) / dt)
            down_bps = max(0.0, (down_total_b - prev_d) / dt)
        else:
            up_bps, down_bps = 0.0, 0.0
        state.mihomo_prev_totals = (now_t, up_total_b, down_total_b)

        state.cache["mihomo"] = {
            "status": "ok",
            "error": "",
            "group": group_name,
            "via_group": via_group,
            "node": leaf_node,
            "delay_ms": delay_ms,
            "up_str": _format_speed_bytes(up_bps),
            "down_str": _format_speed_bytes(down_bps),
            "connections": conns_count,
            "upload_total": _format_bytes_compact(up_total_b, with_space=True),
            "download_total": _format_bytes_compact(down_total_b, with_space=True),
            "memory_mb": mem_mb,
            "groups": groups_summary,
            "url": ui_url,
            "node_panel_url": node_panel_url,
        }
    except Exception as exc:
        logger.warning("Mihomo 状态拉取失败: %s", exc)
        state.cache["mihomo"].update(
            {
                "status": "error",
                "error": f"连接异常: {type(exc).__name__}",
                "url": ui_url,
                "node_panel_url": node_panel_url,
            }
        )


# =============================================================================
# 后台调度循环
# =============================================================================
async def background_poller(client: httpx.AsyncClient) -> None:
    refresh_cfg = state.config.get("refresh", {}) or {}
    fast_sec = max(10, int(refresh_cfg.get("fast_seconds", 10)))
    unifi_sec = max(fast_sec, int(refresh_cfg.get("unifi_seconds", 30)))
    beszel_sec = max(fast_sec, int(refresh_cfg.get("beszel_seconds", 60)))
    svc_sec = max(30, int(refresh_cfg.get("services_seconds", 120)))
    slow_sec = max(120, int(refresh_cfg.get("slow_seconds", 300)))

    last_unifi = 0.0
    last_beszel = 0.0
    last_svc = 0.0
    last_slow = 0.0

    while True:
        now = time.monotonic()
        tasks = [
            fetch_home_assistant(client),
            fetch_docker_containers(client),
            fetch_mihomo(client),
        ]
        if last_unifi == 0.0 or (now - last_unifi) >= unifi_sec:
            tasks.append(fetch_unifi())
            last_unifi = now
        if last_beszel == 0.0 or (now - last_beszel) >= beszel_sec:
            tasks.append(fetch_beszel(client))
            last_beszel = now
        if last_svc == 0.0 or (now - last_svc) >= svc_sec:
            tasks.append(fetch_services(client))
            last_svc = now
        if last_slow == 0.0 or (now - last_slow) >= slow_sec:
            tasks.append(fetch_immich_photos(client))
            tasks.append(fetch_weather_fallback(client))
            tasks.append(fetch_umami_stats(client))
            last_slow = now

        await asyncio.gather(*tasks, return_exceptions=True)
        if (
            not state.plug_energy_startup_task_started
            and (state.cache.get("home_assistant") or {}).get("status") == "ok"
        ):
            state.plug_energy_startup_task_started = True
            asyncio.create_task(_startup_backfill_all_plug_energy())
        state.updated_at = datetime.now(TZ_CN).isoformat(timespec="seconds")
        elapsed = time.monotonic() - now
        await asyncio.sleep(max(1.0, fast_sec - elapsed))


def _parse_float(val: Any) -> float | None:
    if val in (None, "", "--", "unavailable", "unknown"):
        return None
    try:
        return float(str(val).strip())
    except (TypeError, ValueError):
        return None


def _hysteresis_check(key: str, val: float | None, enter_ge: float, exit_lt: float) -> bool:
    """带回差的阈值判定，防止临界值附近频繁闪烁接管状态"""
    prev = state.hysteresis.get(key, False)
    if val is None:
        state.hysteresis[key] = False
        return False
    active = (val >= exit_lt) if prev else (val >= enter_ge)
    state.hysteresis[key] = active
    return active


def build_quick_links(cfg: dict[str, Any], services_cache: dict[str, Any]) -> list[dict[str, str]]:
    """汇总 Web 端可直达的域名/内网服务快捷入口（严格不含任何密钥）"""
    out: list[dict[str, str]] = []
    seen: set[str] = set()

    for ql in cfg.get("quick_links", []) or []:
        name = str(ql.get("name", "")).strip()
        url = _sanitize_http_url(ql.get("url"))
        lan_url = _sanitize_http_url(ql.get("lan_url"))
        if not name or (not url and not lan_url):
            continue
        key = name.lower()
        if key not in seen:
            seen.add(key)
            out.append(
                {
                    "name": name,
                    "url": url or lan_url,
                    "lan_url": lan_url,
                }
            )

    for s in services_cache.get("items") or []:
        sname = str(s.get("name", "")).strip()
        surl = _sanitize_http_url(s.get("url"))
        if sname and surl and sname.lower() not in seen:
            seen.add(sname.lower())
            out.append(
                {
                    "name": sname,
                    "url": surl,
                    "lan_url": "",
                }
            )
    return out[:16]


def build_events_and_summary(
    payload: dict[str, Any], cfg: dict[str, Any], use_hysteresis: bool = True
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    """计算统一三态情境事件列表 (P0/P1/P2) 与全局基础设施摘要"""
    events: list[dict[str, Any]] = []
    alerts_cfg = cfg.get("alerts", {}) or {}
    power_warn_w = float(alerts_cfg.get("power_warn_w", 4500))
    co2_warn = float(alerts_cfg.get("co2_warn_ppm", 1000))
    pm25_warn = float(alerts_cfg.get("pm25_warn", 75))

    def check_thresh(key: str, val: float | None, enter_ge: float, exit_lt: float) -> bool:
        if use_hysteresis:
            return _hysteresis_check(key, val, enter_ge, exit_lt)
        return val is not None and val >= enter_ge

    svc = payload.get("services") or {}
    svc_items = svc.get("items") or []
    svc_active = [x for x in svc_items if not x.get("paused")]
    svc_up = sum(1 for x in svc_active if x.get("up"))
    svc_down_names = [str(x.get("full_name") or x.get("name")) for x in svc_active if not x.get("up")]

    dk = payload.get("containers") or {}
    dk_items = dk.get("items") or []
    dk_down_raw = [
        (str(c.get("label") or c.get("name")), str(c.get("state") or "").strip())
        for c in dk_items
        if c.get("level") == "down"
    ]
    dk_warn_raw = [
        (str(c.get("label") or c.get("name")), str(c.get("http_code") or "").strip())
        for c in dk_items
        if c.get("level") == "warn" and c.get("http_ok") is False
    ]
    icloud_expired = [
        c for c in dk_items if str(c.get("icloud_status", "")) == "expired"
    ]

    srv_items = (payload.get("servers") or {}).get("items") or []
    net_items = (payload.get("network") or {}).get("devices") or []
    nodes_all = srv_items + net_items
    nodes_up = sum(1 for n in nodes_all if n.get("online"))
    nodes_down_names = [str(n.get("name", "节点")) for n in nodes_all if not n.get("online")]

    # --- P0: 基础设施故障 ---
    if svc_down_names:
        events.append(
            {
                "id": "svc_down",
                "priority": "P0",
                "level": "err",
                "takeover": "full",
                "title": "线上服务中断",
                "headline": " · ".join(svc_down_names[:4]),
                "detail": f"共 {len(svc_down_names)} 项监控探测异常，请检查对应服务或网络通道",
                "badge": f"P0 · {len(svc_down_names)} 项中断",
            }
        )
    if dk_down_raw:
        down_headline = " · ".join(n for n, _ in dk_down_raw[:3]) + (
            f" 等 {len(dk_down_raw)} 项" if len(dk_down_raw) > 3 else ""
        )
        uniq_states = {s for _, s in dk_down_raw if s}
        if uniq_states == {"unhealthy"}:
            down_detail = f"共 {len(dk_down_raw)} 个容器健康检查失败 (unhealthy)，请排查容器日志"
        else:
            st_parts = [f"{n}({s})" if s else n for n, s in dk_down_raw[:4]]
            down_detail = " · ".join(st_parts) + (
                f" 等 {len(dk_down_raw)} 个容器故障" if len(dk_down_raw) > 4 else "，请检查对应容器状态"
            )
        events.append(
            {
                "id": "docker_down",
                "priority": "P0",
                "level": "err",
                "takeover": "full",
                "title": "NAS 容器异常退出",
                "headline": down_headline,
                "detail": down_detail,
                "badge": f"P0 · {len(dk_down_raw)} 容器故障",
            }
        )
    if dk_warn_raw:
        def _fmt_probe_code(c_raw: str) -> str:
            low = c_raw.lower()
            if low == "timeout":
                return "超时"
            if low == "err":
                return "无响应"
            return c_raw

        warn_headline = " · ".join(n for n, _ in dk_warn_raw[:3]) + (
            f" 等 {len(dk_warn_raw)} 项" if len(dk_warn_raw) > 3 else ""
        )
        warn_parts = [
            f"{n}({_fmt_probe_code(code)})" if code else n
            for n, code in dk_warn_raw[:4]
        ]
        warn_detail = "HTTP 探活异常：" + " · ".join(warn_parts) + (
            f" 等 {len(dk_warn_raw)} 个" if len(dk_warn_raw) > 4 else ""
        )
        events.append(
            {
                "id": "docker_http_warn",
                "priority": "P1",
                "level": "warn",
                "takeover": "focus",
                "title": "容器 Web 访问异常",
                "headline": warn_headline,
                "detail": warn_detail,
                "badge": f"P1 · {len(dk_warn_raw)} 探活异常",
            }
        )
    if icloud_expired:
        events.append(
            {
                "id": "icloudpd_expired",
                "priority": "P1",
                "level": "warn",
                "takeover": "focus",
                "title": "iCloudPD 验证已失效",
                "headline": "需重新完成 Apple 2FA 验证",
                "detail": "iCloud 照片同步 Cookie 已过期，请在 NAS 终端执行重签验证",
                "badge": "P1 · iCloud 2FA",
            }
        )
    if nodes_down_names:
        events.append(
            {
                "id": "node_down",
                "priority": "P0",
                "level": "err",
                "takeover": "full",
                "title": "主机或网络节点离线",
                "headline": " · ".join(nodes_down_names[:4]),
                "detail": f"{len(nodes_down_names)} 台关键设备失去心跳响应",
                "badge": f"P0 · {len(nodes_down_names)} 节点离线",
            }
        )

    # --- P0: 硬件高温 ---
    hot_alerts: list[str] = []
    for n in srv_items:
        tc = _parse_float(n.get("temp_c"))
        if check_thresh(f"srv_hot:{n.get('name')}", tc, 75.0, 72.0):
            hot_alerts.append(f"{n.get('name')} {int(round(tc))}°C")
    for n in net_items:
        tc = _parse_float(n.get("temp_c"))
        if check_thresh(f"net_hot:{n.get('name')}", tc, 70.0, 67.0):
            hot_alerts.append(f"{n.get('name')} {int(round(tc))}°C")

    ha = payload.get("home_assistant") or {}
    ha_devs = ha.get("devices") or []
    ha_status_ok = str(ha.get("status", "ok")).lower() == "ok"
    ha_core_ready = (_parse_float(ha.get("power_w")) is not None) or any(
        (d.get("type") == "rooms" and any(str(r.get("temp", "")).replace("--", "").strip() for r in (d.get("rooms") or [])))
        or (d.get("type") not in ("plug", "plugs", "rooms") and str(d.get("main", "")) not in ("", "离线", "--"))
        for d in ha_devs
    )
    low_batt_rooms: list[str] = []
    plug_warns: list[tuple[str, str, str]] = []
    for d in ha_devs:
        if d.get("type") == "rooms":
            for r in d.get("rooms") or []:
                t_num = _parse_float(str(r.get("temp", "")).replace("°", ""))
                if r.get("warn") and not r.get("low_batt") and t_num is not None:
                    hot_alerts.append(f"{r.get('name')} {r.get('temp')}")
                if r.get("low_batt"):
                    low_batt_rooms.append(f"{r.get('name')} {r.get('low_batt')}")

    if hot_alerts:
        events.append(
            {
                "id": "hw_overheat",
                "priority": "P0",
                "level": "err",
                "takeover": "full",
                "title": "设备温度过高告警",
                "headline": " · ".join(hot_alerts[:3]),
                "detail": "请检查机柜散热风扇或设备通风口",
                "badge": "P0 · 高温告警",
            }
        )

    # --- P0: 全屋高功率持续预警 ---
    p_now = _parse_float(ha.get("power_w"))
    if use_hysteresis:
        if p_now is not None and p_now >= power_warn_w:
            state.high_power_streak += 1
        elif p_now is not None and p_now < power_warn_w * 0.85:
            state.high_power_streak = 0
        power_alert = state.high_power_streak >= 3
    else:
        power_alert = p_now is not None and p_now >= power_warn_w
    if power_alert and p_now is not None:
        events.append(
            {
                "id": "power_overload",
                "priority": "P0",
                "level": "err",
                "takeover": "full",
                "title": "全屋高功率持续预警",
                "headline": f"{int(round(p_now))} W",
                "detail": f"实时功率持续超过 {int(round(power_warn_w))} W 安全阈值，请留意大功率电器叠加",
                "badge": "P0 · 用电高载",
            }
        )

    # --- P0 / P1: 净水 TDS 与室内空气与洗烘 ---
    for d in ha_devs:
        dtype = d.get("type")
        dname = str(d.get("name", ""))

        if dtype == "laundry":
            ak = d.get("alert_kind")
            if ak == "done":
                done_tgt = d.get("done_target")
                left_m = int(d.get("done_left_min") or 10)
                if done_tgt == "both":
                    done_headline = "洗烘均已完工 · 请及时晾取"
                elif done_tgt == "dryer":
                    done_headline = "烘干完成 · 请及时取衣"
                else:
                    done_headline = "洗衣完成 · 请去阳台晾衣"
                events.append(
                    {
                        "id": "laundry_done",
                        "priority": "P1",
                        "level": "warn",
                        "takeover": "full",
                        "title": "阳台洗烘",
                        "headline": done_headline,
                        "detail": str(d.get("sub") or f"请及时处理（提示剩 {left_m} 分钟）"),
                        "badge": f"P1 · 剩 {left_m} 分",
                        "done_seq": int(d.get("done_seq") or 0),
                        "done_at": float(d.get("done_at") or 0.0),
                    }
                )
            elif ak == "running":
                events.append(
                    {
                        "id": "laundry_running",
                        "priority": "P1",
                        "level": "ok",
                        "takeover": "focus",
                        "title": "阳台洗烘进行中",
                        "headline": str(d.get("main") or "洗烘工作中"),
                        "detail": str(d.get("sub") or "运行中，完成后将大字提醒"),
                        "badge": "运行中",
                    }
                )

        elif dtype == "standard" and ("tds" in dname.lower() or "净水" in dname or "tds" in str(d.get("main", "")).lower()):
            tds_v = _parse_float(d.get("tds_out"))
            if tds_v is None:
                m_tds = re.search(r"([\d.]+)", str(d.get("main", "")))
                tds_v = _parse_float(m_tds.group(1)) if m_tds else None
            if check_thresh("tds_err", tds_v, 30.0, 25.0):
                events.append(
                    {
                        "id": "tds_err",
                        "priority": "P0",
                        "level": "err",
                        "takeover": "full",
                        "title": "净水器出水 TDS 严重超标",
                        "headline": f"出水 TDS {int(round(tds_v))}",
                        "detail": "水质已超出 30 安全线，建议暂停直饮并更换滤芯",
                        "badge": "P0 · 水质异常",
                    }
                )
            elif check_thresh("tds_warn", tds_v, 20.0, 18.0):
                events.append(
                    {
                        "id": "tds_warn",
                        "priority": "P1",
                        "level": "warn",
                        "takeover": "focus",
                        "title": "净水器出水 TDS 偏高",
                        "headline": f"出水 TDS {int(round(tds_v))}",
                        "detail": "接近滤芯寿命临界值，请近期安排更换",
                        "badge": "P1 · 水质关注",
                    }
                )

        elif dtype in ("plug", "plugs"):
            plug_list = (d.get("items") or []) if dtype == "plugs" else [d]
            for it in plug_list:
                if not (it.get("warn") and it.get("warn_reason")):
                    continue
                # HA 整体不可用或全屋核心传感器集体未就绪时，不将“离线/失联”级联误报为单台插座断电
                if (not ha_status_ok or not ha_core_ready) and (it.get("offline") or it.get("stale")):
                    continue
                p_nm = str(it.get("name", "插座"))
                sr = str(it.get("warn_short") or "").strip() or str(it["warn_reason"]).split("，")[0]
                dr = str(it["warn_reason"])
                last_rep = str(it.get("last_reported_str") or "").strip()
                last_age = str(it.get("last_reported_age") or "").strip()
                if (it.get("offline") or it.get("stale")) and last_rep:
                    dr += f"（上次上报 {last_rep}" + (f"，{last_age}" if last_age else "") + "）"
                plug_warns.append((p_nm, sr, dr))

        elif dtype == "standard" and d.get("sub_items"):
            co2_v: float | None = None
            pm25_v: float | None = None
            for si in d.get("sub_items") or []:
                lbl = str(si.get("label", "")).lower()
                if "co2" in lbl:
                    co2_v = _parse_float(si.get("raw"))
                elif "pm2.5" in lbl or "pm25" in lbl:
                    pm25_v = _parse_float(si.get("raw"))
            if co2_v is not None or pm25_v is not None:
                is_sev = check_thresh("air_sev_co2", co2_v, 1500.0, 1200.0) or check_thresh("air_sev_pm", pm25_v, 150.0, 115.0)
                is_mod = check_thresh("air_mod_co2", co2_v, co2_warn, 850.0) or check_thresh("air_mod_pm", pm25_v, pm25_warn, 50.0)
                if is_sev or is_mod:
                    parts = []
                    if co2_v is not None:
                        parts.append(f"CO₂ {int(round(co2_v))} ppm")
                    if pm25_v is not None:
                        parts.append(f"PM2.5 {int(round(pm25_v))}")
                    events.append(
                        {
                            "id": "air_bad",
                            "priority": "P1",
                            "level": "err" if is_sev else "warn",
                            "takeover": "full" if is_sev else "focus",
                            "title": "室内空气质量严重偏高" if is_sev else "室内空气偏闷 · 宜通风",
                            "headline": " · ".join(parts),
                            "detail": "建议立即开启新风机强力换气或开窗通风",
                            "badge": "P1 · 空气严重" if is_sev else "P1 · 宜通风",
                        }
                    )

    if low_batt_rooms:
        events.append(
            {
                "id": "low_batt",
                "priority": "P1",
                "level": "warn",
                "takeover": "focus",
                "title": "传感器低电量提醒",
                "headline": " · ".join(low_batt_rooms),
                "detail": "请准备纽扣电池更换",
                "badge": "P1 · 低电量",
            }
        )

    if plug_warns:
        if len(plug_warns) == 1:
            p_nm, p_sr, p_dr = plug_warns[0]
            plug_headline = f"{p_nm} · {p_sr}"
            plug_detail = p_dr
        else:
            plug_headline = " · ".join(f"{n}({sr})" for n, sr, _ in plug_warns[:3])
            plug_detail = "；".join(f"{n}：{dr}" for n, _, dr in plug_warns[:3])
        events.append(
            {
                "id": "plug_power_warn",
                "priority": "P1",
                "level": "warn",
                "takeover": "focus",
                "title": "关键插座供电异常",
                "headline": plug_headline,
                "detail": plug_detail,
                "badge": "P1 · 供电异常",
            }
        )

    # --- P1: 国网电费余额过低提醒（默认 <= 5 元才触发）---
    bal_warn_cny = float(alerts_cfg.get("balance_warn_cny", 5.0))
    bal_num = _parse_float(ha.get("balance_num"))
    if bal_num is not None and bal_num <= bal_warn_cny:
        events.append(
            {
                "id": "power_balance_low",
                "priority": "P1",
                "level": "warn",
                "takeover": "focus",
                "title": "电费余额预警",
                "headline": f"当前余额 ¥{bal_num:.2f}",
                "detail": f"国网账户余额已低于 ¥{bal_warn_cny:.0f}，请留意自动充值或手动续费",
                "badge": f"余额 ¥{bal_num:.1f}",
            }
        )

    prio_rank = {"P0": 0, "P1": 1, "P2": 2}
    take_rank = {"full": 0, "focus": 1, "none": 2}
    events.sort(key=lambda e: (prio_rank.get(e["priority"], 9), take_rank.get(e["takeover"], 9)))

    has_err = any(e["level"] == "err" for e in events)
    has_warn = any(e["level"] == "warn" for e in events)
    summary_level = "err" if has_err else ("warn" if has_warn else "ok")

    summary = {
        "level": summary_level,
        "services_up": svc_up,
        "services_total": len(svc_active),
        "containers_running": int(dk.get("running") or 0),
        "nodes_up": nodes_up,
        "nodes_total": len(nodes_all),
        "nodes_down": len(nodes_down_names),
    }
    return events, summary


def _apply_simulation(payload: dict[str, Any], simulate: str) -> dict[str, Any]:
    """仅在内存副本中注入场景仿真数据，供三端无头截图验收与预览，绝不污染真实缓存"""
    sim = str(simulate or "").strip().lower()
    if not sim:
        return payload
    data = copy.deepcopy(payload)
    ha = data.setdefault("home_assistant", {})
    devs = ha.setdefault("devices", [])

    if sim == "calm":
        for d in devs:
            if d.get("type") == "laundry":
                d.update(
                    {
                        "main": "待机",
                        "sub": "洗衣 / 烘干",
                        "dots": [
                            {"name": "洗衣机", "state": "standby", "status_text": "待机"},
                            {"name": "干衣机", "state": "standby", "status_text": "待机"},
                        ],
                        "alert_kind": "idle",
                        "active": False,
                        "warn": False,
                    }
                )
            if d.get("name") == "室内空气" and d.get("sub_items"):
                for si in d["sub_items"]:
                    if "co2" in str(si.get("label", "")).lower():
                        si["raw"] = "620"
                    if "pm2.5" in str(si.get("label", "")).lower():
                        si["raw"] = "22"
                d["air_grade"] = "空气优"
                d["sub"] = "CO2 620ppm · PM2.5 22μg/m³"
    elif sim == "laundry_run":
        for d in devs:
            if d.get("type") == "laundry":
                d.update(
                    {
                        "main": "洗衣脱水中",
                        "sub": "剩余 9 分钟",
                        "dots": [
                            {"name": "洗衣机", "state": "on", "status_text": "洗衣脱水中（剩余 9 分钟）"},
                            {"name": "干衣机", "state": "standby", "status_text": "待机"},
                        ],
                        "alert_kind": "running",
                        "washer_remaining_min": 9,
                        "active": True,
                        "warn": False,
                    }
                )
    elif sim == "laundry_done":
        for d in devs:
            if d.get("type") == "laundry":
                d.update(
                    {
                        "main": "洗衣完成 · 请晾衣",
                        "sub": "请及时前往阳台晾晒（提示剩 8 分钟）",
                        "dots": [
                            {"name": "洗衣机", "state": "warn", "status_text": "洗衣完成待晾（提示剩 8 分钟）"},
                            {"name": "干衣机", "state": "standby", "status_text": "待机"},
                        ],
                        "alert_kind": "done",
                        "done_target": "washer",
                        "done_left_min": 8,
                        "done_seq": 1,
                        "done_at": time.time(),
                        "active": False,
                        "warn": True,
                    }
                )
    elif sim == "incident":
        for d in devs:
            if d.get("type") == "laundry":
                d.update(
                    {
                        "main": "洗衣完成 · 请晾衣",
                        "sub": "请及时前往阳台晾晒（提示剩 6 分钟）",
                        "dots": [
                            {"name": "洗衣机", "state": "warn", "status_text": "洗衣完成待晾（提示剩 6 分钟）"},
                            {"name": "干衣机", "state": "standby", "status_text": "待机"},
                        ],
                        "alert_kind": "done",
                        "done_target": "washer",
                        "done_left_min": 6,
                        "done_seq": 1,
                        "done_at": time.time(),
                        "active": False,
                        "warn": True,
                    }
                )
        dk = data.setdefault("containers", {})
        for c in dk.get("items") or []:
            if str(c.get("name", "")).lower() in ("immich_server", "alist") or str(c.get("label", "")).lower() in ("immich server", "alist", "immich"):
                c["level"] = "down"
                c["state"] = "exited (137)"
        dk["down_count"] = 2
        svcs = data.setdefault("services", {})
        for s in svcs.get("items") or []:
            if s.get("name") == "HA":
                s["up"] = False
        svcs["down_count"] = 1
    elif sim == "air_warn":
        for d in devs:
            if d.get("sub_items"):
                for si in d["sub_items"]:
                    if "co2" in str(si.get("label", "")).lower():
                        si["raw"] = "1280"
                    if "pm2.5" in str(si.get("label", "")).lower():
                        si["raw"] = "84"
                d["air_grade"] = "宜通风"
                d["sub"] = "CO2 1280ppm · PM2.5 84μg/m³"
    return data


@asynccontextmanager
async def lifespan(_: FastAPI):
    async with httpx.AsyncClient(verify=False) as client:
        state.http_client = client
        task = asyncio.create_task(background_poller(client))
        logger.info("BOE Dashboard 后端启动完成，配置文件: %s", CONFIG_PATH)
        try:
            yield
        finally:
            task.cancel()
            state.http_client = None


class SelectiveGZipMiddleware:
    """仅对文本/JSON/SVG 等可压缩响应启用 GZip，跳过字体 WOFF2 与图片代理以节省 NAS CPU"""

    def __init__(self, app: Any, minimum_size: int = 1024, compresslevel: int = 5) -> None:
        self.app = app
        self.gzip_app = GZipMiddleware(app, minimum_size=minimum_size, compresslevel=compresslevel)

    async def __call__(self, scope: dict[str, Any], receive: Any, send: Any) -> None:
        if scope.get("type") == "http":
            path = str(scope.get("path", ""))
            if path.startswith("/fonts/") or path.startswith("/api/photo/") or path.startswith("/api/video/"):
                await self.app(scope, receive, send)
                return
        await self.gzip_app(scope, receive, send)


app = FastAPI(title="BOE E1s Dashboard", lifespan=lifespan)
app.add_middleware(SelectiveGZipMiddleware, minimum_size=1024, compresslevel=5)


@app.get("/api/dashboard")
async def get_dashboard(
    simulate: str = "",
    profile: str = "",
    lite: bool = False,
) -> dict[str, Any]:
    now = datetime.now(TZ_CN)
    ui_defaults = {
        "day_start": "07:00",
        "night_start": "20:00",
        "sleep_start": "23:00",
        "sleep_title": "夜深了，该准备休息了",
        "sleep_title_late": "已经很晚了，早点睡吧",
        "sound_enabled": True,
        "sound_volume": 0.85,
        "sound_quiet_start": "23:00",
        "sound_quiet_end": "07:00",
    }
    ui_merged = {**ui_defaults, **(state.config.get("ui") or {})}
    refresh_cfg = state.config.get("refresh", {}) or {}
    fast_sec = max(10, int(refresh_cfg.get("fast_seconds", 10)))
    prof = profile.strip().lower()
    payload = {
        "updated_at": state.updated_at,
        "refresh_interval_sec": fast_sec,
        "ui": ui_merged,
        "daily_note": build_daily_note(now),
        "quick_links": build_quick_links(state.config, state.cache.get("services") or {}),
        **state.cache,
    }
    if prof in ("web", "tv"):
        payload.pop("photos", None)
    is_sim = bool(simulate.strip())
    if is_sim:
        payload = _apply_simulation(payload, simulate)
    events, summary = build_events_and_summary(payload, state.config, use_hysteresis=not is_sim)
    payload["events"] = events
    payload["summary"] = summary
    return payload


_SAFE_ASSET_ID_RE = re.compile(r"^[A-Za-z0-9_-]+$")


@app.get("/api/scooter/image")
async def proxy_scooter_image() -> Response:
    """代理并内存缓存 HA 中九号 V30C 的官方透明车辆图片（24h TTL）"""
    sc = state.cache.get("scooter") or {}
    img_url = str(sc.get("image_url") or "").strip()
    if not img_url:
        raise HTTPException(status_code=404, detail="V30C 图片未就绪")
    now_ts = time.time()
    if (
        _SCOOTER_IMG_CACHE["bytes"]
        and _SCOOTER_IMG_CACHE["url"] == img_url
        and now_ts - float(_SCOOTER_IMG_CACHE["ts"]) < 86400.0
    ):
        return Response(
            content=_SCOOTER_IMG_CACHE["bytes"],
            media_type=_SCOOTER_IMG_CACHE["ctype"],
            headers={"Cache-Control": "public, max-age=86400"},
        )
    ha_cfg = state.config.get("home_assistant", {}) or {}
    headers: dict[str, str] = {"User-Agent": "BOE-Dashboard/3.1"}
    fetch_url = img_url
    if img_url.startswith("/"):
        base_url = str(ha_cfg.get("url", "")).rstrip("/")
        token = str(ha_cfg.get("token", "")).strip()
        fetch_url = f"{base_url}{img_url}"
        if token:
            headers["Authorization"] = f"Bearer {token}"
    try:
        async with httpx.AsyncClient(verify=False, timeout=8.0) as client:
            r = await client.get(fetch_url, headers=headers)
        if r.status_code != 200 or not r.content:
            raise HTTPException(status_code=502, detail="拉取车辆图片失败")
        ctype = r.headers.get("content-type", "image/png")
        _SCOOTER_IMG_CACHE.update({"ts": now_ts, "bytes": r.content, "ctype": ctype, "url": img_url})
        return Response(
            content=r.content,
            media_type=ctype,
            headers={"Cache-Control": "public, max-age=86400"},
        )
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"代理错误: {exc}")


@app.get("/api/photo/{asset_id}")
async def proxy_immich_photo(asset_id: str) -> Response:
    if not _SAFE_ASSET_ID_RE.fullmatch(asset_id):
        raise HTTPException(status_code=400, detail="非法素材 ID")
    im_cfg = state.config.get("immich", {}) or {}
    base_url = str(im_cfg.get("url", "")).rstrip("/")
    api_key = str(im_cfg.get("api_key", "")).strip()
    if not base_url or not api_key:
        raise HTTPException(status_code=404, detail="Immich 未配置")

    async def _fetch_thumb(client: httpx.AsyncClient) -> Response:
        r = None
        for size in ("preview", "thumbnail"):
            r = await client.get(
                f"{base_url}/api/assets/{asset_id}/thumbnail",
                params={"size": size},
                headers={"x-api-key": api_key},
                timeout=10.0,
            )
            if r.status_code == 200:
                break
        if r is None or r.status_code != 200:
            raise HTTPException(
                status_code=r.status_code if r is not None else 502,
                detail="图片获取失败",
            )
        return Response(
            content=r.content,
            media_type=r.headers.get("content-type", "image/jpeg"),
            headers={"Cache-Control": "public, max-age=86400"},
        )

    try:
        if state.http_client is not None:
            return await _fetch_thumb(state.http_client)
        async with httpx.AsyncClient(verify=False) as client:
            return await _fetch_thumb(client)
    except HTTPException:
        raise
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"代理错误: {exc}")


@app.get("/api/video/{asset_id}")
async def proxy_immich_video(asset_id: str, request: Request) -> StreamingResponse:
    """流式代理 Immich 服务端转码视频流（/video/playback），透传 Range 请求以适配低配 WebView"""
    if not _SAFE_ASSET_ID_RE.fullmatch(asset_id):
        raise HTTPException(status_code=400, detail="非法素材 ID")
    im_cfg = state.config.get("immich", {}) or {}
    base_url = str(im_cfg.get("url", "")).rstrip("/")
    api_key = str(im_cfg.get("api_key", "")).strip()
    if not base_url or not api_key:
        raise HTTPException(status_code=404, detail="Immich 未配置")

    req_headers: dict[str, str] = {"x-api-key": api_key}
    range_hdr = request.headers.get("range")
    if range_hdr:
        req_headers["Range"] = range_hdr

    client = httpx.AsyncClient(
        verify=False,
        timeout=httpx.Timeout(connect=10.0, read=30.0, write=10.0, pool=10.0),
    )

    target_url = f"{base_url}/api/assets/{asset_id}/video/playback"
    try:
        req = client.build_request("GET", target_url, headers=req_headers)
        r = await client.send(req, stream=True)
    except Exception as exc:
        await client.aclose()
        raise HTTPException(status_code=502, detail=f"视频代理连接失败: {exc}")

    if r.status_code >= 400:
        status_code = r.status_code
        await r.aclose()
        await client.aclose()
        raise HTTPException(status_code=status_code, detail="Immich 转码视频流不可用")

    resp_headers: dict[str, str] = {
        "Cache-Control": "public, max-age=86400",
        "Accept-Ranges": r.headers.get("accept-ranges", "bytes"),
    }
    for h_name in ("content-length", "content-range"):
        h_val = r.headers.get(h_name)
        if h_val:
            resp_headers[h_name.title()] = h_val

    async def _iter_stream():
        try:
            async for chunk in r.aiter_bytes(chunk_size=65536):
                yield chunk
        finally:
            await r.aclose()
            await client.aclose()

    return StreamingResponse(
        _iter_stream(),
        status_code=r.status_code,
        media_type=r.headers.get("content-type", "video/mp4"),
        headers=resp_headers,
    )


@app.get("/api/discover/ha")
async def discover_ha_entities() -> dict[str, Any]:
    """辅助排查接口：快速列出你家 HA 中的电表/设备/天气/待办实体 ID，方便填写 config.yaml"""
    ha_cfg = state.config.get("home_assistant", {}) or {}
    base_url = str(ha_cfg.get("url", "")).rstrip("/")
    token = str(ha_cfg.get("token", "")).strip()
    if not base_url or not token:
        return {"error": "请先在 config.yaml 中配置 home_assistant.url 和 token"}

    keywords = (
        "power", "energy", "electric", "meter", "电", "功率",
        "tds", "water", "净水", "filter", "滤芯",
        "air", "fresh", "pm25", "pm2_5", "新风",
        "wash", "dry", "洗衣", "烘干", "climate", "temperature", "humidity",
    )
    async with httpx.AsyncClient(verify=False) as client:
        r = await client.get(
            f"{base_url}/api/states",
            headers={"Authorization": f"Bearer {token}"},
            timeout=6.0,
        )
        if r.status_code != 200:
            return {"error": f"HA 请求失败 HTTP {r.status_code}"}

        todos, weathers, matched = [], [], []
        for s in r.json():
            eid = str(s.get("entity_id", ""))
            fname = str((s.get("attributes") or {}).get("friendly_name", ""))
            item = {
                "entity_id": eid,
                "name": fname,
                "state": s.get("state"),
                "unit": (s.get("attributes") or {}).get("unit_of_measurement", ""),
            }
            if eid.startswith("todo."):
                todos.append(item)
            elif eid.startswith("weather."):
                weathers.append(item)
            elif any(k in (eid + fname).lower() for k in keywords):
                matched.append(item)

        return {
            "tip": "复制下方需要的 entity_id 填入 config.yaml 后重启容器即可",
            "todos": todos,
            "weathers": weathers,
            "recommended_entities": matched[:80],
        }


@app.get("/api/discover/immich")
async def discover_immich(refresh: int = 0) -> dict[str, Any]:
    """辅助排查接口：查看 Immich 连通性、相册详情、素材类型与缩略图可读性；传 ?refresh=1 立即刷新缓存"""
    im_cfg = state.config.get("immich", {}) or {}
    base_url = str(im_cfg.get("url", "")).rstrip("/")
    api_key = str(im_cfg.get("api_key", "")).strip()
    if not base_url or not api_key:
        return {"error": "请先在 config.yaml 中配置 immich.url 和 api_key"}

    headers = {"x-api-key": api_key, "Accept": "application/json"}
    album_name = str(im_cfg.get("album_name", "画屏精选")).strip()
    album_id = str(im_cfg.get("album_id", "")).strip()

    try:
        async with httpx.AsyncClient(verify=False) as client:
            if refresh:
                await fetch_immich_photos(client)

            albums_status, raw_albums = await _list_immich_albums(client, base_url, headers)
            albums = []
            matched_id = album_id
            for alb in raw_albums:
                aid = str(alb.get("id", ""))
                aname = str(alb.get("albumName", ""))
                albums.append(
                    {
                        "id": aid,
                        "name": aname,
                        "asset_count": alb.get("assetCount"),
                    }
                )
                if not matched_id and album_name and aname.strip().lower() == album_name.lower():
                    matched_id = aid

            detail_status = None
            detail_error = ""
            raw_assets: list[dict[str, Any]] = []
            search_status = None
            search_count = None
            first_thumb_status = None

            if matched_id:
                dr = await client.get(
                    f"{base_url}/api/albums/{matched_id}",
                    params={"withoutAssets": "false"},
                    headers=headers,
                    timeout=8.0,
                )
                detail_status = dr.status_code
                if dr.status_code == 200:
                    raw_assets = (dr.json() or {}).get("assets", []) or []
                else:
                    detail_error = dr.text[:240]

                if not raw_assets:
                    sr = await client.post(
                        f"{base_url}/api/search/metadata",
                        headers=headers,
                        json={"albumIds": [matched_id], "size": 20},
                        timeout=8.0,
                    )
                    search_status = sr.status_code
                    if sr.status_code == 200:
                        items = ((sr.json() or {}).get("assets") or {}).get("items", []) or []
                        search_count = len(items)
                        raw_assets = items

            sample_assets = []
            for a in raw_assets[:5]:
                exif = a.get("exifInfo") or {}
                sample_assets.append(
                    {
                        "id": a.get("id"),
                        "type": a.get("type"),
                        "filename": a.get("originalFileName"),
                        "width": exif.get("exifImageWidth"),
                        "height": exif.get("exifImageHeight"),
                    }
                )

            if sample_assets and sample_assets[0].get("id"):
                tr = await client.get(
                    f"{base_url}/api/assets/{sample_assets[0]['id']}/thumbnail",
                    params={"size": "preview"},
                    headers={"x-api-key": api_key},
                    timeout=8.0,
                )
                first_thumb_status = tr.status_code

            cached_items = state.cache["photos"].get("items") or []
            return {
                "configured_album_name": album_name,
                "configured_album_id": album_id,
                "matched_album_id": matched_id,
                "albums_http_status": albums_status,
                "albums": albums,
                "album_detail_http_status": detail_status,
                "album_detail_error": detail_error,
                "album_raw_assets_count": len(raw_assets),
                "search_fallback_http_status": search_status,
                "search_fallback_count": search_count,
                "sample_assets": sample_assets,
                "first_thumbnail_http_status": first_thumb_status,
                "cached_photos_status": state.cache["photos"].get("status"),
                "cached_photos_count": len(cached_items),
                "cached_images_count": sum(1 for x in cached_items if x.get("media_type", "image") == "image"),
                "cached_videos_count": sum(1 for x in cached_items if x.get("media_type") == "video"),
                "last_error": state.immich_last_error,
            }
    except Exception as exc:
        return {"error": f"连接 Immich 失败: {exc}"}


@app.get("/api/discover/unifi")
async def discover_unifi() -> dict[str, Any]:
    """辅助排查接口（严格脱敏，不输出密码与 Cookie）：排查 UniFi Controller 登录与设备采集状态"""
    u_cfg = state.config.get("unifi", {}) or {}
    base_url = str(u_cfg.get("url", "")).rstrip("/")
    username = str(u_cfg.get("username", "")).strip()
    password = str(u_cfg.get("password", "")).strip()
    site = str(u_cfg.get("site", "default")).strip() or "default"
    if not base_url or not username or not password:
        return {"error": "请先在 config.yaml 中配置 unifi.url / username / password"}

    cookies, csrf, api_prefix, attempts = await _unifi_login(base_url, username, password)
    result: dict[str, Any] = {
        "configured_url": base_url,
        "configured_site": site,
        "configured_username": username,
        "login_ok": bool(cookies),
        "api_prefix": api_prefix,
        "login_attempts": attempts,
        "cached_network_status": state.cache["network"].get("status"),
        "cached_network_error": state.cache["network"].get("error", ""),
        "last_error": state.unifi_last_error,
    }
    if not cookies:
        return result

    try:
        req_headers = {"Accept": "application/json"}
        if csrf:
            req_headers["X-Csrf-Token"] = csrf
        async with httpx.AsyncClient(verify=False, follow_redirects=False) as uclient:
            r = await uclient.get(
                f"{base_url}{api_prefix}/api/s/{site}/stat/device",
                cookies=cookies,
                headers=req_headers,
                timeout=6.0,
            )
            result["devices_http_status"] = r.status_code
            if r.status_code == 200:
                devs = (r.json() or {}).get("data", []) or []
                result["devices_count"] = len(devs)
                result["devices"] = [
                    {
                        "name": d.get("name"),
                        "model": d.get("model"),
                        "type": d.get("type"),
                        "ip": d.get("ip"),
                        "state": d.get("state"),
                        "num_sta": d.get("num_sta"),
                        "temp": _extract_unifi_temp(d),
                    }
                    for d in devs
                ]
            else:
                result["devices_error"] = _parse_unifi_error_msg(r)
    except Exception as exc:
        result["devices_error"] = f"{type(exc).__name__}: {exc}"
    return result


@app.get("/api/discover/docker")
async def discover_docker() -> dict[str, Any]:
    """辅助排查接口：查看 docker.sock 只读挂载连通性与全部容器名列表"""
    await fetch_docker_containers(state.http_client, force_probe=True)
    d_cfg = state.config.get("docker", {}) or {}
    sock_path = str(d_cfg.get("socket", "/var/run/docker.sock")).strip() or "/var/run/docker.sock"
    return {
        "socket_path": sock_path,
        "socket_exists": Path(sock_path).exists(),
        **state.cache["containers"],
    }


@app.get("/api/discover/mihomo")
async def discover_mihomo() -> dict[str, Any]:
    """辅助排查接口（严格脱敏，不输出 Secret）：检查 Mihomo API 连通性与策略组解析结果"""
    m_cfg = state.config.get("mihomo", {}) or {}
    if state.http_client is not None:
        await fetch_mihomo(state.http_client)
    else:
        async with httpx.AsyncClient(verify=False) as client:
            await fetch_mihomo(client)
    return {
        "configured_url": str(m_cfg.get("url", "")).rstrip("/"),
        "secret_configured": str(m_cfg.get("secret", "")).strip() not in _MIHOMO_SECRET_PLACEHOLDERS,
        **state.cache["mihomo"],
    }


_FONT_MIME_MAP: dict[str, str] = {
    ".woff2": "font/woff2",
    ".woff": "font/woff",
    ".ttf": "font/ttf",
    ".otf": "font/otf",
}
_RECOMMENDED_FONT_FILES: tuple[str, ...] = (
    "PingFangSC-Regular.woff2",
    "PingFangSC-Medium.woff2",
    "PingFangSC-Semibold.woff2",
)


def _font_search_dirs() -> list[Path]:
    """返回本地自托管字体目录列表（优先读取 /config/fonts，兼容 app/static/fonts）"""
    candidates = [CONFIG_PATH.resolve().parent / "fonts", STATIC_DIR.resolve() / "fonts"]
    seen: list[Path] = []
    for d in candidates:
        if d not in seen:
            seen.append(d)
    return seen


def _find_font_file(filename: str) -> Path | None:
    if not filename or Path(filename).name != filename or filename.startswith("."):
        return None
    if Path(filename).suffix.lower() not in _FONT_MIME_MAP:
        return None
    for d in _font_search_dirs():
        target = d / filename
        if target.is_file():
            return target
    return None


@app.get("/fonts/{filename}")
async def serve_font(filename: str) -> FileResponse:
    """提供外置本地字体文件服务并附带长效强缓存"""
    target = _find_font_file(filename)
    if target is None:
        raise HTTPException(status_code=404, detail="Font file not found")
    mime = _FONT_MIME_MAP.get(target.suffix.lower(), "application/octet-stream")
    return FileResponse(
        target,
        media_type=mime,
        headers={
            "Cache-Control": "public, max-age=31536000, immutable",
            "Access-Control-Allow-Origin": "*",
        },
    )


@app.get("/api/discover/fonts")
async def discover_fonts() -> dict[str, Any]:
    """辅助排查接口：查看外置字体目录挂载情况与推荐苹方 WOFF2 就绪状态"""
    dirs = _font_search_dirs()
    found_files: list[dict[str, Any]] = []
    for d in dirs:
        if d.is_dir():
            for p in sorted(d.iterdir()):
                if p.is_file() and p.suffix.lower() in _FONT_MIME_MAP:
                    found_files.append(
                        {
                            "name": p.name,
                            "dir": str(d),
                            "size_kb": round(p.stat().st_size / 1024, 1),
                        }
                    )
    missing = [name for name in _RECOMMENDED_FONT_FILES if _find_font_file(name) is None]
    return {
        "search_dirs": [str(d) for d in dirs],
        "recommended_files": list(_RECOMMENDED_FONT_FILES),
        "ready": len(missing) == 0,
        "missing": missing,
        "found_files": found_files,
    }


@app.get("/api/service_history")
async def get_service_history(name: str, range: str = "24h") -> dict[str, Any]:
    """线上服务 24h / 7d / 30d 双视角历史统计、趋势聚合曲线与故障事件日志"""
    rng = range if range in ("24h", "7d", "30d") else "24h"
    svc_items = state.cache.get("services", {}).get("items") or []
    target_svc: dict[str, Any] | None = None
    name_low = name.strip().lower()
    for it in svc_items:
        if (
            str(it.get("name", "")).strip().lower() == name_low
            or str(it.get("full_name", "")).strip().lower() == name_low
        ):
            target_svc = it
            break
    if target_svc is None:
        raise HTTPException(status_code=404, detail="Service monitor not found")

    pkey = str(target_svc.get("full_name") or target_svc.get("name"))
    iv_sec = max(60, int(target_svc.get("interval_sec") or 600))
    now_i = int(time.time())
    if rng == "24h":
        window_sec, bucket_sec, lbl_fmt = 86400, 900, "%H:%M"
        ur_ratio = str(target_svc.get("uptime_1d") or "").strip()
    elif rng == "7d":
        window_sec, bucket_sec, lbl_fmt = 7 * 86400, 7200, "%m-%d %H:00"
        ur_ratio = str(target_svc.get("uptime_7d") or "").strip()
    else:
        window_sec, bucket_sec, lbl_fmt = 30 * 86400, 21600, "%m-%d"
        ur_ratio = str(target_svc.get("uptime_30d") or "").strip()

    start_ts = now_i - window_sec
    rows_by_src: dict[str, list[tuple[int, int, int, str]]] = {"os": [], "cn": []}
    earliest_ts: int | None = None
    try:
        if HISTORY_DB_PATH.is_file():
            with sqlite3.connect(HISTORY_DB_PATH, timeout=5.0) as conn:
                cur = conn.execute(
                    """
                    SELECT source, ts, up, ms, code FROM probe_samples
                    WHERE monitor_key = ? AND ts >= ?
                    ORDER BY ts ASC
                    """,
                    (pkey, start_ts),
                )
                for src, ts_v, up_v, ms_v, code_v in cur.fetchall():
                    if src in rows_by_src:
                        rows_by_src[src].append((int(ts_v), int(up_v), int(ms_v), str(code_v or "")))
                r_min = conn.execute(
                    "SELECT MIN(ts) FROM probe_samples WHERE monitor_key = ?",
                    (pkey,),
                ).fetchone()
                if r_min and r_min[0] is not None:
                    earliest_ts = int(r_min[0])
    except Exception as exc:
        logger.warning("读取监控历史失败: %s: %s", type(exc).__name__, exc)

    def _calc_summary(pts: list[tuple[int, int, int, str]], override_uptime: str = "") -> dict[str, Any]:
        total = len(pts)
        up_ms = sorted([ms for _, up, ms, _ in pts if up == 1 and ms > 0])
        down_cnt = sum(1 for _, up, _, _ in pts if up == 0)
        up_pct = ""
        if override_uptime:
            try:
                up_pct = f"{float(override_uptime):.2f}"
            except ValueError:
                up_pct = override_uptime
        elif total > 0:
            up_pct = f"{((total - down_cnt) / total) * 100.0:.2f}"
        avg_ms = int(round(sum(up_ms) / len(up_ms))) if up_ms else None
        max_ms = up_ms[-1] if up_ms else None
        min_ms = up_ms[0] if up_ms else None
        p95_ms = up_ms[min(len(up_ms) - 1, int(len(up_ms) * 0.95))] if up_ms else None
        return {
            "uptime_pct": up_pct,
            "avg_ms": avg_ms,
            "p95_ms": p95_ms,
            "max_ms": max_ms,
            "min_ms": min_ms,
            "samples": total,
            "down_count": down_cnt,
        }

    # 按时间桶聚合双线趋势数据（任何桶内只要有一次失败即标记 has_down）
    buckets: dict[int, dict[str, Any]] = {}
    for src in ("os", "cn"):
        for ts_v, up_v, ms_v, _ in rows_by_src[src]:
            b_ts = (ts_v // bucket_sec) * bucket_sec
            b = buckets.setdefault(
                b_ts,
                {"os_ms": [], "os_down": False, "cn_ms": [], "cn_down": False},
            )
            if up_v == 1 and ms_v > 0:
                b[f"{src}_ms"].append(ms_v)
            elif up_v == 0:
                b[f"{src}_down"] = True

    series: list[dict[str, Any]] = []
    if buckets:
        min_b = min(buckets.keys())
        max_b = max(buckets.keys())
        # 若窗口内数据较少，避免整段空白过多；从有效数据起点开始绘制至最新采样点
        cur_b = min_b
        while cur_b <= max_b:
            b = buckets.get(cur_b)
            dt_str = datetime.fromtimestamp(cur_b, TZ_CN).strftime(lbl_fmt)
            full_str = datetime.fromtimestamp(cur_b, TZ_CN).strftime("%m-%d %H:%M")
            if b:
                os_arr = b["os_ms"]
                cn_arr = b["cn_ms"]
                series.append(
                    {
                        "ts": cur_b,
                        "label": dt_str,
                        "full_time": full_str,
                        "os_ms": int(round(sum(os_arr) / len(os_arr))) if os_arr else None,
                        "os_down": bool(b["os_down"]),
                        "cn_ms": int(round(sum(cn_arr) / len(cn_arr))) if cn_arr else None,
                        "cn_down": bool(b["cn_down"]),
                    }
                )
            else:
                series.append(
                    {
                        "ts": cur_b,
                        "label": dt_str,
                        "full_time": full_str,
                        "os_ms": None,
                        "os_down": False,
                        "cn_ms": None,
                        "cn_down": False,
                    }
                )
            cur_b += bucket_sec

    # 合并故障事件：UptimeRobot 海外故障日志 + 本地 SQLite 国内连续中断事件
    events: list[dict[str, Any]] = []
    for lg in state.service_logs.get(pkey) or []:
        l_ts = int(lg.get("ts", 0))
        l_type = int(lg.get("type", 0))
        if l_type == 1 and l_ts >= start_ts:
            events.append(
                {
                    "ts": l_ts,
                    "time_str": datetime.fromtimestamp(l_ts, TZ_CN).strftime("%m-%d %H:%M"),
                    "source": "os",
                    "source_label": "海外",
                    "duration_sec": int(lg.get("duration", 0) or 0),
                    "reason": str(lg.get("reason") or "连接异常"),
                }
            )

    cn_pts = rows_by_src["cn"]
    streak_start: int | None = None
    streak_last: int | None = None
    streak_codes: list[str] = []
    streak_cnt = 0

    def _flush_cn_streak() -> None:
        nonlocal streak_start, streak_last, streak_codes, streak_cnt
        if streak_start is not None:
            dur = max(iv_sec, (streak_last or streak_start) - streak_start + iv_sec)
            reason_code = streak_codes[0] if streak_codes else "unreachable"
            reason_txt = "请求超时 (>12s)" if reason_code == "timeout" else f"访问失败 ({reason_code})"
            events.append(
                {
                    "ts": streak_start,
                    "time_str": datetime.fromtimestamp(streak_start, TZ_CN).strftime("%m-%d %H:%M"),
                    "source": "cn",
                    "source_label": "国内",
                    "duration_sec": dur,
                    "reason": f"{reason_txt} · 连续 {streak_cnt} 次",
                }
            )
        streak_start = None
        streak_last = None
        streak_codes = []
        streak_cnt = 0

    for ts_v, up_v, _, code_v in cn_pts:
        if up_v == 0:
            if streak_start is None:
                streak_start = ts_v
            streak_last = ts_v
            streak_cnt += 1
            if code_v and code_v not in streak_codes:
                streak_codes.append(code_v)
        else:
            _flush_cn_streak()
    _flush_cn_streak()

    events.sort(key=lambda x: x["ts"], reverse=True)
    span_hours = round(max(0.0, (now_i - earliest_ts) / 3600.0), 1) if earliest_ts else 0.0

    return {
        "name": str(target_svc.get("name") or pkey),
        "full_name": pkey,
        "url": str(target_svc.get("url") or ""),
        "extra_links": _resolve_service_extra_links(target_svc),
        "up": bool(target_svc.get("up")),
        "cn_up": target_svc.get("cn_up"),
        "ping_ms": target_svc.get("ping_ms"),
        "cn_ping_ms": target_svc.get("cn_ping_ms"),
        "interval_sec": iv_sec,
        "range": rng,
        "persisted": DATA_DIR_PERSISTED,
        "data_dir": str(DATA_DIR),
        "accumulated_hours": span_hours,
        "summary": {
            "os": _calc_summary(rows_by_src["os"], override_uptime=ur_ratio),
            "cn": _calc_summary(rows_by_src["cn"]),
        },
        "series": series,
        "events": events[:25],
    }


@app.get("/api/power_history")
async def get_power_history(range: str = "1h") -> dict[str, Any]:
    """查询家庭功率历史（1h 实时 REST 原始曲线 / 24h & 7d HA WS 长期统计时间加权均值与峰谷包络）"""
    rng = str(range or "1h").strip().lower()
    if rng not in ("1h", "24h", "7d"):
        rng = "1h"

    range_sec_map = {"1h": 3600, "24h": 86400, "7d": 7 * 86400}
    bucket_sec_map = {"1h": 15, "24h": 300, "7d": 1800}
    gap_sec_map = {"1h": 300, "24h": 1200, "7d": 7200}
    now_i = int(time.time())
    range_sec = range_sec_map[rng]
    since_ts = now_i - range_sec
    bucket_sec = bucket_sec_map[rng]
    gap_sec = gap_sec_map[rng]

    ha_cfg = state.config.get("home_assistant", {}) or {}
    power_ent = str(ha_cfg.get("power_entity", "")).strip()
    ha = state.cache.get("home_assistant") or {}
    cur_w_raw = _parse_float(ha.get("power_w"))
    cur_w_int = int(round(cur_w_raw)) if cur_w_raw is not None else None

    def _build_power_resp(
        summary_obj: dict[str, Any],
        series_list: list[dict[str, Any]],
        earliest_ts: int,
        data_mode: str,
        degraded: bool,
        source_desc: str,
    ) -> dict[str, Any]:
        span_hours = round(max(0.0, (now_i - earliest_ts) / 3600.0), 1) if earliest_ts else 0.0
        return {
            "range": rng,
            "range_start_ts": since_ts,
            "range_end_ts": now_i,
            "gap_sec": gap_sec,
            "data_mode": data_mode,
            "degraded": degraded,
            "source_desc": source_desc,
            "persisted": DATA_DIR_PERSISTED,
            "data_dir": str(DATA_DIR),
            "accumulated_hours": span_hours,
            "summary": summary_obj,
            "series": series_list,
        }

    # 1) 24h / 7d 优先使用 HA WebSocket 长期统计（5minute / hour，原生时间加权 mean/min/max）
    if rng in ("24h", "7d") and power_ent:
        stat_rows = await _fetch_ha_power_statistics(power_ent, rng)
        if stat_rows:
            stat_rows_in = [b for b in stat_rows if b["ts"] >= since_ts - (300 if rng == "24h" else 3600)]
            if not stat_rows_in:
                stat_rows_in = stat_rows
            peak_b = max(stat_rows_in, key=lambda x: x["max"])
            min_b = min(stat_rows_in, key=lambda x: x["min"])
            avg_w = int(round(sum(x["mean"] for x in stat_rows_in) / len(stat_rows_in)))
            peak_dt = datetime.fromtimestamp(peak_b["ts"], tz=TZ_CN)
            series_stat: list[dict[str, Any]] = []
            for b in stat_rows_in:
                dt = datetime.fromtimestamp(b["ts"], tz=TZ_CN)
                series_stat.append(
                    {
                        "ts": b["ts"],
                        "label": dt.strftime("%H:%M") if rng == "24h" else dt.strftime("%m/%d"),
                        "full_time": dt.strftime("%m-%d %H:%M"),
                        "w": int(round(b["mean"])),
                        "min_w": int(round(b["min"])),
                        "max_w": int(round(b["max"])),
                    }
                )
            summary_stat = {
                "current_w": cur_w_int if cur_w_int is not None else int(round(stat_rows_in[-1]["mean"])),
                "peak_w": int(round(peak_b["max"])),
                "peak_time": peak_dt.strftime("%m-%d %H:%M"),
                "avg_w": avg_w,
                "min_w": int(round(min_b["min"])),
                "samples": len(stat_rows_in),
                "bucket_unit": "5 分钟桶" if rng == "24h" else "小时桶",
            }
            desc_stat = (
                "HA 5 分钟长期统计 · 时间加权均值"
                if rng == "24h"
                else "HA 1 小时长期统计 · 时间加权均值"
            )
            return _build_power_resp(
                summary_obj=summary_stat,
                series_list=series_stat,
                earliest_ts=stat_rows_in[0]["ts"],
                data_mode="stat",
                degraded=False,
                source_desc=desc_stat,
            )

    # 2) 1h 实时模式 或 WS 统计不可用时降级走 REST（带 end_time + minimal_response=1 + no_attributes=1）
    raw_rows: list[tuple[int, float]] = []
    earliest_ts = 0
    now_mono = time.monotonic()
    cached_entry = state.ha_power_history_cache.get(rng)
    if cached_entry and (now_mono - cached_entry[0]) < 60.0 and cached_entry[1]:
        raw_rows = [(t, float(w)) for t, w in cached_entry[1] if t >= since_ts]
        if raw_rows:
            earliest_ts = raw_rows[0][0]
    elif power_ent:
        base_url = str(ha_cfg.get("url", "")).rstrip("/")
        token = str(ha_cfg.get("token", "")).strip()
        if base_url and token:
            start_iso = datetime.fromtimestamp(since_ts, tz=TZ_CN).isoformat(timespec="seconds")
            end_iso = datetime.fromtimestamp(now_i, tz=TZ_CN).isoformat(timespec="seconds")
            rest_timeout = 8.0 if rng == "1h" else 15.0
            client = state.http_client
            close_after = False
            if client is None:
                client = httpx.AsyncClient(timeout=rest_timeout)
                close_after = True
            try:
                resp = await client.get(
                    f"{base_url}/api/history/period/{start_iso}",
                    params={
                        "filter_entity_id": power_ent,
                        "end_time": end_iso,
                        "minimal_response": "1",
                        "no_attributes": "1",
                    },
                    headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
                    timeout=rest_timeout,
                )
                if resp.status_code == 200:
                    arr = resp.json() or []
                    if arr and isinstance(arr[0], list):
                        parsed_rows = _parse_ha_rest_history_with_anchor(
                            arr[0],
                            since_ts=since_ts,
                            upper_ts=now_i + 60,
                            as_int=True,
                        )
                        if parsed_rows:
                            # 仅缓存成功且非空的结果
                            state.ha_power_history_cache[rng] = (
                                time.monotonic(),
                                [(t, int(round(w))) for t, w in parsed_rows],
                            )
                            raw_rows = [(t, w) for t, w in parsed_rows if t >= since_ts]
                            if raw_rows:
                                earliest_ts = raw_rows[0][0]
            except Exception as exc:
                logger.warning("读取 HA 功率历史失败(%s): %s", rng, exc)
            finally:
                if close_after:
                    await client.aclose()

    # 仅 1h 允许回退内存近 1 小时缓存；24h / 7d 绝不用 1h 内存冒充
    if not raw_rows and rng == "1h" and state.power_history:
        raw_rows = [(t, float(w)) for t, w in state.power_history if t >= since_ts]
        if raw_rows and not earliest_ts:
            earliest_ts = raw_rows[0][0]

    if not raw_rows:
        degraded_flag = rng in ("24h", "7d")
        desc_empty = (
            "HA 历史拉取暂时超时，请稍后重试"
            if degraded_flag
            else "HA 实时原始历史 · 暂无采样点"
        )
        return _build_power_resp(
            summary_obj={
                "current_w": cur_w_int,
                "peak_w": None,
                "peak_time": "",
                "avg_w": None,
                "min_w": None,
                "samples": 0,
            },
            series_list=[],
            earliest_ts=0,
            data_mode="stat" if degraded_flag else "raw",
            degraded=degraded_flag,
            source_desc=desc_empty,
        )

    peak_row = max(raw_rows, key=lambda x: x[1])
    min_row = min(raw_rows, key=lambda x: x[1])
    tw_avg = _calc_time_weighted_avg(raw_rows, since_ts, now_i)
    avg_w_raw = int(round(tw_avg)) if tw_avg is not None else int(round(sum(w for _, w in raw_rows) / len(raw_rows)))
    peak_dt = datetime.fromtimestamp(peak_row[0], tz=TZ_CN)
    summary_raw = {
        "current_w": cur_w_int if cur_w_int is not None else int(round(raw_rows[-1][1])),
        "peak_w": int(round(peak_row[1])),
        "peak_time": peak_dt.strftime("%H:%M:%S" if rng == "1h" else "%m-%d %H:%M"),
        "avg_w": avg_w_raw,
        "min_w": int(round(min_row[1])),
        "samples": len(raw_rows),
    }

    series_raw: list[dict[str, Any]] = []
    if rng == "1h" and len(raw_rows) <= 240:
        for ts_v, w_v in raw_rows:
            dt = datetime.fromtimestamp(ts_v, tz=TZ_CN)
            wi = int(round(w_v))
            series_raw.append(
                {
                    "ts": ts_v,
                    "label": dt.strftime("%H:%M"),
                    "full_time": dt.strftime("%H:%M:%S"),
                    "w": wi,
                    "min_w": wi,
                    "max_w": wi,
                }
            )
        out_mode = "raw"
        out_desc = "HA 实时原始历史 · 时间加权均值"
    else:
        b_rows = _bucket_raw_power_time_weighted(raw_rows, since_ts, now_i, bucket_sec)
        for b in b_rows:
            dt = datetime.fromtimestamp(b["ts"], tz=TZ_CN)
            if rng == "1h":
                lbl = dt.strftime("%H:%M")
                ft = dt.strftime("%H:%M:%S")
            elif rng == "24h":
                lbl = dt.strftime("%H:%M")
                ft = dt.strftime("%m-%d %H:%M")
            else:
                lbl = dt.strftime("%m/%d")
                ft = dt.strftime("%m-%d %H:%M")
            series_raw.append(
                {
                    "ts": b["ts"],
                    "label": lbl,
                    "full_time": ft,
                    "w": int(round(b["mean"])),
                    "min_w": int(round(b["min"])),
                    "max_w": int(round(b["max"])),
                }
            )
        out_mode = "stat" if rng in ("24h", "7d") else "raw"
        out_desc = (
            "HA 实时原始历史 · 时间加权均值"
            if rng == "1h"
            else "HA 原始历史降级聚合 · 时间加权均值"
        )

    return _build_power_resp(
        summary_obj=summary_raw,
        series_list=series_raw,
        earliest_ts=earliest_ts,
        data_mode=out_mode,
        degraded=False,
        source_desc=out_desc,
    )


def _iter_plug_configs() -> list[tuple[str, str, str]]:
    """遍历已配置的 type=plug / type=plugs 子项，返回所有非空 power_entity 的 (name, power_entity, energy_entity)"""
    ha_cfg = state.config.get("home_assistant", {}) or {}
    devs = ha_cfg.get("devices") or []
    out: list[tuple[str, str, str]] = []
    for dc in devs:
        if not isinstance(dc, dict):
            continue
        k = str(dc.get("type", "")).strip().lower()
        if k == "plug":
            ent = str(dc.get("entity", "")).strip()
            if ent:
                d_name = str(dc.get("name", "")).strip() or "智能插座"
                out.append((d_name, ent, str(dc.get("energy_entity", "")).strip()))
        elif k == "plugs":
            for i, sub in enumerate(dc.get("items") or []):
                if not isinstance(sub, dict):
                    continue
                ent = str(sub.get("entity", "")).strip()
                if ent:
                    d_name = str(sub.get("name", "")).strip() or f"插座 {i + 1}"
                    out.append((d_name, ent, str(sub.get("energy_entity", "")).strip()))
    return out


def _find_plug_full_config(name: str = "") -> tuple[str, str, str]:
    """按名称查找插座配置，返回 (name, power_entity_id, energy_entity_id)"""
    plugs = _iter_plug_configs()
    target = str(name or "").strip()
    if not target:
        return plugs[0] if plugs else ("", "", "")
    for item in plugs:
        if item[0] == target:
            return item
    return "", "", ""


def _list_plug_energy_configs() -> list[tuple[str, str, str]]:
    """返回所有已配置非空 energy_entity 的插座"""
    return [item for item in _iter_plug_configs() if item[2]]


def _find_plug_config(name: str = "") -> tuple[str, str]:
    """兼容旧调用：返回 (name, power_entity_id)"""
    p_name, p_ent, _ = _find_plug_full_config(name)
    return p_name, p_ent


def _calc_energy_share(part_kwh: float | None, total_kwh: float | None) -> float | None:
    if part_kwh is None or total_kwh is None or total_kwh <= 0.5 or part_kwh < 0:
        return None
    pct = round(part_kwh / total_kwh * 100.0, 1)
    if pct > 100.0:
        return None
    return pct


def _prev_month_ym(cur_dt: datetime) -> str:
    if cur_dt.month == 1:
        return f"{cur_dt.year - 1:04d}-12"
    return f"{cur_dt.year:04d}-{cur_dt.month - 1:02d}"


def _load_plug_energy_daily_rows(energy_entity: str) -> dict[str, float]:
    day_rows: dict[str, float] = {}
    if not energy_entity or not HISTORY_DB_PATH.is_file():
        return day_rows
    try:
        with sqlite3.connect(HISTORY_DB_PATH, timeout=5.0) as conn:
            for r_day, r_kwh in conn.execute(
                "SELECT day, kwh FROM plug_energy_daily WHERE entity = ? ORDER BY day ASC",
                (energy_entity,),
            ).fetchall():
                day_rows[str(r_day)] = max(0.0, float(r_kwh or 0.0))
    except Exception as exc:
        logger.warning("读取插座用电日归档失败 (%s): %s: %s", energy_entity, type(exc).__name__, exc)
    return day_rows


def _aggregate_plug_energy_kwh(
    day_rows: dict[str, float],
    now_dt: datetime | None = None,
) -> dict[str, Any]:
    """基于已读取的 day_rows 聚合纯 kWh 数值（无数据库 I/O）"""
    cur_dt = _to_cn_dt(now_dt)
    today_str = cur_dt.strftime("%Y-%m-%d")
    cur_ym = cur_dt.strftime("%Y-%m")
    prev_ym = _prev_month_ym(cur_dt)
    cur_year = cur_dt.strftime("%Y")

    today_kwh = 0.0
    month_kwh = 0.0
    prev_month_sum = 0.0
    has_prev_month = False
    year_kwh = 0.0

    for d_s, k_v in day_rows.items():
        if d_s == today_str:
            today_kwh += k_v
        if d_s.startswith(cur_ym + "-"):
            month_kwh += k_v
        if d_s.startswith(prev_ym + "-"):
            prev_month_sum += k_v
            has_prev_month = True
        if d_s.startswith(cur_year + "-"):
            year_kwh += k_v

    return {
        "today_kwh": round(today_kwh, 2),
        "month_kwh": round(month_kwh, 2),
        "prev_month_kwh": round(prev_month_sum, 2) if has_prev_month else None,
        "year_kwh": round(year_kwh, 2),
        "tracked_days": len(day_rows),
    }


def _load_home_energy_daily_cached(
    today_live_kwh_num: float | None = None,
) -> dict[str, float]:
    """读取全屋总电表按日用电量（60s 缓存），并对今日值与实时基线口径对齐"""
    total_ep_ent = str((state.config.get("home_assistant") or {}).get("total_ep_entity", "")).strip()
    if not total_ep_ent:
        return {}
    now_t = time.monotonic()
    cached_ts, cached_rows = state.home_energy_daily_cache
    if cached_rows and (now_t - cached_ts) < 60.0:
        rows = dict(cached_rows)
    else:
        rows = _load_plug_energy_daily_rows(total_ep_ent)
        if rows:
            state.home_energy_daily_cache = (now_t, rows)
        rows = dict(rows)
    if today_live_kwh_num is not None:
        today_str = datetime.now(TZ_CN).strftime("%Y-%m-%d")
        rows[today_str] = max(0.0, float(today_live_kwh_num))
    return rows


def _calc_aligned_share(
    plug_rows: dict[str, float] | None,
    home_rows: dict[str, float] | None,
    prefix: str,
    expected_days: int,
    fallback_part_kwh: float | None,
    fallback_total_kwh: float | None,
) -> tuple[float | None, int, bool]:
    """按同期覆盖日期对齐计算子插座占全屋比例，返回 (share_pct, aligned_days, is_partial)"""
    if plug_rows and home_rows:
        aligned_days = [
            d for d in plug_rows
            if d.startswith(prefix) and d in home_rows
        ]
        if aligned_days:
            part_sum = sum(plug_rows[d] for d in aligned_days)
            home_sum = sum(home_rows[d] for d in aligned_days)
            pct = _calc_energy_share(part_sum, home_sum)
            is_partial = len(aligned_days) < max(1, expected_days)
            return pct, len(aligned_days), is_partial
    pct_fb = _calc_energy_share(fallback_part_kwh, fallback_total_kwh)
    return pct_fb, 0, False


def _attach_energy_cost_and_share(
    base_kwh: dict[str, Any],
    unit_price: float,
    month_total_kwh: float | None = None,
    prev_month_total_kwh: float | None = None,
    year_total_kwh: float | None = None,
    plug_rows: dict[str, float] | None = None,
    home_rows: dict[str, float] | None = None,
    now_dt: datetime | None = None,
) -> dict[str, Any]:
    """统一为纯 kWh 聚合字典附加估算电费与严格同期对齐的全屋占比"""
    price = float(unit_price) if unit_price and unit_price > 0 else 0.60
    pm = base_kwh.get("prev_month_kwh")
    cur_dt = _to_cn_dt(now_dt)
    cur_ym = cur_dt.strftime("%Y-%m")
    prev_ym = _prev_month_ym(cur_dt)
    cur_year = cur_dt.strftime("%Y")

    pm_y, pm_m = int(prev_ym[:4]), int(prev_ym[5:7])
    prev_month_days = calendar.monthrange(pm_y, pm_m)[1]
    expected_month_days = cur_dt.day
    expected_year_days = cur_dt.timetuple().tm_yday

    # 本月 fallback 取 max(ESP32本月, 国网本月) 避免滞后
    fb_month_total = month_total_kwh
    if home_rows:
        esp_cm = sum(v for d, v in home_rows.items() if d.startswith(cur_ym + "-"))
        if esp_cm > 0 and (fb_month_total is None or esp_cm > fb_month_total):
            fb_month_total = esp_cm

    m_pct, m_days, m_partial = _calc_aligned_share(
        plug_rows, home_rows, cur_ym + "-", expected_month_days, base_kwh["month_kwh"], fb_month_total
    )
    pm_pct, pm_days, pm_partial = (
        _calc_aligned_share(
            plug_rows, home_rows, prev_ym + "-", prev_month_days, pm, prev_month_total_kwh
        )
        if pm is not None
        else (None, 0, False)
    )
    y_pct, y_days, y_partial = _calc_aligned_share(
        plug_rows, home_rows, cur_year + "-", expected_year_days, base_kwh["year_kwh"], year_total_kwh
    )

    return {
        "today_kwh": base_kwh["today_kwh"],
        "today_cost": round(float(base_kwh["today_kwh"]) * price, 2),
        "month_kwh": base_kwh["month_kwh"],
        "month_cost": round(float(base_kwh["month_kwh"]) * price, 2),
        "month_share_pct": m_pct,
        "month_share_days": m_days,
        "month_share_partial": m_partial,
        "prev_month_kwh": pm,
        "prev_month_cost": round(float(pm) * price, 2) if pm is not None else None,
        "prev_month_share_pct": pm_pct,
        "prev_month_share_days": pm_days,
        "prev_month_share_partial": pm_partial,
        "year_kwh": base_kwh["year_kwh"],
        "year_cost": round(float(base_kwh["year_kwh"]) * price, 2),
        "year_share_pct": y_pct,
        "year_share_days": y_days,
        "year_share_partial": y_partial,
        "unit_price": round(price, 4),
        "tracked_days": base_kwh["tracked_days"],
    }


def _build_plug_energy_summary(
    energy_entity: str,
    unit_price: float,
    month_total_kwh: float | None = None,
    prev_month_total_kwh: float | None = None,
    year_total_kwh: float | None = None,
    now_dt: datetime | None = None,
    day_rows: dict[str, float] | None = None,
    today_live_kwh_num: float | None = None,
) -> dict[str, Any]:
    """汇总今日 / 本月 / 上月 / 本年用电量、电费与同期对齐全屋占比（支持复用已查询的 day_rows）"""
    rows = day_rows if day_rows is not None else _load_plug_energy_daily_rows(energy_entity)
    base_kwh = _aggregate_plug_energy_kwh(rows, now_dt=now_dt)
    home_rows = _load_home_energy_daily_cached(today_live_kwh_num=today_live_kwh_num)
    return _attach_energy_cost_and_share(
        base_kwh,
        unit_price,
        month_total_kwh,
        prev_month_total_kwh,
        year_total_kwh,
        plug_rows=rows,
        home_rows=home_rows,
        now_dt=now_dt,
    )


def _get_plug_energy_summary_cached(
    energy_entity: str,
    unit_price: float,
    month_total_kwh: float | None = None,
    prev_month_total_kwh: float | None = None,
    year_total_kwh: float | None = None,
    today_live_kwh_num: float | None = None,
) -> dict[str, Any]:
    ent = str(energy_entity or "").strip()
    now_t = time.time()
    cached = state.plug_energy_summary_cache.get(ent) if ent else None
    plug_rows: dict[str, float]
    if cached and (now_t - cached[0]) < 60.0 and isinstance(cached[1], dict) and "_rows" in cached[1]:
        base_kwh = cached[1]["base"]
        plug_rows = cached[1]["_rows"]
    else:
        plug_rows = _load_plug_energy_daily_rows(ent)
        base_kwh = _aggregate_plug_energy_kwh(plug_rows)
        if ent:
            state.plug_energy_summary_cache[ent] = (now_t, {"base": base_kwh, "_rows": plug_rows})
    home_rows = _load_home_energy_daily_cached(today_live_kwh_num=today_live_kwh_num)
    return _attach_energy_cost_and_share(
        base_kwh,
        unit_price,
        month_total_kwh,
        prev_month_total_kwh,
        year_total_kwh,
        plug_rows=plug_rows,
        home_rows=home_rows,
    )


def _parse_ha_stat_day(raw_start: Any) -> str | None:
    """将 HA recorder 统计项的 start 字段（毫秒/秒时间戳或 ISO 字符串）转为 TZ_CN 自然日 YYYY-MM-DD"""
    if raw_start is None:
        return None
    if isinstance(raw_start, (int, float)):
        ts = float(raw_start)
        if ts > 1e12:
            ts /= 1000.0
        try:
            return datetime.fromtimestamp(ts, tz=TZ_CN).strftime("%Y-%m-%d")
        except (OSError, OverflowError, ValueError):
            return None
    s = str(raw_start).strip()
    if not s:
        return None
    ts_iso = _parse_iso_ts(s)
    if ts_iso is not None:
        return datetime.fromtimestamp(ts_iso, tz=TZ_CN).strftime("%Y-%m-%d")
    if len(s) >= 10 and s[4] == "-" and s[7] == "-":
        return s[:10]
    return None


def _parse_ha_ws_statistics(rows: list[dict[str, Any]]) -> tuple[dict[str, float], float | None]:
    """解析 HA recorder/statistics_during_period 返回的单实体日统计数组"""
    if not rows:
        return {}, None

    parsed_rows: list[tuple[str, float, dict[str, Any]]] = []
    for item in rows:
        if not isinstance(item, dict):
            continue
        day_s = _parse_ha_stat_day(item.get("start"))
        if not day_s:
            continue
        sort_ts = 0.0
        raw_st = item.get("start")
        if isinstance(raw_st, (int, float)):
            sort_ts = float(raw_st)
        else:
            iso_t = _parse_iso_ts(raw_st)
            sort_ts = float(iso_t or 0.0)
        parsed_rows.append((day_s, sort_ts, item))

    parsed_rows.sort(key=lambda x: (x[0], x[1]))
    daily: dict[str, float] = {}
    prev_sum: float | None = None
    prev_state: float | None = None
    latest_state: float | None = None

    for day_s, _, item in parsed_rows:
        st_raw = item.get("state")
        sum_raw = item.get("sum")
        chg_raw = item.get("change")
        cur_state: float | None = None
        cur_sum: float | None = None
        cur_chg: float | None = None
        if st_raw not in (None, "", "unavailable", "unknown"):
            try:
                cur_state = float(st_raw)
                latest_state = cur_state
            except (TypeError, ValueError):
                pass
        if sum_raw not in (None, "", "unavailable", "unknown"):
            try:
                cur_sum = float(sum_raw)
            except (TypeError, ValueError):
                pass
        if chg_raw not in (None, "", "unavailable", "unknown"):
            try:
                cur_chg = float(chg_raw)
            except (TypeError, ValueError):
                pass

        day_kwh: float | None = None
        if cur_chg is not None and 0.0 <= cur_chg <= 500.0:
            day_kwh = cur_chg
        elif cur_sum is not None:
            if prev_sum is not None:
                diff = cur_sum - prev_sum
                if 0.0 <= diff <= 500.0:
                    day_kwh = diff
        elif cur_state is not None:
            if prev_state is not None:
                if cur_state >= prev_state:
                    diff = cur_state - prev_state
                    if 0.0 <= diff <= 500.0:
                        day_kwh = diff
                elif (prev_state - cur_state) > 0.5 and cur_state <= 2.0:
                    day_kwh = max(0.0, cur_state)

        if cur_sum is not None:
            prev_sum = cur_sum
        if cur_state is not None:
            prev_state = cur_state

        if day_kwh is not None:
            daily[day_s] = round(daily.get(day_s, 0.0) + max(0.0, day_kwh), 4)

    return daily, latest_state


def _parse_ha_rest_energy_history(points: list[dict[str, Any]]) -> tuple[dict[str, float], float | None]:
    """解析 HA /api/history/period 返回的单实体递增电量读数序列"""
    readings: list[tuple[float, float]] = []
    for pt in points:
        if not isinstance(pt, dict):
            continue
        st_s = pt.get("state")
        if st_s in (None, "", "unavailable", "unknown"):
            continue
        ts_raw = pt.get("last_updated") or pt.get("last_changed") or pt.get("lu") or pt.get("lc")
        ts_v: float | None = None
        if isinstance(ts_raw, (int, float)):
            ts_v = float(ts_raw)
        elif ts_raw is not None:
            ts_v = _parse_iso_ts(ts_raw)
        if ts_v is None:
            continue
        try:
            val = float(st_s)
        except (TypeError, ValueError):
            continue
        if val < 0:
            continue
        readings.append((ts_v, val))

    readings.sort(key=lambda x: x[0])
    if not readings:
        return {}, None

    daily: dict[str, float] = {}
    prev_val = readings[0][1]
    latest_state = readings[-1][1]
    # 首个有效读数当天也标记为存在记录，避免 0 度用电天被误判为「暂无记录」
    first_day = datetime.fromtimestamp(readings[0][0], tz=TZ_CN).strftime("%Y-%m-%d")
    daily.setdefault(first_day, 0.0)
    for ts_v, val in readings[1:]:
        day_s = datetime.fromtimestamp(ts_v, tz=TZ_CN).strftime("%Y-%m-%d")
        daily.setdefault(day_s, 0.0)
        if val >= prev_val:
            diff = val - prev_val
            if 0.0 < diff <= 500.0:
                daily[day_s] = round(daily[day_s] + diff, 4)
            prev_val = val
        else:
            drop = prev_val - val
            if drop <= 0.5:
                continue
            if val <= 2.0:
                if val > 0:
                    daily[day_s] = round(daily[day_s] + val, 4)
            prev_val = val
    return daily, latest_state


async def _backfill_plug_energy_from_ha_ws(
    energy_entity: str,
    days: int = 400,
) -> tuple[dict[str, float], float | None]:
    """通过 Home Assistant WebSocket 拉取长期统计按日用电量（失败优雅降级）"""
    ha_cfg = state.config.get("home_assistant", {}) or {}
    base_url = str(ha_cfg.get("url", "")).strip().rstrip("/")
    token = str(ha_cfg.get("token", "")).strip()
    if not base_url or not token or not energy_entity:
        return {}, None
    try:
        import websockets  # type: ignore[import-not-found]
    except Exception:
        logger.debug("当前环境未安装 websockets，跳过 HA 长期统计回填")
        return {}, None

    if base_url.startswith("https://"):
        ws_url = "wss://" + base_url[len("https://"):] + "/api/websocket"
    elif base_url.startswith("http://"):
        ws_url = "ws://" + base_url[len("http://"):] + "/api/websocket"
    else:
        return {}, None

    now_cn = datetime.now(TZ_CN)
    start_cn = (now_cn - timedelta(days=days)).replace(hour=0, minute=0, second=0, microsecond=0)
    ssl_ctx: Any = None
    if ws_url.startswith("wss://"):
        import ssl

        ssl_ctx = ssl._create_unverified_context()

    try:
        async with websockets.connect(
            ws_url,
            ssl=ssl_ctx,
            open_timeout=8.0,
            close_timeout=4.0,
            max_size=16 * 1024 * 1024,
        ) as ws:
            first_raw = await asyncio.wait_for(ws.recv(), timeout=8.0)
            first_msg = json.loads(first_raw)
            if first_msg.get("type") != "auth_required":
                return {}, None
            await ws.send(json.dumps({"type": "auth", "access_token": token}))
            auth_raw = await asyncio.wait_for(ws.recv(), timeout=8.0)
            auth_msg = json.loads(auth_raw)
            if auth_msg.get("type") != "auth_ok":
                logger.warning("HA WebSocket 鉴权失败: %s", auth_msg.get("message", auth_msg.get("type")))
                return {}, None

            await ws.send(
                json.dumps(
                    {
                        "id": 1,
                        "type": "recorder/statistics_during_period",
                        "start_time": start_cn.isoformat(),
                        "end_time": now_cn.isoformat(),
                        "statistic_ids": [energy_entity],
                        "period": "day",
                        "types": ["change", "sum", "state"],
                    }
                )
            )
            resp_raw = await asyncio.wait_for(ws.recv(), timeout=15.0)
            resp_msg = json.loads(resp_raw)
            if not resp_msg.get("success"):
                logger.warning("HA WebSocket 长期统计查询失败 (%s): %s", energy_entity, resp_msg.get("error"))
                return {}, None
            res_map = resp_msg.get("result") or {}
            rows = res_map.get(energy_entity) or []
            if not isinstance(rows, list):
                return {}, None
            return _parse_ha_ws_statistics(rows)
    except Exception as exc:
        logger.warning("HA WebSocket 回填插座电量失败 (%s): %s: %s", energy_entity, type(exc).__name__, exc)
        return {}, None


async def _backfill_plug_energy_from_ha_rest(
    energy_entity: str,
    days: int = 10,
) -> tuple[dict[str, float], float | None]:
    """降级方案：通过 HA HTTP REST /api/history/period 回填近 N 天插座电量"""
    ha_cfg = state.config.get("home_assistant", {}) or {}
    base_url = str(ha_cfg.get("url", "")).strip().rstrip("/")
    token = str(ha_cfg.get("token", "")).strip()
    if not base_url or not token or not energy_entity:
        return {}, None
    now_cn = datetime.now(TZ_CN)
    start_cn = (now_cn - timedelta(days=days)).replace(hour=0, minute=0, second=0, microsecond=0)
    hclient = state.http_client
    close_after = False
    if hclient is None:
        hclient = httpx.AsyncClient(verify=False)
        close_after = True
    try:
        rr = await hclient.get(
            f"{base_url}/api/history/period/{start_cn.isoformat()}",
            params={
                "filter_entity_id": energy_entity,
                "minimal_response": "1",
                "no_attributes": "1",
            },
            headers={"Authorization": f"Bearer {token}"},
            timeout=8.0,
        )
        if rr.status_code != 200:
            return {}, None
        arr = rr.json() or []
        if not arr or not isinstance(arr[0], list):
            return {}, None
        return _parse_ha_rest_energy_history(arr[0])
    except Exception as exc:
        logger.warning("HA REST 回填插座电量失败 (%s): %s: %s", energy_entity, type(exc).__name__, exc)
        return {}, None
    finally:
        if close_after:
            await hclient.aclose()


def _merge_backfilled_plug_energy(
    energy_entity: str,
    daily_map: dict[str, float],
    latest_state: float | None,
    src: str,
    now_dt: datetime | None = None,
) -> int:
    """将回填的按日电量安全合并进 plug_energy_daily 并校准 plug_energy_meta"""
    ent = str(energy_entity or "").strip()
    if not ent:
        return 0
    cur_dt = _to_cn_dt(now_dt)
    today_str = cur_dt.strftime("%Y-%m-%d")
    now_i = int(cur_dt.timestamp())
    merged = 0
    try:
        with sqlite3.connect(HISTORY_DB_PATH, timeout=5.0) as conn:
            existing_rows = {
                str(r[0]): (float(r[1] or 0.0), str(r[2] or ""))
                for r in conn.execute(
                    "SELECT day, kwh, source FROM plug_energy_daily WHERE entity = ?",
                    (ent,),
                ).fetchall()
            }
            for day_s, bf_kwh in sorted(daily_map.items()):
                kwh_val = round(max(0.0, float(bf_kwh)), 4)
                ex = existing_rows.get(day_s)
                if day_s < today_str:
                    if ex is None or ex[1] != "live" or (ex[0] <= 0.0 and kwh_val > 0.0):
                        conn.execute(
                            """
                            INSERT INTO plug_energy_daily (entity, day, kwh, source, updated_at)
                            VALUES (?, ?, ?, ?, ?)
                            ON CONFLICT(entity, day) DO UPDATE SET
                                kwh = excluded.kwh,
                                source = excluded.source,
                                updated_at = excluded.updated_at
                            """,
                            (ent, day_s, kwh_val, src, now_i),
                        )
                        merged += 1
                elif day_s == today_str:
                    local_kwh = ex[0] if ex is not None else 0.0
                    if ex is None or kwh_val > local_kwh:
                        conn.execute(
                            """
                            INSERT INTO plug_energy_daily (entity, day, kwh, source, updated_at)
                            VALUES (?, ?, ?, ?, ?)
                            ON CONFLICT(entity, day) DO UPDATE SET
                                kwh = excluded.kwh,
                                source = CASE WHEN plug_energy_daily.source = 'live' THEN 'live' ELSE excluded.source END,
                                updated_at = excluded.updated_at
                            """,
                            (ent, day_s, kwh_val, src, now_i),
                        )
                        merged += 1
            meta_row = conn.execute(
                "SELECT last_reading FROM plug_energy_meta WHERE entity = ?",
                (ent,),
            ).fetchone()
            cur_base = float(meta_row[0]) if (meta_row is not None and meta_row[0] is not None) else None
            new_base = cur_base
            if latest_state is not None and (cur_base is None or latest_state > cur_base):
                new_base = round(latest_state, 4)
            conn.execute(
                """
                INSERT INTO plug_energy_meta (entity, last_reading, backfill_source)
                VALUES (?, ?, ?)
                ON CONFLICT(entity) DO UPDATE SET
                    last_reading = COALESCE(excluded.last_reading, plug_energy_meta.last_reading),
                    backfill_source = CASE WHEN excluded.backfill_source != '' THEN excluded.backfill_source ELSE plug_energy_meta.backfill_source END
                """,
                (ent, new_base, src),
            )
    except Exception as exc:
        logger.warning("合并回填插座电量失败 (%s): %s: %s", ent, type(exc).__name__, exc)
        return 0
    state.plug_energy_summary_cache.pop(ent, None)
    return merged


async def _ensure_plug_energy_backfilled(energy_entity: str) -> None:
    """确保指定插座电量实体已完成回填（per-entity 锁防并发竞态，失败 5 分钟冷却后重试）"""
    ent = str(energy_entity or "").strip()
    if not ent or ent in state.plug_energy_backfilled:
        return
    now_t = time.time()
    if now_t < state.plug_energy_backfill_retry_after.get(ent, 0.0):
        return

    lock = state.plug_energy_backfill_locks.setdefault(ent, asyncio.Lock())
    async with lock:
        if ent in state.plug_energy_backfilled:
            return
        if time.time() < state.plug_energy_backfill_retry_after.get(ent, 0.0):
            return
        daily_map, latest_state = await _backfill_plug_energy_from_ha_ws(ent, days=400)
        src = ""
        if daily_map:
            src = "ha_stat"
        else:
            daily_map, latest_state = await _backfill_plug_energy_from_ha_rest(ent, days=10)
            if daily_map:
                src = "ha_hist"

        if daily_map or latest_state is not None:
            merged = _merge_backfilled_plug_energy(ent, daily_map, latest_state, src)
            state.plug_energy_backfilled.add(ent)
            state.plug_energy_backfill_retry_after.pop(ent, None)
            logger.info("插座电量回填完成: %s source=%s days=%d merged=%d", ent, src or "none", len(daily_map), merged)
        else:
            state.plug_energy_backfill_retry_after[ent] = time.time() + 300.0
            logger.warning("插座电量回填未获取到数据，将于 5 分钟后重试: %s", ent)


async def _startup_backfill_all_plug_energy() -> None:
    """后台顺序回填所有已配置 energy_entity 的插座与全屋 ESP32 总电表，绝不阻塞首屏启动与 10s 主循环"""
    try:
        configs = _list_plug_energy_configs()
        for _, _, energy_ent in configs:
            await _ensure_plug_energy_backfilled(energy_ent)
        total_ep_ent = str((state.config.get("home_assistant") or {}).get("total_ep_entity", "")).strip()
        if total_ep_ent:
            await _ensure_plug_energy_backfilled(total_ep_ent)
    except Exception as exc:
        logger.warning("启动回填电量历史任务异常: %s", exc)


async def _backfill_plug_power_from_ha(
    entity_id: str,
    range_sec: int,
    max_ts: int | None = None,
) -> list[tuple[int, float]]:
    """从 Home Assistant recorder 拉取指定时间窗内的插座原始功率历史（带 end_time + minimal_response=1 + 锚点保留）"""
    ha_cfg = state.config.get("home_assistant", {}) or {}
    base_url = str(ha_cfg.get("url", "")).rstrip("/")
    token = str(ha_cfg.get("token", "")).strip()
    if not base_url or not token or not entity_id:
        return []

    now_i = int(time.time())
    if max_ts is not None and max_ts < now_i - range_sec:
        return []
    since_ts = now_i - range_sec
    upper_ts = min(now_i + 60, max_ts) if max_ts is not None else (now_i + 60)
    start_iso = datetime.fromtimestamp(since_ts, tz=TZ_CN).isoformat(timespec="seconds")
    end_iso = datetime.fromtimestamp(now_i, tz=TZ_CN).isoformat(timespec="seconds")
    rest_timeout = 8.0 if range_sec <= 3600 else 15.0
    headers = {
        "Authorization": f"Bearer {token}",
        "Content-Type": "application/json",
    }
    client = state.http_client
    close_after = False
    if client is None:
        client = httpx.AsyncClient(timeout=rest_timeout)
        close_after = True

    out_pairs: list[tuple[int, float]] = []
    try:
        resp = await client.get(
            f"{base_url}/api/history/period/{start_iso}",
            params={
                "filter_entity_id": entity_id,
                "end_time": end_iso,
                "minimal_response": "1",
                "no_attributes": "1",
            },
            headers=headers,
            timeout=rest_timeout,
        )
        if resp.status_code == 200:
            arr = resp.json() or []
            if arr and isinstance(arr[0], list):
                out_pairs = _parse_ha_rest_history_with_anchor(
                    arr[0],
                    since_ts=since_ts,
                    upper_ts=upper_ts,
                    as_int=False,
                )
        if out_pairs:
            mem_cutoff = now_i - 4500
            recent = [(t, w) for t, w in out_pairs if t >= mem_cutoff]
            if recent:
                existing = state.plug_power_history.get(entity_id) or deque(maxlen=420)
                merged: dict[int, float] = {t: w for t, w in existing}
                for t, w in recent:
                    merged.setdefault(t, w)
                ordered = sorted(merged.items(), key=lambda x: x[0])[-420:]
                state.plug_power_history[entity_id] = deque(ordered, maxlen=420)
                if ordered:
                    state.plug_power_hist_ts[entity_id] = max(
                        state.plug_power_hist_ts.get(entity_id, 0.0),
                        float(ordered[-1][0]),
                    )
    except Exception as exc:
        logger.debug("回填插座 %s 近 %ds HA 功率历史失败: %s", entity_id, range_sec, exc)
    finally:
        if close_after:
            await client.aclose()
    return out_pairs


_PLUG_RANGE_SEC_MAP: dict[str, int] = {"1h": 3600, "24h": 86400, "7d": 7 * 86400}


def _build_plug_power_stat_payload(
    plug_name: str,
    rng: str,
    stat_rows: list[dict[str, Any]],
    cur_w: float | None,
    now_i: int,
    is_offline: bool = False,
    stale_age: str = "",
) -> dict[str, Any]:
    """根据 HA WS 长期统计桶构造插座 24h / 7d 功率响应（含时间加权 mean 与真实 min/max 包络）"""
    range_sec = _PLUG_RANGE_SEC_MAP.get(rng, 86400)
    gap_sec = 1200 if rng == "24h" else 7200

    def _fmt_w(val: float) -> float:
        r = round(float(val), 1)
        return float(int(round(r))) if r >= 100 else r

    def _resolve_current_w() -> float | None:
        if is_offline:
            return None
        if cur_w is not None:
            return _fmt_w(cur_w)
        if stat_rows and (now_i - stat_rows[-1]["ts"]) <= 7200:
            return _fmt_w(stat_rows[-1]["mean"])
        return None

    if stat_rows:
        peak_b = max(stat_rows, key=lambda x: x["max"])
        min_b = min(stat_rows, key=lambda x: x["min"])
        avg_w = _fmt_w(sum(x["mean"] for x in stat_rows) / len(stat_rows))
        peak_dt = datetime.fromtimestamp(peak_b["ts"], tz=TZ_CN)
        summary = {
            "current_w": _resolve_current_w(),
            "peak_w": _fmt_w(peak_b["max"]),
            "peak_time": peak_dt.strftime("%m-%d %H:%M"),
            "avg_w": avg_w,
            "min_w": _fmt_w(min_b["min"]),
            "samples": len(stat_rows),
            "bucket_unit": "5 分钟桶" if rng == "24h" else "小时桶",
        }
        earliest_ts = stat_rows[0]["ts"]
    else:
        summary = {
            "current_w": _resolve_current_w(),
            "peak_w": None,
            "peak_time": "",
            "avg_w": None,
            "min_w": None,
            "samples": 0,
        }
        earliest_ts = 0

    series: list[dict[str, Any]] = []
    for b in stat_rows:
        dt = datetime.fromtimestamp(b["ts"], tz=TZ_CN)
        series.append(
            {
                "ts": b["ts"],
                "label": dt.strftime("%H:%M") if rng == "24h" else dt.strftime("%m/%d"),
                "full_time": dt.strftime("%m-%d %H:%M"),
                "w": _fmt_w(b["mean"]),
                "min_w": _fmt_w(b["min"]),
                "max_w": _fmt_w(b["max"]),
            }
        )

    span_hours = round(max(0.0, (now_i - earliest_ts) / 3600.0), 1) if earliest_ts else 0.0
    desc = (
        "HA 5 分钟长期统计 · 时间加权均值"
        if rng == "24h"
        else "HA 1 小时长期统计 · 时间加权均值"
    )
    return {
        "name": plug_name,
        "range": rng,
        "offline": is_offline,
        "stale_age": stale_age,
        "range_start_ts": now_i - range_sec,
        "range_end_ts": now_i,
        "gap_sec": gap_sec,
        "data_mode": "stat",
        "degraded": not bool(stat_rows),
        "source_desc": desc if stat_rows else "HA 历史拉取暂时超时，请稍后重试",
        "persisted": DATA_DIR_PERSISTED,
        "data_dir": str(DATA_DIR),
        "accumulated_hours": span_hours,
        "summary": summary,
        "series": series,
    }


def _build_plug_power_history_payload(
    plug_name: str,
    rng: str,
    raw_rows: list[tuple[int, float]],
    earliest_ts: int,
    cur_w: float | None,
    now_i: int | None = None,
    is_offline: bool = False,
    stale_age: str = "",
    degraded: bool = False,
    source_desc: str = "",
    data_mode: str = "",
    max_valid_ts: int | None = None,
) -> dict[str, Any]:
    """根据插座原始采样点聚合摘要与时间加权分桶序列（1h / REST 降级 24h & 7d）"""
    now_t = int(time.time()) if now_i is None else int(now_i)
    bucket_sec_map = {"1h": 15, "24h": 300, "7d": 1800}
    gap_sec_map = {"1h": 300, "24h": 1200, "7d": 7200}
    range_sec = _PLUG_RANGE_SEC_MAP.get(rng, 3600)
    since_ts = now_t - range_sec
    bucket_sec = bucket_sec_map.get(rng, 15)
    gap_sec = gap_sec_map.get(rng, 300)
    eff_end_ts = min(now_t, max_valid_ts) if (is_offline and max_valid_ts) else now_t

    def _fmt_w(val: float) -> float:
        r = round(float(val), 1)
        return float(int(round(r))) if r >= 100 else r

    def _resolve_current_w() -> float | None:
        if is_offline:
            return None
        if cur_w is not None:
            return _fmt_w(cur_w)
        if raw_rows and (now_t - raw_rows[-1][0]) <= 120:
            return _fmt_w(raw_rows[-1][1])
        return None

    if raw_rows:
        peak_row = max(raw_rows, key=lambda x: x[1])
        min_row = min(raw_rows, key=lambda x: x[1])
        tw_avg = _calc_time_weighted_avg(raw_rows, since_ts, eff_end_ts)
        avg_w = _fmt_w(tw_avg if tw_avg is not None else (sum(w for _, w in raw_rows) / len(raw_rows)))
        peak_dt = datetime.fromtimestamp(peak_row[0], tz=TZ_CN)
        peak_time_str = peak_dt.strftime("%H:%M:%S" if rng == "1h" else "%m-%d %H:%M")
        summary = {
            "current_w": _resolve_current_w(),
            "peak_w": _fmt_w(peak_row[1]),
            "peak_time": peak_time_str,
            "avg_w": avg_w,
            "min_w": _fmt_w(min_row[1]),
            "samples": len(raw_rows),
        }
    else:
        summary = {
            "current_w": _resolve_current_w(),
            "peak_w": None,
            "peak_time": "",
            "avg_w": None,
            "min_w": None,
            "samples": 0,
        }

    series: list[dict[str, Any]] = []
    if raw_rows:
        if rng == "1h" and len(raw_rows) <= 240:
            for ts_v, w_v in raw_rows:
                dt = datetime.fromtimestamp(ts_v, tz=TZ_CN)
                fv = _fmt_w(w_v)
                series.append(
                    {
                        "ts": ts_v,
                        "label": dt.strftime("%H:%M"),
                        "full_time": dt.strftime("%H:%M:%S"),
                        "w": fv,
                        "min_w": fv,
                        "max_w": fv,
                    }
                )
        else:
            b_rows = _bucket_raw_power_time_weighted(raw_rows, since_ts, eff_end_ts, bucket_sec)
            for b in b_rows:
                dt = datetime.fromtimestamp(b["ts"], tz=TZ_CN)
                if rng == "1h":
                    lbl = dt.strftime("%H:%M")
                    ft = dt.strftime("%H:%M:%S")
                elif rng == "24h":
                    lbl = dt.strftime("%H:%M")
                    ft = dt.strftime("%m-%d %H:%M")
                else:
                    lbl = dt.strftime("%m/%d")
                    ft = dt.strftime("%m-%d %H:%M")
                series.append(
                    {
                        "ts": b["ts"],
                        "label": lbl,
                        "full_time": ft,
                        "w": _fmt_w(b["mean"]),
                        "min_w": _fmt_w(b["min"]),
                        "max_w": _fmt_w(b["max"]),
                    }
                )

    out_mode = data_mode or ("stat" if rng in ("24h", "7d") else "raw")
    out_desc = source_desc or (
        "HA 历史拉取暂时超时，请稍后重试"
        if degraded
        else ("HA 实时原始历史 · 时间加权均值" if rng == "1h" else "HA 原始历史降级聚合 · 时间加权均值")
    )
    span_hours = round(max(0.0, (now_t - earliest_ts) / 3600.0), 1) if earliest_ts else 0.0
    return {
        "name": plug_name,
        "range": rng,
        "offline": is_offline,
        "stale_age": stale_age,
        "range_start_ts": since_ts,
        "range_end_ts": now_t,
        "gap_sec": gap_sec,
        "data_mode": out_mode,
        "degraded": degraded,
        "source_desc": out_desc,
        "persisted": DATA_DIR_PERSISTED,
        "data_dir": str(DATA_DIR),
        "accumulated_hours": span_hours,
        "summary": summary,
        "series": series,
    }


@app.get("/api/plug_power_history")
async def get_plug_power_history(name: str = "", range: str = "1h") -> dict[str, Any]:
    """查询指定智能/Wi-Fi 插座的历史功率（1h 实时原始曲线 / 24h & 7d HA 长期统计时间加权均值与峰谷包络）"""
    rng = str(range or "1h").strip().lower()
    if rng not in ("1h", "24h", "7d"):
        rng = "1h"

    plug_name, entity_id = _find_plug_config(name)
    if not entity_id:
        return _build_plug_power_history_payload(name or "Wi-Fi 插座", rng, [], 0, None)

    range_sec = _PLUG_RANGE_SEC_MAP[rng]
    now_i = int(time.time())
    since_ts = now_i - range_sec

    cur_w: float | None = None
    is_offline = False
    stale_age = ""
    last_reported_ts: int | None = None
    ha_cache = state.cache.get("home_assistant") or {}
    for dev in ha_cache.get("devices") or []:
        if not isinstance(dev, dict):
            continue
        if dev.get("type") == "plug" and dev.get("name") == plug_name:
            cur_w = _parse_float(dev.get("power_w"))
            is_offline = bool(dev.get("offline") or dev.get("stale") or dev.get("main") == "离线")
            stale_age = str(dev.get("last_reported_age") or "")
            if dev.get("last_reported_ts") is not None:
                last_reported_ts = int(dev["last_reported_ts"])
            break
        if dev.get("type") == "plugs":
            found_sub = False
            for it in dev.get("items") or []:
                if isinstance(it, dict) and it.get("name") == plug_name:
                    cur_w = _parse_float(it.get("power_w"))
                    is_offline = bool(it.get("offline") or it.get("stale") or it.get("main") == "离线")
                    stale_age = str(it.get("last_reported_age") or "")
                    if it.get("last_reported_ts") is not None:
                        last_reported_ts = int(it["last_reported_ts"])
                    found_sub = True
                    break
            if found_sub:
                break

    max_valid_ts = (last_reported_ts + 60) if (is_offline and last_reported_ts) else None
    can_query_ha = max_valid_ts is None or max_valid_ts >= since_ts

    # 1) 24h / 7d 优先走 HA WebSocket 长期统计（原生时间加权 mean/min/max）
    if rng in ("24h", "7d") and can_query_ha:
        stat_rows = await _fetch_ha_power_statistics(entity_id, rng)
        if stat_rows:
            if max_valid_ts is not None:
                stat_rows = [b for b in stat_rows if b["ts"] <= max_valid_ts]
            stat_in = [b for b in stat_rows if b["ts"] >= since_ts - (300 if rng == "24h" else 3600)]
            if not stat_in:
                stat_in = stat_rows
            if stat_in:
                return _build_plug_power_stat_payload(
                    plug_name=plug_name,
                    rng=rng,
                    stat_rows=stat_in,
                    cur_w=cur_w,
                    now_i=now_i,
                    is_offline=is_offline,
                    stale_age=stale_age,
                )

    # 2) 1h 实时原始历史 或 WS 统计失败时降级走 REST（绝不缓存空结果）
    raw_rows: list[tuple[int, float]] = []
    earliest_ts = 0
    cache_key = (entity_id, rng)
    now_mono = time.monotonic()
    cached_plug = state.ha_plug_history_cache.get(cache_key)
    if cached_plug and (now_mono - cached_plug[0]) < 60.0 and cached_plug[1]:
        raw_rows = [
            (t, w)
            for t, w in cached_plug[1]
            if t >= since_ts and (max_valid_ts is None or t <= max_valid_ts)
        ]
        if raw_rows:
            earliest_ts = raw_rows[0][0]
    elif can_query_ha:
        bf_pairs = await _backfill_plug_power_from_ha(entity_id, range_sec, max_ts=max_valid_ts)
        bf_pairs_sorted = sorted(bf_pairs, key=lambda x: x[0])
        if bf_pairs_sorted:
            state.ha_plug_history_cache[cache_key] = (time.monotonic(), bf_pairs_sorted)
        raw_rows = [
            (t, w)
            for t, w in bf_pairs_sorted
            if t >= since_ts and (max_valid_ts is None or t <= max_valid_ts)
        ]
        if raw_rows:
            earliest_ts = raw_rows[0][0]

    # 仅 1h 允许回退内存近 1 小时缓存；24h / 7d 绝不用 1h 内存冒充
    mem_q = state.plug_power_history.get(entity_id)
    if not raw_rows and rng == "1h" and mem_q:
        raw_rows = [
            (t, w)
            for t, w in mem_q
            if t >= since_ts and (max_valid_ts is None or t <= max_valid_ts)
        ]
        if raw_rows and not earliest_ts:
            earliest_ts = raw_rows[0][0]

    is_degraded = (not raw_rows) and rng in ("24h", "7d") and can_query_ha
    return _build_plug_power_history_payload(
        plug_name=plug_name,
        rng=rng,
        raw_rows=raw_rows,
        earliest_ts=earliest_ts,
        cur_w=cur_w,
        now_i=now_i,
        is_offline=is_offline,
        stale_age=stale_age,
        degraded=is_degraded,
        max_valid_ts=max_valid_ts,
    )


@app.get("/api/plug_energy_history")
async def get_plug_energy_history(
    name: str = "",
    range_key: str = Query("30d", alias="range"),
) -> dict[str, Any]:
    """查询指定小米 Zigbee 插座的按日 / 按月永久累计用电量与全屋占比（30d / 12m）"""
    rng = str(range_key or "30d").strip().lower()
    if rng not in ("30d", "12m"):
        rng = "30d"

    plug_name, _, energy_entity = _find_plug_full_config(name)
    if not energy_entity:
        return {
            "supported": False,
            "name": plug_name or name,
            "range": rng,
            "summary": None,
            "range_summary": None,
            "series": [],
        }

    if energy_entity not in state.plug_energy_backfilled:
        await _ensure_plug_energy_backfilled(energy_entity)

    ha_cache = state.cache.get("home_assistant") or {}
    unit_price = _parse_float(ha_cache.get("unit_price_num")) or 0.60
    month_total_kwh = _parse_float(ha_cache.get("month_usage_num"))
    prev_month_total_kwh = _parse_float(ha_cache.get("prev_month_usage_num"))
    year_total_kwh = _parse_float(ha_cache.get("year_usage_num"))

    now_cn = datetime.now(TZ_CN)
    today_date = now_cn.date()
    day_rows: dict[str, float] = {}
    backfill_source = ""
    try:
        if HISTORY_DB_PATH.is_file():
            with sqlite3.connect(HISTORY_DB_PATH, timeout=5.0) as conn:
                for r_day, r_kwh in conn.execute(
                    "SELECT day, kwh FROM plug_energy_daily WHERE entity = ? ORDER BY day ASC",
                    (energy_entity,),
                ).fetchall():
                    day_rows[str(r_day)] = max(0.0, float(r_kwh or 0.0))
                mr = conn.execute(
                    "SELECT backfill_source FROM plug_energy_meta WHERE entity = ?",
                    (energy_entity,),
                ).fetchone()
                if mr and mr[0]:
                    backfill_source = str(mr[0])
    except Exception as exc:
        logger.warning("读取插座用电历史失败 (%s): %s", energy_entity, exc)

    today_live_kwh_num = _parse_float(ha_cache.get("today_live_kwh_num"))
    summary = _build_plug_energy_summary(
        energy_entity=energy_entity,
        unit_price=unit_price,
        month_total_kwh=month_total_kwh,
        prev_month_total_kwh=prev_month_total_kwh,
        year_total_kwh=year_total_kwh,
        now_dt=now_cn,
        day_rows=day_rows,
        today_live_kwh_num=today_live_kwh_num,
    )

    today_str = today_date.strftime("%Y-%m-%d")
    cur_ym = today_date.strftime("%Y-%m")
    weekdays_cn = ("周一", "周二", "周三", "周四", "周五", "周六", "周日")
    series: list[dict[str, Any]] = []
    raw_sum_kwh = 0.0
    raw_sum_cost = 0.0
    completed_raw_vals: list[float] = []
    all_raw_vals: list[float] = []
    if rng == "30d":
        for offset in range(29, -1, -1):
            d_obj = today_date - timedelta(days=offset)
            d_key = d_obj.strftime("%Y-%m-%d")
            has_data = d_key in day_rows
            raw_kv = float(day_rows[d_key]) if has_data else 0.0
            kwh_v = round(raw_kv, 2) if has_data else 0.0
            in_prog = (d_key == today_str)
            if has_data:
                raw_sum_kwh += raw_kv
                raw_sum_cost += raw_kv * unit_price
                all_raw_vals.append(raw_kv)
                if not in_prog:
                    completed_raw_vals.append(raw_kv)
            series.append(
                {
                    "key": d_key,
                    "label": d_obj.strftime("%m/%d"),
                    "full_label": f"{d_key} ({weekdays_cn[d_obj.weekday()]})",
                    "kwh": kwh_v,
                    "cost": round(raw_kv * unit_price, 2),
                    "has_data": has_data,
                    "in_progress": in_prog,
                }
            )
    else:
        month_totals: dict[str, tuple[float, int]] = {}
        for d_key, k_v in day_rows.items():
            ym = d_key[:7]
            prev_s, prev_c = month_totals.get(ym, (0.0, 0))
            month_totals[ym] = (prev_s + float(k_v), prev_c + 1)

        base_idx = today_date.year * 12 + (today_date.month - 1)
        for i in range(11, -1, -1):
            idx_m = base_idx - i
            y_v = idx_m // 12
            m_v = (idx_m % 12) + 1
            ym_key = f"{y_v:04d}-{m_v:02d}"
            has_data = ym_key in month_totals
            raw_kv = float(month_totals[ym_key][0]) if has_data else 0.0
            kwh_sum = round(raw_kv, 2) if has_data else 0.0
            days_cnt = month_totals[ym_key][1] if has_data else 0
            in_prog = (ym_key == cur_ym)
            if has_data:
                raw_sum_kwh += raw_kv
                raw_sum_cost += raw_kv * unit_price
                all_raw_vals.append(raw_kv)
                if not in_prog:
                    completed_raw_vals.append(raw_kv)
            short_lbl = f"{str(y_v)[2:]}/{m_v}" if (m_v == 1 or i == 11) else f"{m_v}月"
            series.append(
                {
                    "key": ym_key,
                    "label": short_lbl,
                    "full_label": f"{y_v}年{m_v}月",
                    "kwh": kwh_sum,
                    "cost": round(raw_kv * unit_price, 2),
                    "days": days_cnt,
                    "has_data": has_data,
                    "in_progress": in_prog,
                }
            )

    total_kwh = round(raw_sum_kwh, 2)
    total_cost = round(raw_sum_cost, 2)
    avg_base = completed_raw_vals if completed_raw_vals else all_raw_vals
    avg_kwh = round(sum(avg_base) / len(avg_base), 2) if avg_base else None

    return {
        "supported": True,
        "name": plug_name,
        "range": rng,
        "persisted": DATA_DIR_PERSISTED,
        "data_dir": str(DATA_DIR),
        "backfill_source": backfill_source,
        "unit_price": round(unit_price, 4),
        "summary": summary,
        "range_summary": {
            "total_kwh": total_kwh,
            "total_cost": total_cost,
            "active_buckets": len(all_raw_vals),
            "completed_buckets": len(completed_raw_vals),
            "avg_kwh": avg_kwh,
        },
        "series": series,
    }


@app.get("/api/power_energy_history")
async def get_power_energy_history(
    range_key: str = Query("30d", alias="range"),
) -> dict[str, Any]:
    """查询全屋按日（近 30 天 ESP32）/ 按月（近 12 月 ESP32 + 国网官方账单双轨融合）用电量历史"""
    rng = str(range_key or "30d").strip().lower()
    if rng not in ("30d", "12m"):
        rng = "30d"

    total_ep_ent = str((state.config.get("home_assistant") or {}).get("total_ep_entity", "")).strip()
    if total_ep_ent and total_ep_ent not in state.plug_energy_backfilled:
        await _ensure_plug_energy_backfilled(total_ep_ent)

    day_rows = _load_plug_energy_daily_rows(total_ep_ent) if total_ep_ent else {}
    sg_bills = _load_home_monthly_bills()
    backfill_source = ""
    if total_ep_ent and HISTORY_DB_PATH.is_file():
        try:
            with sqlite3.connect(HISTORY_DB_PATH, timeout=5.0) as conn:
                mr = conn.execute(
                    "SELECT backfill_source FROM plug_energy_meta WHERE entity = ?",
                    (total_ep_ent,),
                ).fetchone()
                if mr and mr[0]:
                    backfill_source = str(mr[0])
        except Exception:
            pass

    ha_cache = state.cache.get("home_assistant") or {}
    unit_price = _parse_float(ha_cache.get("unit_price_num")) or 0.60
    today_live_kwh_num = _parse_float(ha_cache.get("today_live_kwh_num"))
    month_usage_num = _parse_float(ha_cache.get("month_usage_num"))
    prev_month_usage_num = _parse_float(ha_cache.get("prev_month_usage_num"))
    month_charge_num = _parse_float(ha_cache.get("month_charge_num"))
    year_usage_num = _parse_float(ha_cache.get("year_usage_num"))
    year_charge_num = _parse_float(ha_cache.get("year_charge_num"))
    raw_by = ha_cache.get("year_billing_year")
    year_billing_year: int | None = None
    if raw_by not in (None, ""):
        try:
            year_billing_year = int(raw_by)
        except (TypeError, ValueError):
            pass

    now_cn = datetime.now(TZ_CN)
    today_date = now_cn.date()
    today_str = now_cn.strftime("%Y-%m-%d")
    cur_ym = now_cn.strftime("%Y-%m")
    prev_ym = _prev_month_ym(now_cn)
    cur_year = now_cn.strftime("%Y")

    # ESP32 按月汇总（今日优先采用 today_live_kwh_num 保证与顶部卡片 100% 同源）
    day_rows_eff = dict(day_rows)
    if today_live_kwh_num is not None:
        day_rows_eff[today_str] = max(0.0, float(today_live_kwh_num))

    esp_months: dict[str, tuple[float, int]] = {}
    esp_year_kwh = 0.0
    for d_key, k_v in day_rows_eff.items():
        ym = d_key[:7]
        prev_s, prev_c = esp_months.get(ym, (0.0, 0))
        esp_months[ym] = (prev_s + float(k_v), prev_c + 1)
        if d_key.startswith(cur_year + "-"):
            esp_year_kwh += float(k_v)

    # 智能双轨汇总（顶部 4 格卡）
    if today_live_kwh_num is not None:
        today_kwh = round(today_live_kwh_num, 2)
    else:
        today_kwh = round(day_rows_eff.get(today_str, 0.0), 2)
    today_cost = round(today_kwh * unit_price, 2)

    esp_cur_month_raw, esp_cur_month_days = esp_months.get(cur_ym, (0.0, 0))
    sg_cur_month = month_usage_num or 0.0
    month_kwh_raw = max(esp_cur_month_raw, sg_cur_month)
    month_kwh = round(month_kwh_raw, 2)
    month_cost_raw = month_kwh_raw * unit_price
    month_cost = round(month_cost_raw, 2)
    month_source = "esp32" if (esp_cur_month_raw >= sg_cur_month and esp_cur_month_raw > 0) else "state_grid"

    prev_month_kwh: float | None = None
    prev_month_cost: float | None = None
    prev_month_cost_is_real = False
    prev_month_source = ""
    if prev_ym in sg_bills:
        sg_pk, sg_pc = sg_bills[prev_ym]
        prev_month_kwh = round(sg_pk, 2)
        if sg_pc is not None:
            prev_month_cost = round(sg_pc, 2)
            prev_month_cost_is_real = True
        else:
            prev_month_cost = round(prev_month_kwh * unit_price, 2)
        prev_month_source = "state_grid"
    elif prev_month_usage_num is not None and prev_month_usage_num > 0:
        prev_month_kwh = round(prev_month_usage_num, 2)
        if month_charge_num is not None:
            prev_month_cost = round(month_charge_num, 2)
            prev_month_cost_is_real = True
        else:
            prev_month_cost = round(prev_month_kwh * unit_price, 2)
        prev_month_source = "state_grid"
    elif prev_ym in esp_months:
        prev_month_kwh = round(esp_months[prev_ym][0], 2)
        prev_month_cost = round(prev_month_kwh * unit_price, 2)
        prev_month_source = "esp32"

    # 本年累计 YTD：识别跨年 billing_year 与国网“已结算不含本月”口径，合成真正 YTD 与 12m 图表严格自洽
    year_kwh: float | None = None
    year_cost: float | None = None
    year_cost_is_real = False
    year_source = ""
    year_settled_kwh: float | None = None
    year_settled_cost: float | None = None
    year_settled_months = 0
    settled_yms_this_year = [ym for ym in sg_bills if ym.startswith(cur_year + "-")]
    sg_year_valid = (
        year_usage_num is not None
        and year_usage_num > 0
        and year_billing_year in (None, int(cur_year))
    )
    if sg_year_valid and year_usage_num is not None:
        year_settled_kwh = round(year_usage_num, 2)
        year_settled_cost = round(year_charge_num, 2) if year_charge_num is not None else None
        year_settled_months = len(settled_yms_this_year)
        if cur_ym not in sg_bills and month_kwh > 0:
            year_kwh = round(year_usage_num + month_kwh, 2)
            settled_c_val = year_charge_num if year_charge_num is not None else (year_usage_num * unit_price)
            year_cost = round(settled_c_val + month_cost, 2)
            year_cost_is_real = False
            year_source = "hybrid"
        else:
            year_kwh = round(year_usage_num, 2)
            if year_charge_num is not None:
                year_cost = round(year_charge_num, 2)
                year_cost_is_real = True
            else:
                year_cost = round(year_kwh * unit_price, 2)
            year_source = "state_grid"
    elif esp_year_kwh > 0 or day_rows_eff:
        year_kwh = round(esp_year_kwh, 2)
        year_cost = round(year_kwh * unit_price, 2)
        year_source = "esp32"

    summary = {
        "today_kwh": today_kwh,
        "today_cost": today_cost,
        "month_kwh": month_kwh,
        "month_cost": month_cost,
        "month_source": month_source,
        "prev_month_kwh": prev_month_kwh,
        "prev_month_cost": prev_month_cost,
        "prev_month_cost_is_real": prev_month_cost_is_real,
        "prev_month_source": prev_month_source,
        "year_kwh": year_kwh,
        "year_cost": year_cost,
        "year_cost_is_real": year_cost_is_real,
        "year_source": year_source,
        "year_settled_kwh": year_settled_kwh,
        "year_settled_cost": year_settled_cost,
        "year_settled_months": year_settled_months,
        "unit_price": round(unit_price, 4),
        "tracked_days": len(day_rows_eff),
    }

    weekdays_cn = ("周一", "周二", "周三", "周四", "周五", "周六", "周日")
    series: list[dict[str, Any]] = []
    raw_sum_kwh = 0.0
    raw_sum_cost = 0.0
    completed_raw_vals: list[float] = []
    all_raw_vals: list[float] = []
    if rng == "30d":
        for offset in range(29, -1, -1):
            d_obj = today_date - timedelta(days=offset)
            d_key = d_obj.strftime("%Y-%m-%d")
            has_data = d_key in day_rows_eff
            raw_kv = float(day_rows_eff[d_key]) if has_data else 0.0
            raw_cv = raw_kv * unit_price
            in_prog = (d_key == today_str)
            if has_data:
                raw_sum_kwh += raw_kv
                raw_sum_cost += raw_cv
                all_raw_vals.append(raw_kv)
                if not in_prog:
                    completed_raw_vals.append(raw_kv)
            series.append(
                {
                    "key": d_key,
                    "label": d_obj.strftime("%m/%d"),
                    "full_label": f"{d_key} ({weekdays_cn[d_obj.weekday()]})",
                    "kwh": round(raw_kv, 2) if has_data else 0.0,
                    "cost": round(raw_cv, 2),
                    "has_data": has_data,
                    "in_progress": in_prog,
                    "source": "esp32",
                    "cost_is_real": False,
                }
            )
    else:
        base_idx = today_date.year * 12 + (today_date.month - 1)
        for i in range(11, -1, -1):
            idx_m = base_idx - i
            y_v = idx_m // 12
            m_v = (idx_m % 12) + 1
            ym_key = f"{y_v:04d}-{m_v:02d}"
            short_lbl = f"{str(y_v)[2:]}/{m_v}" if (m_v == 1 or i == 11) else f"{m_v}月"
            full_lbl = f"{y_v}年{m_v}月"
            if ym_key == cur_ym:
                has_data = month_kwh > 0 or esp_cur_month_days > 0
                raw_kv = month_kwh if has_data else 0.0
                raw_cv = month_cost if has_data else 0.0
                if has_data:
                    raw_sum_kwh += raw_kv
                    raw_sum_cost += raw_cv
                    all_raw_vals.append(raw_kv)
                series.append(
                    {
                        "key": ym_key,
                        "label": short_lbl,
                        "full_label": full_lbl,
                        "kwh": raw_kv,
                        "cost": raw_cv,
                        "days": esp_cur_month_days,
                        "has_data": has_data,
                        "in_progress": True,
                        "source": month_source,
                        "cost_is_real": False,
                    }
                )
            elif ym_key in sg_bills:
                sg_k, sg_c = sg_bills[ym_key]
                raw_kv = float(sg_k)
                cost_is_real = sg_c is not None
                raw_cv = float(sg_c) if sg_c is not None else (raw_kv * unit_price)
                raw_sum_kwh += raw_kv
                raw_sum_cost += raw_cv
                all_raw_vals.append(raw_kv)
                completed_raw_vals.append(raw_kv)
                series.append(
                    {
                        "key": ym_key,
                        "label": short_lbl,
                        "full_label": full_lbl,
                        "kwh": round(raw_kv, 2),
                        "cost": round(raw_cv, 2),
                        "has_data": True,
                        "in_progress": False,
                        "source": "state_grid",
                        "cost_is_real": cost_is_real,
                    }
                )
            elif ym_key in esp_months:
                e_k, e_d = esp_months[ym_key]
                raw_kv = float(e_k)
                raw_cv = raw_kv * unit_price
                raw_sum_kwh += raw_kv
                raw_sum_cost += raw_cv
                all_raw_vals.append(raw_kv)
                completed_raw_vals.append(raw_kv)
                series.append(
                    {
                        "key": ym_key,
                        "label": short_lbl,
                        "full_label": full_lbl,
                        "kwh": round(raw_kv, 2),
                        "cost": round(raw_cv, 2),
                        "days": e_d,
                        "has_data": True,
                        "in_progress": False,
                        "source": "esp32",
                        "cost_is_real": False,
                    }
                )
            else:
                series.append(
                    {
                        "key": ym_key,
                        "label": short_lbl,
                        "full_label": full_lbl,
                        "kwh": 0.0,
                        "cost": 0.0,
                        "has_data": False,
                        "in_progress": False,
                        "source": "",
                        "cost_is_real": False,
                    }
                )

    total_kwh = round(raw_sum_kwh, 2)
    total_cost = round(raw_sum_cost, 2)
    avg_base = completed_raw_vals if completed_raw_vals else all_raw_vals
    avg_kwh = round(sum(avg_base) / len(avg_base), 2) if avg_base else None

    return {
        "range": rng,
        "persisted": DATA_DIR_PERSISTED,
        "data_dir": str(DATA_DIR),
        "backfill_source": backfill_source,
        "sg_bill_months": len(sg_bills),
        "unit_price": round(unit_price, 4),
        "summary": summary,
        "range_summary": {
            "total_kwh": total_kwh,
            "total_cost": total_cost,
            "active_buckets": len(all_raw_vals),
            "completed_buckets": len(completed_raw_vals),
            "avg_kwh": avg_kwh,
        },
        "series": series,
    }


async def _post_unifi_report(
    uclient: httpx.AsyncClient,
    base_url: str,
    api_prefix: str,
    site: str,
    cookies: dict[str, str],
    csrf: str,
    endpoint: str,
    attrs: list[str],
    start_ms: int,
    end_ms: int,
    timeout: float = 6.0,
) -> list[dict[str, Any]] | None:
    """向 UniFi stat/report/* 发起单次 POST 查询；遇 401/403 返回 None 以便调用方触发重登"""
    req_headers = {"Content-Type": "application/json"}
    if csrf:
        req_headers["X-Csrf-Token"] = csrf
    rep_url = f"{base_url}{api_prefix}/api/s/{site}/stat/report/{endpoint}"
    rr = await uclient.post(
        rep_url,
        cookies=cookies,
        headers=req_headers,
        json={"attrs": attrs, "start": start_ms, "end": end_ms},
        timeout=timeout,
    )
    if rr.status_code in (401, 403):
        return None
    if rr.status_code == 200:
        rows = (rr.json() or {}).get("data") or []
        return sorted(rows, key=lambda x: x.get("time", 0))
    return []


async def _fetch_unifi_report_rows(
    endpoint: str,
    attrs: list[str],
    start_ms: int,
    end_ms: int,
) -> list[dict[str, Any]]:
    """复用 UniFi 会话拉取 stat/report/* 历史报表数据（支持 401/403 自动重登与异常降级）"""
    u_cfg = state.config.get("unifi", {}) or {}
    base_url = str(u_cfg.get("url", "")).strip().rstrip("/")
    username = str(u_cfg.get("username", "")).strip()
    password = str(u_cfg.get("password", "")).strip()
    site = str(u_cfg.get("site", "default")).strip() or "default"
    if not (base_url and username and password):
        return []
    try:
        async with httpx.AsyncClient(verify=False, follow_redirects=False) as uclient:
            for attempt in range(2):
                if attempt == 1:
                    state.unifi_cookies = {}
                cookies, csrf, api_prefix, _ = await _ensure_unifi_session(
                    base_url, username, password, force=(attempt == 1)
                )
                if not cookies:
                    break
                rows = await _post_unifi_report(
                    uclient, base_url, api_prefix, site, cookies, csrf,
                    endpoint, attrs, start_ms, end_ms,
                )
                if rows is None:
                    continue
                return rows
    except Exception as exc:
        logger.warning("UniFi 报表 %s 拉取异常: %s", endpoint, exc)
    return []


@app.get("/api/wan_history")
async def get_wan_history(range_param: str = Query("1h", alias="range")) -> dict[str, Any]:
    """查询 UniFi WAN 流量与历史报表详情（1h / 24h / 7d / 30d），供 WAN 流量详情弹窗展示"""
    rng = str(range_param or "1h").strip().lower()
    if rng not in ("1h", "24h", "7d", "30d"):
        rng = "1h"

    net = state.cache.get("network") or {}
    wan_meta = dict(net.get("wan_meta") or {})
    wan_meta["wan_rx"] = net.get("wan_rx", "0 KB/s")
    wan_meta["wan_tx"] = net.get("wan_tx", "0 KB/s")
    wan_meta["wan_latency_ms"] = net.get("wan_latency_ms")
    wan_meta["total_clients"] = net.get("total_clients", 0)
    wan_meta["wifi_clients"] = net.get("wifi_clients", 0)
    wan_meta["lan_clients"] = net.get("lan_clients", 0)

    now_t = time.time()
    if rng != "1h":
        cached = state.wan_report_cache.get(rng)
        if cached and (now_t - cached[0]) < 60.0:
            payload = dict(cached[1])
            payload["wan_meta"] = wan_meta
            return payload

    if rng == "1h":
        rx_arr = list(net.get("wan_rx_history") or state.wan_rx_history or [])
        tx_arr = list(net.get("wan_tx_history") or state.wan_tx_history or [])
        ts_arr = list(net.get("wan_ts_history") or state.wan_ts_history or [])
        n = min(len(rx_arr), len(tx_arr), len(ts_arr))
        raw_pts: list[tuple[str, float, float]] = [
            (str(ts_arr[i]), max(0.0, float(rx_arr[i])), max(0.0, float(tx_arr[i])))
            for i in range(n)
        ]
        max_bps = max([max(rx_b, tx_b) for _, rx_b, tx_b in raw_pts] or [0.0])
        use_mb = max_bps >= 1024.0 * 1024.0
        divisor = (1024.0 * 1024.0) if use_mb else 1024.0
        unit_lbl = "MB/s" if use_mb else "KB/s"
        series: list[dict[str, Any]] = [
            {
                "label": lbl,
                "rx": round(rx_b / divisor, 2),
                "tx": round(tx_b / divisor, 2),
                "rx_fmt": _format_speed_bytes(rx_b),
                "tx_fmt": _format_speed_bytes(tx_b),
            }
            for lbl, rx_b, tx_b in raw_pts
        ]
        if raw_pts:
            pk_rx = max(raw_pts, key=lambda x: x[1])
            pk_tx = max(raw_pts, key=lambda x: x[2])
            avg_rx = sum(x[1] for x in raw_pts) / len(raw_pts)
            avg_tx = sum(x[2] for x in raw_pts) / len(raw_pts)
            lat_txt = f"延迟 {wan_meta['wan_latency_ms']} ms" if wan_meta.get("wan_latency_ms") is not None else "实时采样"
            cards = [
                {"k": "当前速率", "v": f"↓{net.get('wan_rx', '0 KB/s')}", "s": f"↑{net.get('wan_tx', '0 KB/s')} · {lat_txt}"},
                {"k": "1h 下载峰值", "v": _format_speed_bytes(pk_rx[1]), "s": f"出现于 {pk_rx[0]}"},
                {"k": "1h 上传峰值", "v": _format_speed_bytes(pk_tx[2]), "s": f"出现于 {pk_tx[0]}"},
                {"k": "1h 平均速率", "v": f"↓{_format_speed_bytes(avg_rx)}", "s": f"↑{_format_speed_bytes(avg_tx)} · {len(series)} 点"},
            ]
        else:
            cards = [
                {"k": "当前速率", "v": f"↓{net.get('wan_rx', '0 KB/s')}", "s": f"↑{net.get('wan_tx', '0 KB/s')}"},
                {"k": "1h 下载峰值", "v": "--", "s": "暂无样本"},
                {"k": "1h 上传峰值", "v": "--", "s": "暂无样本"},
                {"k": "1h 平均速率", "v": "--", "s": "等待采集中"},
            ]
        return {
            "range": rng,
            "mode": "rate",
            "unit": unit_lbl,
            "subtitle": "实时速率采样 (10秒/次 · 内存保留近 1 小时)",
            "summary_cards": cards,
            "series": series,
            "wan_meta": wan_meta,
        }

    end_ms = int(now_t * 1000)
    span_hours = 24 if rng == "24h" else (7 * 24 if rng == "7d" else 30 * 24)
    start_ms = end_ms - span_hours * 3600 * 1000
    endpoint = "hourly.site" if rng == "24h" else "daily.site"
    rows = await _fetch_unifi_report_rows(
        endpoint=endpoint,
        attrs=["wan-rx_bytes", "wan-tx_bytes", "num_sta", "time"],
        start_ms=start_ms,
        end_ms=end_ms,
    )

    raw_items: list[tuple[int, float, float]] = []
    for row in rows:
        ts_ms = int(row.get("time") or 0)
        rx_b = max(0.0, float(row.get("wan-rx_bytes") or 0))
        tx_b = max(0.0, float(row.get("wan-tx_bytes") or 0))
        if ts_ms > 0:
            raw_items.append((ts_ms, rx_b, tx_b))

    max_b = max([max(rx_b, tx_b) for _, rx_b, tx_b in raw_items] or [0.0])
    use_gb = max_b >= (1024.0 ** 3)
    divisor = (1024.0 ** 3) if use_gb else (1024.0 ** 2)
    unit_lbl = "GB" if use_gb else "MB"

    series_vol: list[dict[str, Any]] = []
    for ts_ms, rx_b, tx_b in raw_items:
        dt = datetime.fromtimestamp(ts_ms / 1000.0, TZ_CN)
        lbl = dt.strftime("%H:00") if rng == "24h" else dt.strftime("%m-%d")
        item: dict[str, Any] = {
            "label": lbl,
            "rx": round(rx_b / divisor, 2),
            "tx": round(tx_b / divisor, 2),
            "rx_fmt": _format_bytes_compact(rx_b, with_space=True) or "0 MB",
            "tx_fmt": _format_bytes_compact(tx_b, with_space=True) or "0 MB",
            "total_fmt": _format_bytes_compact(rx_b + tx_b, with_space=True) or "0 MB",
        }
        if rng == "24h":
            item["rx_spd_fmt"] = _format_speed_bytes(rx_b / 3600.0)
            item["tx_spd_fmt"] = _format_speed_bytes(tx_b / 3600.0)
        series_vol.append(item)

    sum_rx = sum(x[1] for x in raw_items)
    sum_tx = sum(x[2] for x in raw_items)
    sum_all = sum_rx + sum_tx
    if raw_items:
        pk_item = max(raw_items, key=lambda x: x[1] + x[2])
        pk_dt = datetime.fromtimestamp(pk_item[0] / 1000.0, TZ_CN)
        pk_lbl = pk_dt.strftime("%m-%d %H:00") if rng == "24h" else pk_dt.strftime("%m-%d")
        cnt = len(raw_items)
        if rng == "24h":
            avg_rx_spd = _format_speed_bytes(sum_rx / (cnt * 3600.0))
            avg_tx_spd = _format_speed_bytes(sum_tx / (cnt * 3600.0))
            cards = [
                {"k": "24h 总下载", "v": _format_bytes_compact(sum_rx, True) or "0 MB", "s": f"均速 {avg_rx_spd}"},
                {"k": "24h 总上传", "v": _format_bytes_compact(sum_tx, True) or "0 MB", "s": f"均速 {avg_tx_spd}"},
                {"k": "峰值时段流量", "v": _format_bytes_compact(pk_item[1] + pk_item[2], True) or "0 MB", "s": f"{pk_lbl} (↓{_format_bytes_compact(pk_item[1])})"},
                {"k": "24h 总吞吐", "v": _format_bytes_compact(sum_all, True) or "0 MB", "s": f"共 {cnt} 小时数据"},
            ]
        else:
            days_lbl = "7天" if rng == "7d" else "30天"
            cards = [
                {"k": f"{days_lbl}总下载", "v": _format_bytes_compact(sum_rx, True) or "0 MB", "s": f"日均 {_format_bytes_compact(sum_rx / cnt, True) or '0 MB'}"},
                {"k": f"{days_lbl}总上传", "v": _format_bytes_compact(sum_tx, True) or "0 MB", "s": f"日均 {_format_bytes_compact(sum_tx / cnt, True) or '0 MB'}"},
                {"k": "单日峰值流量", "v": _format_bytes_compact(pk_item[1] + pk_item[2], True) or "0 MB", "s": f"{pk_lbl} (↓{_format_bytes_compact(pk_item[1])} · ↑{_format_bytes_compact(pk_item[2])})"},
                {"k": f"{days_lbl}总吞吐", "v": _format_bytes_compact(sum_all, True) or "0 MB", "s": f"日均 {_format_bytes_compact(sum_all / cnt, True) or '0 MB'}"},
            ]
    else:
        cards = [
            {"k": "总下载", "v": "--", "s": "暂无报表"},
            {"k": "总上传", "v": "--", "s": "暂无报表"},
            {"k": "峰值流量", "v": "--", "s": "--"},
            {"k": "总吞吐", "v": "--", "s": "UniFi 报表未返回数据"},
        ]

    payload_out: dict[str, Any] = {
        "range": rng,
        "mode": "volume",
        "unit": unit_lbl,
        "subtitle": (
            "UniFi 控制器按小时统计 (跨重启持久化)"
            if rng == "24h"
            else f"UniFi 控制器按日统计 (近 {'7' if rng == '7d' else '30'} 天 · 跨重启持久化)"
        ),
        "summary_cards": cards,
        "series": series_vol,
        "wan_meta": wan_meta,
    }
    state.wan_report_cache[rng] = (now_t, payload_out)
    return payload_out


@app.get("/api/discover/weather")
async def discover_weather() -> dict[str, Any]:
    """辅助排查接口（严格脱敏）：查看当前生效天气源（和风 JWT / Open-Meteo）与三重防超限配额状态"""
    w_cfg = state.config.get("weather", {}) or {}
    q_cfg = w_cfg.get("qweather") or {}
    now_t = time.time()
    month, used = _qweather_load_quota(q_cfg)
    monthly_limit = max(100, min(49000, int(q_cfg.get("monthly_limit", 45000))))
    now_ttl = max(900, int(q_cfg.get("now_cache_seconds", 1200)))
    daily_ttl = max(3600, int(q_cfg.get("daily_cache_seconds", 7200)))
    dev_id_str = str(q_cfg.get("developer_id", "") or q_cfg.get("iss", "") or "").strip()
    return {
        "active_source": state.cache["weather"].get("source", "open-meteo"),
        "qweather_enabled": bool(q_cfg.get("enabled", False)),
        "qweather_host_configured": bool(str(q_cfg.get("api_host", "")).strip() and "YOUR_" not in str(q_cfg.get("api_host", ""))),
        "qweather_developer_id_configured": bool(dev_id_str and "YOUR_" not in dev_id_str),
        "qweather_jwt_ready": bool(
            dev_id_str
            and "YOUR_" not in dev_id_str
            and str(q_cfg.get("project_id", "")).strip()
            and "YOUR_" not in str(q_cfg.get("project_id", ""))
            and str(q_cfg.get("credential_id", "")).strip()
            and "YOUR_" not in str(q_cfg.get("credential_id", ""))
            and _load_qweather_private_key(q_cfg)
        ),
        "qweather_quota": {
            "month": month,
            "used": used,
            "limit": monthly_limit,
            "remaining": max(0, monthly_limit - used),
            "circuit_open": state.qweather_circuit_open or used >= monthly_limit,
            "now_ttl_sec": now_ttl,
            "daily_ttl_sec": daily_ttl,
            "now_cache_age_sec": int(now_t - state.qweather_now_ts) if state.qweather_now_ts else None,
            "daily_cache_age_sec": int(now_t - state.qweather_daily_ts) if state.qweather_daily_ts else None,
            "cooldown_left_sec": max(0, int(state.qweather_error_until - now_t)),
            "rate_limit_per_min": max(1, min(10, int(q_cfg.get("rate_limit_per_min", 4)))),
        },
        "qweather_last_error": state.qweather_last_error,
        "weather": state.cache["weather"],
    }


@app.get("/favicon.svg")
@app.get("/favicon.ico")
async def favicon() -> FileResponse:
    return FileResponse(STATIC_DIR / "favicon.svg", media_type="image/svg+xml")


@app.get("/")
async def index() -> FileResponse:
    return FileResponse(STATIC_DIR / "index.html")


app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")
