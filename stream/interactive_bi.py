#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""spark-retail-dw · 交互式 BI 看板（Streamlit + Plotly）

在现有离线 ADS（dw_ads）与实时 ADS/DWS（rt_dw）之上做一层交互式 BI：
  - 90 天日 GMV 趋势：离线 ADS vs 实时（连续聚合 ADS / 事件时间窗口 DWS 可选）
  - 离线 vs 实时逐日差值、最大绝对日差、差异天数（容差 0.01 元）
  - 关键 KPI：GMV、订单数、客单价、日均 GMV、日均 UV
  - 品类 / 年龄结构：ADS 全量 90 天，或按所选日期区间由 DWD 明细重算
  - 日期筛选（全部 / 最近 30 天 / 最近 14 天 / 自定义）、口径筛选（实时口径、结构口径）
  - 刷新时间、查询耗时、数据健康与对账校验

正确性约定
----------
1. 核心指标只来自现有 ADS：dw_ads.daily_gmv / category_rank / age_dist 与
   rt_dw.ads_daily_gmv。启动时先对账：90 天、总额 931,323,579.76 元（容差 0.01 元）、
   逐日最大绝对差 ≤ 0.01 元、差异天数 0；核心 3 项校验任一失败则停止展示图表。
2. rt_dw.dws_daily_gmv_window（事件时间窗口 DWS：读取 DWD event_time；95 天
   watermark bootstrap + 0 元哨兵；1 天 TUMBLE；event_time 为源表补充的日内时间，
   非线上埋点）与 rt_dw.dwd_order_detail（区间结构重算）属于「增强口径」：先与
   ADS 对账，通过才启用；不可用或对账不通过时自动降级为 ADS 全量口径并在页面
   标注，绝不展示未对账数字。
3. 页面展示的是 2026-01-01 ~ 2026-03-31 的 90 天历史快照（非实时生产数据）。
   「最近刷新」是本次重新查询 MySQL 的时间，不代表有新数据写入；页面只读 MySQL
   已落库结果，主链路 Flink 作业状态（是否运行/是否在消费）不作为页面数据实时性
   的承诺。

运行（VM）
----------
    /home/data/bi_env/bin/streamlit run stream/interactive_bi.py \
        --server.port 8501 --server.address 0.0.0.0 --server.headless true \
        --theme.primaryColor "#3C8C8C" --theme.backgroundColor "#F4F8F8" \
        --theme.secondaryBackgroundColor "#FFFFFF" --theme.textColor "#1F4E4E"

环境变量
--------
    MYSQL_HOST / MYSQL_PORT / MYSQL_USER / MYSQL_PASSWORD   默认 127.0.0.1:3306 root/123456
    MYSQL_DB_OFFLINE / MYSQL_DB_REALTIME                  默认 dw_ads / rt_dw（测试时可指向快照副本）

依赖：stream/requirements_bi.txt（独立 venv，例如 /home/data/bi_env，不污染 ai/ 的 venv）。
"""
from __future__ import annotations

import html as html_lib
import os
import time
from datetime import date, datetime, timedelta
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd
import plotly.graph_objects as go
import streamlit as st
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL

# ---------------------------------------------------------------------------
# 常量与配色（延续 docs/rt_dashboard.png 的青绿色系）
# ---------------------------------------------------------------------------
OFFLINE_DB_DEFAULT = "dw_ads"
REALTIME_DB_DEFAULT = "rt_dw"

EXPECTED_DAYS = 90
EXPECTED_TOTAL = Decimal("931323579.76")
TOLERANCE = Decimal("0.01")
CACHE_TTL_SECONDS = 60

DATE_PRESETS = ["全部 90 天", "最近 30 天", "最近 14 天", "自定义"]
PRESET_ALL, PRESET_30, PRESET_14, PRESET_CUSTOM = DATE_PRESETS

CALIBER_ADS = "连续聚合 ADS"
CALIBER_WINDOW = "事件时间窗口 DWS"
CALIBER_OPTIONS = [CALIBER_ADS, CALIBER_WINDOW]

SCOPE_RANGE = "当前日期区间（明细重算）"
SCOPE_ADS = "ADS 全量 90 天"
SCOPE_OPTIONS = [SCOPE_RANGE, SCOPE_ADS]

AGE_ORDER = ["18-25", "26-35", "36-45", "46+"]

CST = ZoneInfo("Asia/Shanghai")

TEAL = "#3C8C8C"
DARK = "#1F4E4E"
ORANGE = "#D98C4A"
ORANGE_DARK = "#A86A2C"
ACCENT = "#86B6B6"
MUTED = "#6E8585"
LINE = "#E1EDED"
PAGE_BG = "#F4F8F8"
CARD_BG = "#FFFFFF"
AMBER_BG = "#FFF8EC"
AMBER_LINE = "#F1DDBC"
AMBER_INK = "#7A5B2E"
GREEN_BG = "#EDF7F3"
GREEN_LINE = "#BFE3D6"
GREEN_INK = "#1E6B55"
RED_BG = "#FDF1EF"
RED_LINE = "#F3C9C2"
RED_INK = "#A53D33"

PLOT_FONT = "Microsoft YaHei, PingFang SC, Noto Sans CJK SC, 'Segoe UI', sans-serif"


# ---------------------------------------------------------------------------
# 配置 / 小工具
# ---------------------------------------------------------------------------
def mysql_settings() -> dict:
    """从环境变量读取 MySQL 连接与库名（默认值适配 VM 环境）。"""
    return {
        "host": os.getenv("MYSQL_HOST", "127.0.0.1"),
        "port": int(os.getenv("MYSQL_PORT", "3306")),
        "user": os.getenv("MYSQL_USER", "root"),
        "password": os.getenv("MYSQL_PASSWORD", "123456"),
        "offline_db": os.getenv("MYSQL_DB_OFFLINE", OFFLINE_DB_DEFAULT),
        "realtime_db": os.getenv("MYSQL_DB_REALTIME", REALTIME_DB_DEFAULT),
    }


def _now_cst() -> str:
    return datetime.now(CST).strftime("%Y-%m-%d %H:%M:%S")


def _env_dbs() -> tuple[str, str]:
    return os.getenv("MYSQL_DB_OFFLINE", OFFLINE_DB_DEFAULT), os.getenv("MYSQL_DB_REALTIME", REALTIME_DB_DEFAULT)


def _to_decimal(value) -> Decimal | None:
    if value is None:
        return None
    try:
        if pd.isna(value):
            return None
    except (TypeError, ValueError):
        pass
    try:
        dec = Decimal(str(value).strip())
    except (InvalidOperation, ValueError):
        return None
    return dec if dec.is_finite() else None


def _sum_dec(values) -> tuple[Decimal, int]:
    """Decimal 求和，返回 (合计, 无法解析/缺失的个数)。"""
    total = Decimal("0")
    missing = 0
    for value in values:
        if isinstance(value, Decimal) and value.is_finite():
            total += value
        else:
            missing += 1
    return total, missing


def _fmt_money(value: Decimal | float | int) -> str:
    dec = value if isinstance(value, Decimal) else Decimal(str(value))
    return f"{dec.quantize(Decimal('0.01'), rounding=ROUND_HALF_UP):,.2f}"


def _fmt_plain(value: Decimal | float) -> str:
    dec = value if isinstance(value, Decimal) else Decimal(str(value))
    text = format(dec.normalize(), "f")
    return text if text not in ("", "-0") else "0"


def _fmt_sci(value: float | Decimal) -> str:
    return f"{float(value):.2e}"


def _fmt_signed_sci(value: float | Decimal) -> str:
    return f"{float(value):+.2e}"


def _fmt_yuan_parts(value: float) -> tuple[str, str]:
    """把很小的对账差格式化成 (数值, 单位)：接近 0 时显示 0.00 元，精确值放副标题。"""
    if abs(value) < 0.005:
        return "0.00", "元"
    if abs(value) < 1:
        return f"{value:.6f}", "元"
    return f"{value:,.2f}", "元"


def _fmt_gmv_big(value: float) -> tuple[str, str]:
    if abs(value) >= 1e8:
        return f"{value / 1e8:.4f}", "亿元"
    return f"{value / 1e4:,.2f}", "万元"


def _fmt_yuan_short(value: float) -> str:
    val, unit = _fmt_yuan_parts(value)
    return f"{val} {unit}"


def _text_series(series: pd.Series) -> pd.Series:
    """把列转成去空白字符串 Series；空值 / 'None' / 'nan' 统一为 None。"""
    out: list[str | None] = []
    for value in series.tolist():
        try:
            is_na = value is None or pd.isna(value)
        except (TypeError, ValueError):
            is_na = False
        if is_na:
            out.append(None)
            continue
        text = str(value).strip()
        out.append(text if text and text not in ("None", "nan", "<NA>") else None)
    return pd.Series(out, index=series.index, dtype=object)


# ---------------------------------------------------------------------------
# 数据读取
# ---------------------------------------------------------------------------
def build_engine(host: str, port: int, user: str, password: str, database: str):
    url = URL.create(
        "mysql+pymysql",
        username=user,
        password=password,
        host=host,
        port=port,
        database=database,
        query={"charset": "utf8mb4"},
    )
    return create_engine(url, future=True, pool_pre_ping=True)


def _table_columns(engine, qualified_table: str) -> list[str]:
    rows = pd.read_sql(text(f"SHOW COLUMNS FROM {qualified_table}"), engine)
    return [str(c) for c in rows["Field"].tolist()]


def _short_exc(exc: Exception) -> str:
    """把数据库异常压成一行，便于页面降级提示展示。"""
    raw = str(exc) or ""
    if "doesn't exist" in raw.lower() or "unknown table" in raw.lower():
        return "表不存在"
    first = raw.splitlines()[0][:120] if raw else ""
    return f"{type(exc).__name__}: {first}" if first else type(exc).__name__


def _read_optional(engine, sql: str, label: str, errors: list[str]) -> pd.DataFrame | None:
    """读取可选表；失败时记录原因并返回 None（不影响核心 ADS 对账）。"""
    try:
        return pd.read_sql(text(sql), engine)
    except Exception as exc:  # 可选表在重建/缺列/表不存在时都应优雅降级
        first = str(exc).splitlines()[0][:160] if str(exc) else ""
        errors.append(f"{label}读取失败：{type(exc).__name__}: {first}")
        return None


def _normalize_offline(raw: pd.DataFrame) -> pd.DataFrame:
    return pd.DataFrame({
        "date": pd.to_datetime(raw["order_date"], errors="coerce").dt.normalize(),
        "order_cnt": pd.to_numeric(raw["order_cnt"], errors="coerce"),
        "uv": pd.to_numeric(raw["uv"], errors="coerce"),
        "gmv": pd.to_numeric(raw["gmv"], errors="coerce"),
        "gmv_dec": [_to_decimal(v) for v in raw["gmv"]],
    }).sort_values("date").reset_index(drop=True)


def _normalize_realtime(raw: pd.DataFrame, date_col: str = "dt") -> pd.DataFrame:
    return pd.DataFrame({
        "date": pd.to_datetime(raw[date_col], errors="coerce").dt.normalize(),
        "gmv": pd.to_numeric(raw["gmv"], errors="coerce"),
        "gmv_dec": [_to_decimal(v) for v in raw["gmv"]],
    }).sort_values("date").reset_index(drop=True)


def _normalize_window(raw: pd.DataFrame) -> pd.DataFrame:
    return pd.DataFrame({
        "date": pd.to_datetime(raw["dt"], errors="coerce").dt.normalize(),
        "gmv": pd.to_numeric(raw["gmv"], errors="coerce"),
        "gmv_dec": [_to_decimal(v) for v in raw["gmv"]],
    }).sort_values("date").reset_index(drop=True)


def _normalize_category(raw: pd.DataFrame) -> pd.DataFrame:
    return pd.DataFrame({
        "category": _text_series(raw["category"]),
        "gmv": pd.to_numeric(raw["gmv"], errors="coerce"),
        "gmv_dec": [_to_decimal(v) for v in raw["gmv"]],
        "ratio_pct": pd.to_numeric(raw["ratio_pct"], errors="coerce"),
    })


def _normalize_age(raw: pd.DataFrame) -> pd.DataFrame:
    return pd.DataFrame({
        "age_group": _text_series(raw["age_group"]),
        "gmv": pd.to_numeric(raw["gmv"], errors="coerce"),
        "gmv_dec": [_to_decimal(v) for v in raw["gmv"]],
        "order_cnt": pd.to_numeric(raw["order_cnt"], errors="coerce"),
    })


def _prepare_dwd(dwd_raw: pd.DataFrame, products_raw: pd.DataFrame | None,
                 users_raw: pd.DataFrame | None) -> pd.DataFrame:
    """整理 DWD 明细：优先用 DWD 自带维表字段（category / age_group），缺失时回退 join 维表。"""
    df = pd.DataFrame({
        "order_id": pd.to_numeric(dwd_raw["order_id"], errors="coerce"),
        "order_date": pd.to_datetime(dwd_raw["order_date"], errors="coerce").dt.normalize(),
        "amount": pd.to_numeric(dwd_raw["amount"], errors="coerce"),
    })
    df["user_id"] = pd.to_numeric(dwd_raw["user_id"], errors="coerce") if "user_id" in dwd_raw.columns else np.nan
    df["product_id"] = pd.to_numeric(dwd_raw["product_id"], errors="coerce") if "product_id" in dwd_raw.columns else np.nan
    df["category"] = _text_series(dwd_raw["category"]) if "category" in dwd_raw.columns else pd.Series([None] * len(df), index=df.index, dtype=object)
    df["age_group"] = _text_series(dwd_raw["age_group"]) if "age_group" in dwd_raw.columns else pd.Series([None] * len(df), index=df.index, dtype=object)

    # 品类缺失 → 用商品维表补
    if df["category"].isna().any() and products_raw is not None and len(products_raw):
        prod_map: dict[int, str] = {}
        for row in products_raw[["product_id", "category"]].itertuples(index=False):
            if pd.notna(row[0]) and pd.notna(row[1]):
                prod_map[int(row[0])] = str(row[1]).strip()
        filled = df["product_id"].map(prod_map)
        df["category"] = df["category"].where(df["category"].notna(), filled)

    # 年龄组缺失 → 用用户维表 age 派生
    if df["age_group"].isna().any() and users_raw is not None and len(users_raw):
        age_map: dict[int, float] = {}
        for row in users_raw[["user_id", "age"]].itertuples(index=False):
            if pd.notna(row[0]) and pd.notna(row[1]):
                age_map[int(row[0])] = float(row[1])
        ages = df["user_id"].map(age_map)
        derived = np.select(
            [ages.isna(), ages <= 25, ages <= 35, ages <= 45],
            ["未知", "18-25", "26-35", "36-45"],
            default="46+",
        )
        df["age_group"] = df["age_group"].where(df["age_group"].notna(), pd.Series(derived, index=df.index))

    return df[["order_id", "order_date", "amount", "user_id", "product_id", "category", "age_group"]]


# ---------------------------------------------------------------------------
# 校验辅助
# ---------------------------------------------------------------------------
def _diff_stats(base: pd.DataFrame, other: pd.DataFrame, base_col: str, other_col: str,
                tolerance: float = float(TOLERANCE)) -> dict:
    """按日期对齐两份序列，返回逐日差异统计（other − base）。"""
    merged = (base[["date", base_col]]
              .merge(other[["date", other_col]], on="date", how="inner")
              .sort_values("date")
              .reset_index(drop=True))
    if merged.empty:
        return {
            "n": 0, "max_abs": float("nan"), "max_date": None,
            "max_signed": float("nan"), "mismatch": 0, "zero": 0, "abs_sum": 0.0,
        }
    diff = merged[other_col].to_numpy(dtype=float) - merged[base_col].to_numpy(dtype=float)
    abs_diff = np.abs(diff)
    idx = int(np.argmax(abs_diff))
    return {
        "n": int(len(merged)),
        "max_abs": float(abs_diff[idx]),
        "max_date": pd.Timestamp(merged["date"].iloc[idx]),
        "max_signed": float(diff[idx]),
        "mismatch": int((abs_diff > tolerance).sum()),
        "zero": int((abs_diff == 0.0).sum()),
        "abs_sum": float(abs_diff.sum()),
    }


def _check_offline(offline: pd.DataFrame) -> dict:
    """核心校验 1：离线 ADS 日表 90 天、连续、无重复、总额 = 目标值。"""
    tol = TOLERANCE
    reasons: list[str] = []
    rows = len(offline)
    total_dec, missing_dec = _sum_dec(offline["gmv_dec"])
    orders = int(offline["order_cnt"].fillna(0).sum())
    valid = (
        rows > 0
        and offline["date"].notna().all()
        and offline["gmv"].notna().all()
        and offline["order_cnt"].notna().all()
        and offline["uv"].notna().all()
        and missing_dec == 0
        and (offline["order_cnt"] >= 0).all()
        and (offline["uv"] >= 0).all()
    )
    start = offline["date"].min() if rows else None
    end = offline["date"].max() if rows else None
    unique_dates = int(offline["date"].nunique()) if rows else 0
    contiguous = bool(rows and pd.notna(start) and pd.notna(end) and int((end - start).days + 1) == rows)

    if not valid:
        reasons.append("存在空值/非法行（日期、订单数、UV 或 GMV 无法解析）")
    if rows != EXPECTED_DAYS:
        reasons.append(f"天数 {rows} ≠ {EXPECTED_DAYS}")
    if unique_dates != rows:
        reasons.append(f"存在重复日期 {rows - unique_dates} 行")
    if rows and not contiguous:
        reasons.append(f"日期不连续（{start:%Y-%m-%d} ~ {end:%Y-%m-%d}，跨 {int((end - start).days + 1)} 天）")
    if abs(total_dec - EXPECTED_TOTAL) > tol:
        reasons.append(f"总额 {_fmt_money(total_dec)} 元 ≠ 目标 {_fmt_money(EXPECTED_TOTAL)} 元")

    ok = not reasons
    if ok:
        detail = (
            f"{rows} 天（{start:%Y-%m-%d} ~ {end:%Y-%m-%d}，连续无缺口）· 订单 {orders:,} 单 · "
            f"总额 {_fmt_money(total_dec)} 元"
        )
    else:
        detail = "；".join(reasons)
    return {
        "ok": ok, "detail": detail, "total": total_dec, "orders": orders,
        "start": start, "end": end, "rows": rows,
    }


def _check_realtime_ads(offline: pd.DataFrame, ads: pd.DataFrame) -> dict:
    """核心校验 2：实时 ADS 与离线逐日对账（天数/总额/最大日差/差异天数）。"""
    tol_f = float(TOLERANCE)
    reasons: list[str] = []
    rows = len(ads)
    total_dec, missing_dec = _sum_dec(ads["gmv_dec"])
    off_dates = set(offline["date"].dropna())
    ads_dates = set(ads["date"].dropna())
    valid = rows > 0 and ads["date"].notna().all() and ads["gmv"].notna().all() and missing_dec == 0

    base = offline[["date", "gmv"]].rename(columns={"gmv": "offline_gmv"})
    other = ads[["date", "gmv"]].rename(columns={"gmv": "ads_gmv"})
    stats = _diff_stats(base, other, "offline_gmv", "ads_gmv", tol_f)

    if not valid:
        reasons.append("实时 ADS 存在空值/非法行或为空")
    if rows != EXPECTED_DAYS:
        reasons.append(f"天数 {rows} ≠ {EXPECTED_DAYS}")
    if ads_dates != off_dates:
        reasons.append(
            f"日期与离线不一致（实时 {len(ads_dates)} 天 / 离线 {len(off_dates)} 天，"
            f"缺失 {len(off_dates - ads_dates)} 天、多出 {len(ads_dates - off_dates)} 天）"
        )
    if abs(total_dec - EXPECTED_TOTAL) > TOLERANCE:
        reasons.append(f"总额 {_fmt_money(total_dec)} 元 ≠ 目标 {_fmt_money(EXPECTED_TOTAL)} 元")
    if not np.isfinite(stats["max_abs"]):
        reasons.append("与离线无可对齐日期")
    else:
        if stats["max_abs"] > tol_f:
            reasons.append(f"最大日差 {stats['max_abs']:.2e} 元 > 容差 {_fmt_plain(TOLERANCE)} 元")
        if stats["mismatch"] > 0:
            reasons.append(f"差异天数 {stats['mismatch']} 天 > 0")

    ok = not reasons
    if ok:
        detail = (
            f"{rows} 天对齐（{offline['date'].min():%Y-%m-%d} ~ {offline['date'].max():%Y-%m-%d}）· "
            f"总额 {_fmt_money(total_dec)} 元 · 最大日差 {stats['max_abs']:.2e} 元（{stats['max_date']:%Y-%m-%d}）· "
            f"差异天数 {stats['mismatch']} 天（|差| > {_fmt_plain(TOLERANCE)} 元）· 差值恰为 0 共 {stats['zero']} 天"
        )
    else:
        detail = "；".join(reasons)
    return {"ok": ok, "detail": detail, "total": total_dec, "stats": stats, "rows": rows}


def _check_structure_ads(cat: pd.DataFrame, age: pd.DataFrame, offline: pd.DataFrame) -> dict:
    """核心校验 3：ADS 品类/年龄结构表与离线日表自洽。"""
    tol = TOLERANCE
    reasons: list[str] = []
    cat_total_dec, cat_missing = _sum_dec(cat["gmv_dec"])
    age_total_dec, age_missing = _sum_dec(age["gmv_dec"])
    off_total_dec, _ = _sum_dec(offline["gmv_dec"])
    offline_orders = int(offline["order_cnt"].fillna(0).sum())

    cat_valid = (
        len(cat) > 0
        and cat["category"].notna().all()
        and cat["gmv"].notna().all()
        and cat["ratio_pct"].notna().all()
        and cat_missing == 0
        and cat["category"].is_unique
    )
    age_valid = (
        len(age) > 0
        and age["age_group"].notna().all()
        and age["gmv"].notna().all()
        and age["order_cnt"].notna().all()
        and age_missing == 0
        and age["age_group"].is_unique
    )
    ratio_diff = float("inf")
    age_orders = 0

    if not cat_valid:
        reasons.append("品类结构表为空，或存在空值/重复")
    else:
        if abs(cat_total_dec - off_total_dec) > tol:
            reasons.append(f"品类合计 {_fmt_money(cat_total_dec)} 元 ≠ 离线总额 {_fmt_money(off_total_dec)} 元")
        cat_sum = float(cat["gmv"].sum())
        if cat_sum <= 0:
            reasons.append("品类 GMV 合计 ≤ 0")
        else:
            ratio_calc = cat["gmv"] / cat_sum * 100
            ratio_diff = float((cat["ratio_pct"] - ratio_calc).abs().max())
            if not np.isfinite(ratio_diff) or ratio_diff > 0.01:
                reasons.append(f"存储占比与重算占比最大差 {ratio_diff:.4f} pct > 0.01 pct")

    if not age_valid:
        reasons.append("年龄结构表为空，或存在空值/重复")
    else:
        if abs(age_total_dec - off_total_dec) > tol:
            reasons.append(f"年龄合计 {_fmt_money(age_total_dec)} 元 ≠ 离线总额 {_fmt_money(off_total_dec)} 元")
        age_orders = int(age["order_cnt"].sum())
        if age_orders != offline_orders:
            reasons.append(f"年龄订单合计 {age_orders:,} 单 ≠ 离线订单 {offline_orders:,} 单")
        if (age["order_cnt"] < 0).any():
            reasons.append("年龄订单数存在负值")

    ok = not reasons
    if ok:
        detail = (
            f"品类 {len(cat)} 类合计 {_fmt_money(cat_total_dec)} 元（存储占比 vs 重算最大差 {ratio_diff:.4f} pct）· "
            f"年龄 {len(age)} 组合计 {_fmt_money(age_total_dec)} 元 / {age_orders:,} 单（与离线订单一致）"
        )
    else:
        detail = "；".join(reasons)
    return {"ok": ok, "detail": detail, "cat_total": cat_total_dec, "age_total": age_total_dec, "age_orders": age_orders}


def _check_window(window: pd.DataFrame | None, offline: pd.DataFrame, ads: pd.DataFrame,
                  window_reason: str = "") -> dict:
    """增强校验：实时事件时间窗口 DWS 与离线 ADS / 实时 ADS 对账。"""
    if window is None:
        return {
            "ok": False, "available": False, "detail": f"不可用（已降级为连续聚合 ADS）：{window_reason or '窗口表不可用'}",
            "reasons": [window_reason or "窗口表不可用"], "total": None, "stats_off": None, "stats_ads": None,
        }
    tol_f = float(TOLERANCE)
    reasons: list[str] = []
    rows = len(window)
    total_dec, missing_dec = _sum_dec(window["gmv_dec"])
    off_dates = set(offline["date"].dropna())
    win_dates = set(window["date"].dropna())
    valid = rows > 0 and window["date"].notna().all() and window["gmv"].notna().all() and missing_dec == 0

    base = offline[["date", "gmv"]].rename(columns={"gmv": "offline_gmv"})
    ads_v = ads[["date", "gmv"]].rename(columns={"gmv": "ads_gmv"})
    win_v = window[["date", "gmv"]].rename(columns={"gmv": "window_gmv"})
    st_off = _diff_stats(base, win_v, "offline_gmv", "window_gmv", tol_f)
    st_ads = _diff_stats(ads_v, win_v, "ads_gmv", "window_gmv", tol_f)

    if not valid:
        reasons.append("窗口表为空，或存在空值/非法行")
    if rows != EXPECTED_DAYS:
        reasons.append(f"天数 {rows} ≠ {EXPECTED_DAYS}")
    if window["date"].duplicated().any():
        reasons.append(f"存在重复日期 {int(window['date'].duplicated().sum())} 行")
    if win_dates != off_dates:
        reasons.append(
            f"日期与离线不一致（窗口 {len(win_dates)} 天 / 离线 {len(off_dates)} 天，"
            f"缺失 {len(off_dates - win_dates)} 天、多出 {len(win_dates - off_dates)} 天）"
        )
    if abs(total_dec - EXPECTED_TOTAL) > TOLERANCE:
        reasons.append(f"总额 {_fmt_money(total_dec)} 元 ≠ 目标 {_fmt_money(EXPECTED_TOTAL)} 元")
    if not np.isfinite(st_off["max_abs"]):
        reasons.append("与离线无可对齐日期")
    else:
        if st_off["max_abs"] > tol_f:
            reasons.append(f"与离线最大日差 {st_off['max_abs']:.2e} 元 > 容差 {_fmt_plain(TOLERANCE)} 元")
        if st_off["mismatch"] > 0:
            reasons.append(f"与离线差异天数 {st_off['mismatch']} 天 > 0")
    if not np.isfinite(st_ads["max_abs"]):
        reasons.append("与实时 ADS 无可对齐日期")
    elif st_ads["max_abs"] > tol_f:
        reasons.append(f"与实时 ADS 最大差 {st_ads['max_abs']:.2e} 元 > 容差 {_fmt_plain(TOLERANCE)} 元")

    ok = not reasons
    if ok:
        detail = (
            f"{rows} 天对齐（{offline['date'].min():%Y-%m-%d} ~ {offline['date'].max():%Y-%m-%d}）· 总额 {_fmt_money(total_dec)} 元 · "
            f"与离线最大日差 {st_off['max_abs']:.2e} 元（{st_off['max_date']:%Y-%m-%d}）· "
            f"与实时 ADS 最大差 {st_ads['max_abs']:.2e} 元 · 差异天数 {st_off['mismatch']} 天"
        )
    else:
        detail = "对账未通过（已降级为连续聚合 ADS）：" + "；".join(reasons)
    return {"ok": ok, "available": True, "detail": detail, "reasons": reasons,
            "total": total_dec, "stats_off": st_off, "stats_ads": st_ads}


def _check_dwd(dwd: pd.DataFrame | None, offline: pd.DataFrame, cat: pd.DataFrame, age: pd.DataFrame,
               dwd_reason: str = "") -> dict:
    """增强校验：DWD 明细 ↔ 离线日表 / 品类年龄结构；通过后才允许按日期区间重算结构。"""
    if dwd is None:
        return {
            "ok": False, "available": False,
            "detail": f"不可用（已降级为 ADS 全量 90 天结构）：{dwd_reason or 'DWD 明细不可用'}",
            "reasons": [dwd_reason or "DWD 明细不可用"], "metrics": {},
        }
    tol_f = float(TOLERANCE)
    reasons: list[str] = []
    rows = len(dwd)
    dwd_valid = (
        rows > 0
        and dwd["order_id"].notna().all()
        and dwd["order_date"].notna().all()
        and dwd["amount"].notna().all()
    )
    cat_missing = int(dwd["category"].isna().sum())
    age_missing = int(dwd["age_group"].isna().sum())
    off_dates = set(offline["date"].dropna())
    dwd_dates = set(dwd["order_date"].dropna())
    offline_orders = int(offline["order_cnt"].fillna(0).sum())
    offline_total = float(offline["gmv"].fillna(0).sum())
    dwd_orders = int(dwd["order_id"].nunique()) if rows else 0
    dwd_total = float(dwd["amount"].sum()) if rows else 0.0

    if not dwd_valid:
        reasons.append("存在空/非法 order_id、order_date 或 amount")
    if cat_missing:
        reasons.append(f"有 {cat_missing:,} 行无法关联品类")
    if age_missing:
        reasons.append(f"有 {age_missing:,} 行无法关联年龄组")
    if dwd_dates != off_dates:
        reasons.append(
            f"日期与离线不一致（DWD {len(dwd_dates)} 天 / 离线 {len(off_dates)} 天，"
            f"缺失 {len(off_dates - dwd_dates)} 天、多出 {len(dwd_dates - off_dates)} 天）"
        )
    if dwd_orders != offline_orders:
        reasons.append(f"订单数 {dwd_orders:,} ≠ 离线 ADS {offline_orders:,}")
    if abs(dwd_total - offline_total) > tol_f:
        reasons.append(f"总额 {dwd_total:,.2f} 元与离线 ADS 相差 {abs(dwd_total - offline_total):,.2f} 元 > {_fmt_plain(TOLERANCE)} 元")

    # 按日：订单数一致 + 金额差 ≤ 容差
    orders_match = 0
    per_day_max = float("inf")
    per_day_len = len(offline)
    dwd_daily = dwd.groupby("order_date", as_index=False).agg(dwd_orders=("order_id", "nunique"), dwd_gmv=("amount", "sum"))
    per_day = offline[["date", "order_cnt", "gmv"]].merge(dwd_daily, left_on="date", right_on="order_date", how="left")
    if len(per_day):
        orders_match = int((per_day["order_cnt"] == per_day["dwd_orders"]).sum())
        gmv_diff = (per_day["gmv"] - per_day["dwd_gmv"]).abs()
        if gmv_diff.notna().all():
            per_day_max = float(gmv_diff.max())
    if orders_match != per_day_len:
        reasons.append(f"按日订单数与离线 ADS 仅 {orders_match}/{per_day_len} 天一致")
    if not np.isfinite(per_day_max) or per_day_max > tol_f:
        reasons.append(f"按日金额与离线 ADS 最大差 {per_day_max:.2e} 元 > 容差 {_fmt_plain(TOLERANCE)} 元")

    # 品类全量重算 vs ADS
    cat_sets = False
    cat_diff = float("inf")
    dwd_cat = dwd.dropna(subset=["category"]).groupby("category", as_index=False)["amount"].sum().rename(columns={"amount": "dwd_gmv"})
    cat_cmp = cat[["category", "gmv"]].rename(columns={"gmv": "ads_gmv"}).merge(dwd_cat, on="category", how="outer")
    if len(cat_cmp):
        cat_sets = set(cat["category"].dropna()) == set(dwd_cat["category"].dropna()) and len(dwd_cat) == len(cat)
        if cat_cmp[["ads_gmv", "dwd_gmv"]].notna().all().all():
            cat_diff = float((cat_cmp["ads_gmv"] - cat_cmp["dwd_gmv"]).abs().max())
    if not cat_sets:
        reasons.append(f"品类集合与 ADS 不一致（ADS {len(cat)} 类 / DWD {len(dwd_cat)} 类）")
    if not np.isfinite(cat_diff) or cat_diff > tol_f:
        reasons.append(f"品类 GMV 与 ADS 最大差 {cat_diff:.2f} 元 > 容差 {_fmt_plain(TOLERANCE)} 元")

    # 年龄全量重算 vs ADS
    age_sets = False
    age_diff = float("inf")
    age_ord_diff = -1
    dwd_age = dwd.dropna(subset=["age_group"]).groupby("age_group", as_index=False).agg(
        dwd_gmv=("amount", "sum"), dwd_orders=("order_id", "nunique"))
    age_cmp = age[["age_group", "gmv", "order_cnt"]].rename(columns={"gmv": "ads_gmv", "order_cnt": "ads_orders"}).merge(dwd_age, on="age_group", how="outer")
    if len(age_cmp):
        age_sets = set(age["age_group"].dropna()) == set(dwd_age["age_group"].dropna()) and len(dwd_age) == len(age)
        if age_cmp[["ads_gmv", "dwd_gmv"]].notna().all().all():
            age_diff = float((age_cmp["ads_gmv"] - age_cmp["dwd_gmv"]).abs().max())
        if age_cmp[["ads_orders", "dwd_orders"]].notna().all().all():
            age_ord_diff = int((age_cmp["ads_orders"] - age_cmp["dwd_orders"]).abs().max())
    if not age_sets:
        reasons.append(f"年龄组集合与 ADS 不一致（ADS {len(age)} 组 / DWD {len(dwd_age)} 组）")
    if not np.isfinite(age_diff) or age_diff > tol_f:
        reasons.append(f"年龄 GMV 与 ADS 最大差 {age_diff:.2f} 元 > 容差 {_fmt_plain(TOLERANCE)} 元")
    if age_ord_diff != 0:
        reasons.append(f"年龄订单数与 ADS 不一致（最大差 {age_ord_diff} 单）")

    ok = not reasons
    metrics = {
        "rows": rows, "orders": dwd_orders, "total": dwd_total,
        "orders_match": orders_match, "per_day_max": per_day_max,
        "cat_diff": cat_diff, "age_diff": age_diff, "age_ord_diff": age_ord_diff,
    }
    if ok:
        detail = (
            f"{rows:,} 行 / {dwd_orders:,} 单 / {dwd_total:,.2f} 元；按日订单数 {orders_match}/{per_day_len} 一致、"
            f"按日金额最大差 {per_day_max:.2e} 元；品类 {len(cat)} 类与年龄 {len(age)} 组全量重算与 ADS 一致"
            f"（最大差 {max(cat_diff, age_diff):.2f} 元、年龄订单差 {age_ord_diff} 单）"
        )
    else:
        detail = "对账未通过（已降级为 ADS 全量 90 天结构）：" + "；".join(reasons)
    return {"ok": ok, "available": True, "detail": detail, "reasons": reasons, "metrics": metrics}


# ---------------------------------------------------------------------------
# 快照读取 + 校验（带 Streamlit 缓存；fetch_snapshot 为纯函数便于测试）
# ---------------------------------------------------------------------------
def fetch_snapshot(host: str, port: int, user: str, password: str,
                   offline_db: str, realtime_db: str) -> dict:
    """读取 MySQL 快照并完成核心/增强校验；不依赖 Streamlit 运行时。"""
    started = time.perf_counter()
    fetched_at = _now_cst()
    errors: list[str] = []
    engine = build_engine(host, port, user, password, offline_db)
    try:
        offline_raw = pd.read_sql(
            text(f"SELECT order_date, order_cnt, uv, gmv FROM `{offline_db}`.`daily_gmv` ORDER BY order_date"),
            engine,
        )
        ads_raw = pd.read_sql(
            text(f"SELECT dt, gmv FROM `{realtime_db}`.`ads_daily_gmv` ORDER BY dt"),
            engine,
        )
        cat_raw = pd.read_sql(
            text(f"SELECT category, gmv, ratio_pct FROM `{offline_db}`.`category_rank`"),
            engine,
        )
        age_raw = pd.read_sql(
            text(f"SELECT age_group, gmv, order_cnt FROM `{offline_db}`.`age_dist`"),
            engine,
        )

        # ---- 可选：事件时间窗口 DWS（列名兼容 dt / window_start） ----
        window_raw = None
        window_reason = ""
        try:
            wcols = _table_columns(engine, f"`{realtime_db}`.`dws_daily_gmv_window`")
            if "gmv" not in wcols:
                window_reason = "窗口表缺少 gmv 列"
            elif "dt" in wcols:
                window_raw = _read_optional(
                    engine, f"SELECT dt, gmv FROM `{realtime_db}`.`dws_daily_gmv_window` ORDER BY dt",
                    "实时窗口 DWS", errors)
            elif "window_start" in wcols:
                window_raw = _read_optional(
                    engine,
                    f"SELECT CAST(window_start AS DATE) AS dt, gmv FROM `{realtime_db}`.`dws_daily_gmv_window` ORDER BY dt",
                    "实时窗口 DWS", errors)
            else:
                window_reason = "窗口表无可用日期列（dt / window_start）"
        except Exception as exc:
            window_reason = f"窗口表不可用（{_short_exc(exc)}）"

        # ---- 可选：DWD 明细 + 维表（用于区间结构重算） ----
        dwd_raw = None
        dwd_reason = ""
        products_raw = None
        users_raw = None
        try:
            dcols = _table_columns(engine, f"`{realtime_db}`.`dwd_order_detail`")
            need = {"order_id", "order_date", "amount"}
            missing = sorted(need - set(dcols))
            if missing:
                dwd_reason = f"DWD 明细缺少字段：{', '.join(missing)}"
            else:
                select_cols = ["order_id", "order_date", "amount"]
                for col in ("user_id", "product_id", "category", "age_group"):
                    if col in dcols:
                        select_cols.append(col)
                select_sql = ", ".join(f"`{c}`" for c in select_cols)
                dwd_raw = _read_optional(
                    engine,
                    f"SELECT {select_sql} FROM `{realtime_db}`.`dwd_order_detail`",
                    "DWD 明细", errors)
                if dwd_raw is not None and len(dwd_raw) == 0:
                    dwd_reason = "DWD 明细表为空"
                    dwd_raw = None
        except Exception as exc:
            dwd_reason = f"DWD 明细不可用（{_short_exc(exc)}）"

        if dwd_raw is not None:
            products_raw = _read_optional(
                engine, f"SELECT product_id, category FROM `{realtime_db}`.`ods_products`", "商品维表", errors)
            users_raw = _read_optional(
                engine, f"SELECT user_id, age FROM `{realtime_db}`.`ods_users`", "用户维表", errors)
    finally:
        engine.dispose()

    # ---- 规范化（核心表） ----
    offline = _normalize_offline(offline_raw)
    ads = _normalize_realtime(ads_raw, "dt")
    cat = _normalize_category(cat_raw)
    age = _normalize_age(age_raw)

    # ---- 核心校验 ----
    off_res = _check_offline(offline)
    ads_res = _check_realtime_ads(offline, ads)
    struct_res = _check_structure_ads(cat, age, offline)
    checks: list[dict] = [
        {"key": "offline", "name": "离线 ADS 日表", "required": True,
         "state": "pass" if off_res["ok"] else "fail", "detail": off_res["detail"]},
        {"key": "ads", "name": "实时 ADS 逐日对账", "required": True,
         "state": "pass" if ads_res["ok"] else "fail", "detail": ads_res["detail"]},
        {"key": "structure_ads", "name": "ADS 结构表自洽", "required": True,
         "state": "pass" if struct_res["ok"] else "fail", "detail": struct_res["detail"]},
    ]

    # ---- 构建核心日表（离线 + 实时 ADS） ----
    daily = (
        offline[["date", "order_cnt", "uv", "gmv", "gmv_dec"]]
        .rename(columns={"gmv": "offline_gmv", "gmv_dec": "offline_gmv_dec"})
        .merge(
            ads[["date", "gmv", "gmv_dec"]].rename(columns={"gmv": "ads_gmv", "gmv_dec": "ads_gmv_dec"}),
            on="date", how="inner",
        )
        .sort_values("date").reset_index(drop=True)
    )

    # ---- 增强校验 A：实时窗口 DWS ----
    window = None
    if window_raw is not None:
        window = _normalize_window(window_raw)
    win_res = _check_window(window, offline, ads, window_reason)
    window_ok = bool(win_res["ok"]) and bool(off_res["ok"]) and bool(ads_res["ok"])
    if window_ok and window is not None:
        daily = daily.merge(
            window[["date", "gmv", "gmv_dec"]].rename(columns={"gmv": "window_gmv", "gmv_dec": "window_gmv_dec"}),
            on="date", how="left",
        )
    checks.append({
        "key": "window", "name": "实时窗口 DWS 逐日对账", "required": False,
        "state": "pass" if window_ok else "degraded",
        "detail": win_res["detail"],
    })

    # ---- 增强校验 B：DWD 明细 ↔ ADS / 结构 ----
    dwd = None
    if dwd_raw is not None:
        dwd = _prepare_dwd(dwd_raw, products_raw, users_raw)
    dwd_res = _check_dwd(dwd, offline, cat, age, dwd_reason)
    dwd_ok = bool(dwd_res["ok"]) and bool(off_res["ok"]) and bool(struct_res["ok"])
    dwd_slim = None
    if dwd_ok and dwd is not None:
        dwd_slim = dwd[["order_id", "order_date", "amount", "category", "age_group"]].copy()
    checks.append({
        "key": "dwd", "name": "DWD 明细 ↔ ADS / 结构", "required": False,
        "state": "pass" if dwd_ok else "degraded",
        "detail": dwd_res["detail"],
    })

    core_passed = all(c["state"] == "pass" for c in checks if c["required"])
    all_passed = all(c["state"] == "pass" for c in checks)
    pass_count = sum(1 for c in checks if c["state"] == "pass")

    summary = {
        "offline_total": off_res["total"],
        "offline_orders": off_res["orders"],
        "offline_rows": off_res["rows"],
        "ads_total": ads_res["total"],
        "ads_stats": ads_res["stats"],
        "window_total": win_res.get("total"),
        "window_stats_off": win_res.get("stats_off"),
        "window_stats_ads": win_res.get("stats_ads"),
        "dwd_metrics": dwd_res.get("metrics", {}),
        "core_passed": core_passed,
        "all_passed": all_passed,
        "pass_count": pass_count,
        "check_count": len(checks),
        "window_ok": window_ok,
        "dwd_ok": dwd_ok,
    }
    return {
        "fetched_at": fetched_at,
        "elapsed_ms": int(round((time.perf_counter() - started) * 1000)),
        "host": host, "port": port, "offline_db": offline_db, "realtime_db": realtime_db,
        "daily": daily,
        "cat_ads": cat,
        "age_ads": age,
        "dwd": dwd_slim,
        "checks": checks,
        "core_passed": core_passed,
        "all_passed": all_passed,
        "window_ok": window_ok,
        "dwd_ok": dwd_ok,
        "summary": summary,
        "data_min": off_res["start"],
        "data_max": off_res["end"],
        "errors": errors,
    }


@st.cache_data(ttl=CACHE_TTL_SECONDS, show_spinner=False)
def load_snapshot(host: str, port: int, user: str, password: str,
                  offline_db: str, realtime_db: str) -> dict:
    """带缓存的快照读取（缓存 TTL 60s；刷新按钮会清缓存重查）。"""
    return fetch_snapshot(host, port, user, password, offline_db, realtime_db)


# ---------------------------------------------------------------------------
# 日期筛选 / KPI / 结构计算（纯函数，便于 AppTest 与单测）
# ---------------------------------------------------------------------------
def resolve_date_range(preset: str, custom_value, available_dates: list[date]) -> tuple[date, date]:
    """根据快捷选项 / 自定义日期，返回落在数据范围内的 (start, end)。"""
    dates = sorted(available_dates)
    if not dates:
        raise ValueError("没有可用日期")
    if preset == PRESET_ALL:
        return dates[0], dates[-1]
    if preset == PRESET_30:
        return dates[max(0, len(dates) - 30)], dates[-1]
    if preset == PRESET_14:
        return dates[max(0, len(dates) - 14)], dates[-1]
    # 自定义
    if isinstance(custom_value, (tuple, list)):
        picked = list(custom_value)
        if len(picked) >= 2:
            start, end = picked[0], picked[1]
        elif len(picked) == 1:
            start = end = picked[0]
        else:
            start, end = dates[0], dates[-1]
    elif custom_value is None:
        start, end = dates[0], dates[-1]
    else:
        start = end = custom_value
    if start > end:
        start, end = end, start
    start = max(start, dates[0])
    end = min(end, dates[-1])
    if start > end:
        start, end = dates[0], dates[-1]
    return start, end


def compute_kpis(sub: pd.DataFrame, rt_col: str, rt_dec_col: str) -> dict:
    """计算当前筛选区间内的 KPI（离线/实时来自 ADS；日差 = 实时 − 离线）。"""
    days = len(sub)
    offline_total_dec, _ = _sum_dec(sub["offline_gmv_dec"])
    realtime_total_dec, _ = _sum_dec(sub[rt_dec_col])
    diff_dec = realtime_total_dec - offline_total_dec
    diff = float(diff_dec)
    abs_diff = (sub[rt_col].to_numpy(dtype=float) - sub["offline_gmv"].to_numpy(dtype=float))
    abs_diff = np.abs(abs_diff)
    if days:
        max_idx = int(np.argmax(abs_diff))
        max_abs = float(abs_diff[max_idx])
        max_date = pd.Timestamp(sub["date"].iloc[max_idx])
        mismatch_days = int((abs_diff > float(TOLERANCE)).sum())
        zero_days = int((abs_diff == 0.0).sum())
        abs_diff_sum = float(abs_diff.sum())
        orders = int(sub["order_cnt"].sum())
        uv_mean = float(sub["uv"].mean())
        avg_daily = float(offline_total_dec) / days
        avg_order_value = float(offline_total_dec) / orders if orders else 0.0
        peak_i = int(np.argmax(sub["offline_gmv"].to_numpy(dtype=float)))
        peak_date = pd.Timestamp(sub["date"].iloc[peak_i])
        peak_gmv = float(sub["offline_gmv"].iloc[peak_i])
    else:
        max_abs = float("nan")
        max_date = None
        mismatch_days = zero_days = 0
        abs_diff_sum = 0.0
        orders = 0
        uv_mean = avg_daily = avg_order_value = 0.0
        peak_date = None
        peak_gmv = float("nan")
    return {
        "days": days,
        "offline_total": offline_total_dec,
        "realtime_total": realtime_total_dec,
        "diff": diff,
        "diff_dec": diff_dec,
        "max_abs_diff": max_abs,
        "max_date": max_date,
        "mismatch_days": mismatch_days,
        "zero_days": zero_days,
        "abs_diff_sum": abs_diff_sum,
        "orders": orders,
        "uv_mean": uv_mean,
        "avg_daily": avg_daily,
        "avg_order_value": avg_order_value,
        "peak_date": peak_date,
        "peak_gmv": peak_gmv,
    }


def compute_structure(snapshot: dict, scope: str, start_date: date, end_date: date,
                      sub_days: int, sub_orders: int, sub_gmv: float,
                      full_orders: int, full_gmv: float) -> dict:
    """计算品类/年龄结构。

    scope = SCOPE_RANGE：用 rt_dw.dwd_order_detail 按日期区间重算（需 DWD 校验通过）；
    scope = SCOPE_ADS：直接用 dw_ads.category_rank / age_dist 的 90 天全量结果。
    """
    cat_ads = snapshot["cat_ads"]
    age_ads = snapshot["age_ads"]

    if scope == SCOPE_RANGE and snapshot.get("dwd") is not None:
        dwd = snapshot["dwd"]
        mask = (dwd["order_date"] >= pd.Timestamp(start_date)) & (dwd["order_date"] <= pd.Timestamp(end_date))
        sel = dwd.loc[mask]
        cat = (sel.groupby("category", as_index=False)["amount"].sum()
               .rename(columns={"amount": "gmv"}))
        age = (sel.groupby("age_group", as_index=False)
               .agg(gmv=("amount", "sum"), orders=("order_id", "nunique")))
        cat = cat.loc[cat["gmv"] > 0] if len(cat) else cat
        cat = cat.sort_values("gmv", ascending=False).reset_index(drop=True)
        age = age.reindex(columns=["age_group", "gmv", "orders"])
        age["age_group"] = age["age_group"].astype(object)
        full_age = pd.DataFrame({"age_group": AGE_ORDER})
        age = full_age.merge(age, on="age_group", how="left").fillna({"gmv": 0.0, "orders": 0})
        age["orders"] = age["orders"].astype(int)
        total_gmv = float(cat["gmv"].sum()) if len(cat) else 0.0
        total_orders = int(age["orders"].sum()) if len(age) else 0
        days = sub_days
        expected_orders, expected_gmv = sub_orders, sub_gmv
        label = f"当前日期区间（{start_date:%Y-%m-%d} ~ {end_date:%Y-%m-%d}，{sub_days} 天）"
        scope_note = "由 rt_dw.dwd_order_detail 按日重算（优先用 DWD 自带 category / age_group，缺失回退维表）"
        default_note = "区间内重算"
        consistent = abs(total_gmv - expected_gmv) <= float(TOLERANCE) and total_orders == expected_orders
    else:
        cat = cat_ads.copy()
        cat["gmv"] = pd.to_numeric(cat["gmv"], errors="coerce")
        cat["ratio_pct"] = pd.to_numeric(cat["ratio_pct"], errors="coerce")
        cat = cat.sort_values("gmv", ascending=False).reset_index(drop=True)
        age = age_ads.copy()
        age["gmv"] = pd.to_numeric(age["gmv"], errors="coerce")
        age["orders"] = pd.to_numeric(age["order_cnt"], errors="coerce").fillna(0).astype(int)
        full_age = pd.DataFrame({"age_group": AGE_ORDER})
        age = full_age.merge(age[["age_group", "gmv", "orders"]], on="age_group", how="left").fillna({"gmv": 0.0, "orders": 0})
        age["orders"] = age["orders"].astype(int)
        total_gmv = float(cat["gmv"].sum()) if len(cat) else 0.0
        total_orders = int(age["orders"].sum()) if len(age) else 0
        days = 90
        expected_orders, expected_gmv = full_orders, full_gmv
        label = "ADS 全量 90 天（不随日期筛选变化）"
        scope_note = "直接读取 dw_ads.category_rank / dw_ads.age_dist（90 天汇总，无日期维度）"
        default_note = "ADS 全量"
        consistent = abs(total_gmv - expected_gmv) <= float(TOLERANCE) and total_orders == expected_orders

    cat["ratio"] = cat["gmv"] / total_gmv * 100 if total_gmv > 0 else 0.0
    age["share"] = age["gmv"] / total_gmv * 100 if total_gmv > 0 else 0.0
    return {
        "cat": cat,
        "age": age,
        "total_gmv": total_gmv,
        "total_orders": total_orders,
        "days": days,
        "label": label,
        "scope_note": scope_note,
        "default_note": default_note,
        "consistent": consistent,
        "scope": scope,
    }


# ---------------------------------------------------------------------------
# Plotly 图表
# ---------------------------------------------------------------------------
def _base_figure(height: int) -> go.Figure:
    fig = go.Figure()
    fig.update_layout(
        height=height,
        margin=dict(l=10, r=18, t=28, b=12),
        paper_bgcolor=CARD_BG,
        plot_bgcolor=CARD_BG,
        font=dict(family=PLOT_FONT, size=12.5, color="#4A6262"),
        hoverlabel=dict(bgcolor="white", bordercolor=LINE, font=dict(family=PLOT_FONT, size=12)),
        legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="left", x=0,
                    font=dict(size=11.5), bgcolor="rgba(0,0,0,0)"),
        hovermode="x unified",
    )
    fig.update_xaxes(
        showgrid=False, showline=True, linecolor="#DCE8E8", linewidth=1,
        tickfont=dict(size=11, color=MUTED), tickformat="%m-%d", automargin=True,
        showspikes=True, spikemode="across", spikethickness=1, spikedash="dot", spikecolor="#B9D0D0",
    )
    fig.update_yaxes(
        showgrid=True, gridcolor="#EEF4F4", zeroline=False, linecolor="#DCE8E8",
        tickfont=dict(size=11, color=MUTED), title_font=dict(size=11.5, color=MUTED),
        automargin=True,
    )
    return fig


def build_trend_chart(sub: pd.DataFrame, rt_short: str, rt_table: str,
                      offline_db: str = OFFLINE_DB_DEFAULT) -> go.Figure:
    """面板 1：日 GMV 双线趋势（离线 vs 当前实时口径）。"""
    fig = _base_figure(365)
    y_off = sub["offline_gmv"].to_numpy(dtype=float) / 1e4
    y_rt = sub["realtime_gmv"].to_numpy(dtype=float) / 1e4
    custom = np.stack([
        sub["offline_gmv"].to_numpy(dtype=float),
        sub["realtime_gmv"].to_numpy(dtype=float),
        sub["diff"].to_numpy(dtype=float),
        sub["order_cnt"].to_numpy(dtype=float),
        sub["uv"].to_numpy(dtype=float),
    ], axis=-1)
    fig.add_trace(go.Scatter(
        x=sub["date"], y=y_off,
        name=f"离线 ADS · {offline_db}.daily_gmv",
        mode="lines",
        line=dict(color=TEAL, width=2.6),
        fill="tozeroy", fillcolor="rgba(60,140,140,0.08)",
        customdata=custom,
        hovertemplate=(
            "<b>%{x|%Y-%m-%d}</b><br>"
            "离线 GMV：%{customdata[0]:,.2f} 元<br>"
            "实时 GMV：%{customdata[1]:,.2f} 元<br>"
            "日差（实时 − 离线）：%{customdata[2]:+.2e} 元<br>"
            "订单数：%{customdata[3]:,.0f} 单 ｜ UV：%{customdata[4]:,.0f}<extra></extra>"
        ),
    ))
    fig.add_trace(go.Scatter(
        x=sub["date"], y=y_rt,
        name=f"实时 {rt_short} · {rt_table}",
        mode="lines+markers" if len(sub) <= 31 else "lines",
        line=dict(color=ORANGE, width=2.1, dash="dash"),
        marker=dict(size=4.5, color=ORANGE),
        hoverinfo="skip",
    ))
    vmin = float(min(y_off.min(), y_rt.min()))
    vmax = float(max(y_off.max(), y_rt.max()))
    if vmax - vmin < 1e-9:
        pad = max(abs(vmax) * 0.02, 1.0)
        y_range = [vmin - pad, vmax + pad]
    else:
        y_range = [vmin - (vmax - vmin) * 0.10, vmax + (vmax - vmin) * 0.17]
    fig.update_yaxes(title_text="GMV（万元）", range=y_range, tickformat=",.0f", automargin=True)
    fig.update_xaxes(nticks=8, automargin=True)
    return fig


def build_diff_chart(sub: pd.DataFrame) -> go.Figure:
    """面板 2：逐日差异（实时 − 离线），单位 1e-8 元。"""
    fig = _base_figure(330)
    diff_units = sub["diff"].to_numpy(dtype=float) * 1e8
    pos = np.where(diff_units >= 0, diff_units, 0.0)
    neg = np.where(diff_units < 0, diff_units, 0.0)
    custom = np.stack([sub["diff"].to_numpy(dtype=float)], axis=-1)
    width_ms = 0.66 * 24 * 3600 * 1000
    fig.add_trace(go.Bar(
        x=sub["date"], y=pos, name="实时 ≥ 离线", width=width_ms,
        marker=dict(color=TEAL, line=dict(width=0)),
        customdata=custom,
        hovertemplate="<b>%{x|%Y-%m-%d}</b><br>日差（实时 − 离线）：%{customdata[0]:+.3e} 元<extra></extra>",
    ))
    fig.add_trace(go.Bar(
        x=sub["date"], y=neg, name="实时 < 离线", width=width_ms,
        marker=dict(color=ORANGE, line=dict(width=0)),
        customdata=custom,
        hovertemplate="<b>%{x|%Y-%m-%d}</b><br>日差（实时 − 离线）：%{customdata[0]:+.3e} 元<extra></extra>",
    ))
    ampl = max(float(np.abs(diff_units).max()), 1.0)
    fig.update_layout(barmode="overlay", bargap=0.25)
    fig.add_hline(y=0, line_color="#8A9A9A", line_width=1)
    fig.update_yaxes(title_text="日差（1e-8 元）", range=[-ampl * 1.42, ampl * 1.42], tickformat=",.0f", automargin=True)
    fig.update_xaxes(nticks=8, automargin=True)
    fig.update_layout(hovermode="closest")
    return fig


def build_category_chart(cat: pd.DataFrame, default_note: str = "") -> go.Figure:
    """面板 3：品类 GMV 排行（横向条形，标签含 GMV 与占比）。"""
    fig = _base_figure(330)
    plot = cat.sort_values("gmv", ascending=True).reset_index(drop=True)
    palette_by_rank = ["#2F7F7F", "#3C8C8C", "#559C9C", "#73B0B0", "#93C4C4", "#B7D8D8", "#D2E6E6"]
    rank_map = {name: rank for rank, name in enumerate(cat.sort_values("gmv", ascending=False)["category"].tolist())}
    colors = [palette_by_rank[min(rank_map.get(name, 6), len(palette_by_rank) - 1)] for name in plot["category"]]
    text = [f"{g / 1e8:.2f} 亿 · {r:.2f}%" for g, r in zip(plot["gmv"], plot["ratio"])]
    custom = np.stack([plot["gmv"].to_numpy(dtype=float), plot["ratio"].to_numpy(dtype=float)], axis=-1)
    fig.add_trace(go.Bar(
        x=plot["gmv"] / 1e8, y=plot["category"], orientation="h",
        marker=dict(color=colors, line=dict(width=0)),
        width=0.62,
        text=text, textposition="outside", cliponaxis=False,
        textfont=dict(size=11.5, color="#3F5A5A"),
        customdata=custom,
        hovertemplate="<b>%{y}</b><br>GMV：%{customdata[0]:,.2f} 元（%{x:.4f} 亿元）<br>占比：%{customdata[1]:.2f}%<extra></extra>",
        showlegend=False,
    ))
    xmax = float((plot["gmv"] / 1e8).max()) if len(plot) else 1.0
    fig.update_xaxes(showgrid=True, gridcolor="#EEF4F4", showline=False, tickformat=".2f", title_text="GMV（亿元）", nticks=5, automargin=True)
    fig.update_yaxes(showgrid=False, showline=False, tickfont=dict(size=12, color="#3F5A5A"), automargin=True)
    fig.update_xaxes(range=[0, xmax * 1.34 if xmax > 0 else 1.0])
    fig.update_layout(hovermode="closest", margin=dict(l=8, r=42, t=10, b=12))
    return fig


def build_age_chart(age: pd.DataFrame, total_gmv: float, total_orders: int, days: int) -> go.Figure:
    """面板 4：年龄结构环形图（中心显示合计，悬停含订单数）。"""
    fig = _base_figure(330)
    colors = ["#2F7F7F", "#4E9B9B", "#86B6B6", "#C2DADA"]
    custom = np.stack([age["orders"].to_numpy(dtype=float)], axis=-1)
    fig.add_trace(go.Pie(
        labels=age["age_group"], values=age["gmv"], hole=0.62, sort=False, direction="clockwise", rotation=90,
        marker=dict(colors=colors[:len(age)], line=dict(color="white", width=2)),
        textinfo="label+percent", textposition="outside", textfont=dict(size=12, color="#3F5A5A"),
        customdata=custom,
        hovertemplate="<b>%{label}</b><br>GMV：%{value:,.2f} 元<br>占比：%{percent}<br>订单数：%{customdata[0]:,.0f} 单<extra></extra>",
        showlegend=False,
    ))
    fig.update_layout(
        height=330,
        margin=dict(l=48, r=48, t=14, b=14),
        hovermode="closest",
        annotations=[
            dict(text=f"<b>{total_gmv / 1e8:.4f} 亿元</b>", x=0.5, y=0.55, xref="paper", yref="paper",
                 showarrow=False, font=dict(size=18, color=DARK, family=PLOT_FONT)),
            dict(text=f"{days} 天 · {total_orders:,} 单", x=0.5, y=0.43, xref="paper", yref="paper",
                 showarrow=False, font=dict(size=11.5, color=MUTED, family=PLOT_FONT)),
        ],
    )
    return fig


# ===========================================================================
# 样式（延续 docs/rt_dashboard.png 的青绿色系）
# ===========================================================================
CSS = """
<style>
:root {
  --teal: #3C8C8C; --dark: #1F4E4E; --orange: #D98C4A; --muted: #6E8585;
  --line: #E1EDED; --page: #F4F8F8; --card: #FFFFFF;
}
html, body, [data-testid="stAppViewContainer"] {
  font-family: "Microsoft YaHei", "PingFang SC", "Noto Sans CJK SC", "Segoe UI", sans-serif;
}
[data-testid="stAppViewContainer"] { background: #F4F8F8; }
[data-testid="stHeader"], [data-testid="stToolbar"], #MainMenu, footer { display: none !important; }
.block-container, [data-testid="stMainBlockContainer"] {
  padding: 1.15rem 2.0rem 1.6rem 2.0rem; max-width: 1540px;
}
.stMain [data-testid="stVerticalBlock"], [data-testid="stMain"] [data-testid="stVerticalBlock"] { gap: 0.55rem; }
[data-testid="stSidebar"] { background: #FFFFFF; border-right: 1px solid #E1EDED; }
[data-testid="stSidebar"] > div:first-child { padding: 1.0rem 1.05rem 1.2rem 1.05rem; }
[data-testid="stSidebar"] [data-testid="stWidgetLabel"] p { font-weight: 600; color: #2E5E5E; font-size: 13px; }
[data-testid="stSidebar"] [data-testid="stCaptionContainer"] { color: #7A8E8E; font-size: 11.5px; line-height: 1.55; }
[data-testid="stSidebar"] [data-testid="stVerticalBlock"] { gap: 0.42rem; }
[data-testid="stSidebar"] [data-testid="stRadio"] > div { gap: 0.2rem; }
[data-testid="stSidebar"] button { border-radius: 9px; font-weight: 700; }
[data-testid="stSidebar"] [data-testid="stBaseButton-primary"] { background: #3C8C8C; border-color: #3C8C8C; }

/* 标题区 */
.page-head { display: flex; align-items: flex-start; justify-content: space-between; gap: 18px; margin: 2px 0 8px 0; }
.page-eyebrow { font-size: 10.5px; letter-spacing: 1.8px; color: #7A9A9A; font-weight: 700; }
.page-title { font-size: 30px; font-weight: 800; color: #1F4E4E; margin-top: 5px; letter-spacing: .4px; line-height: 1.22; }
.page-sub { font-size: 12.5px; color: #6E8585; margin-top: 7px; line-height: 1.55; }
.page-badges { display: flex; flex-direction: column; align-items: flex-end; gap: 8px; padding-top: 8px; flex-shrink: 0; }
.badge { display: inline-block; padding: 5px 12px; border-radius: 999px; font-size: 11.5px; font-weight: 700; white-space: nowrap; letter-spacing: .3px; }
.badge-snapshot { background: #FFF8EC; color: #7A5B2E; border: 1px solid #F1DDBC; }
.badge-pass { background: #3C8C8C; color: #FFFFFF; border: 1px solid #3C8C8C; }
.badge-warn { background: #FFF8EC; color: #8A5B1E; border: 1px solid #EBCF9E; }
.badge-fail { background: #FDF1EF; color: #A53D33; border: 1px solid #F3C9C2; }
.snapshot-banner { background: #FFF8EC; border: 1px solid #F1DDBC; border-left: 4px solid #D98C4A; color: #7A5B2E; padding: 9px 14px; border-radius: 10px; font-size: 12.2px; line-height: 1.65; margin: 2px 0 4px 0; }
.snapshot-tag { display: inline-block; background: #F3E3C8; color: #7A5B2E; font-size: 10.5px; font-weight: 700; padding: 1px 7px; border-radius: 5px; margin-right: 6px; letter-spacing: .5px; }

/* KPI 卡片 */
.kpi-card { position: relative; background: #FFFFFF; border: 1px solid #E3EFEF; border-radius: 14px; padding: 14px 16px 13px 20px; min-height: 116px; box-shadow: 0 1px 3px rgba(31,78,78,.045); box-sizing: border-box; overflow: hidden; }
.kpi-card::before { content: ""; position: absolute; left: 0; top: 14px; bottom: 14px; width: 4px; border-radius: 4px; background: var(--accent, #3C8C8C); }
.kpi-label { font-size: 12.5px; color: #637C7C; font-weight: 600; letter-spacing: .2px; line-height: 1.4; }
.kpi-value { font-size: 26px; font-weight: 800; color: #1F4E4E; line-height: 1.28; margin-top: 5px; font-variant-numeric: tabular-nums; white-space: nowrap; letter-spacing: .2px; }
.kpi-value .unit { font-size: 13px; font-weight: 600; color: #547070; margin-left: 5px; letter-spacing: 0; }
.kpi-sub { font-size: 11.5px; color: #80938F; margin-top: 7px; line-height: 1.5; word-break: break-word; }

/* 小节标题 */
.section-head { display: flex; align-items: center; gap: 10px; margin: 16px 0 4px 0; padding-top: 2px; }
.section-no { background: #E8F3F2; color: #2F7F7F; font-weight: 800; font-size: 11.5px; padding: 2px 9px; border-radius: 999px; letter-spacing: .5px; }
.section-title { font-size: 18px; font-weight: 800; color: #1F4E4E; letter-spacing: .3px; white-space: nowrap; }
.section-line { flex: 1; height: 1px; background: linear-gradient(90deg, #D8E8E8, rgba(216,232,232,0)); margin-left: 4px; }
.section-right { font-size: 11.5px; color: #7A8E8E; white-space: nowrap; padding-left: 6px; }
.chart-note { font-size: 12px; color: #6E8585; line-height: 1.6; margin: 4px 0 0 0; }
.chart-note b { color: #2E5E5E; font-weight: 700; }
.chart-foot { font-size: 11.3px; color: #8A9B9B; line-height: 1.55; margin: 4px 0 0 2px; }
.warn-text { color: #B5651D; font-weight: 700; }

/* Plotly 卡片容器 */
.stPlotlyChart, [data-testid="stPlotlyChart"] {
  background: #FFFFFF; border: 1px solid #E3EFEF; border-radius: 14px;
  padding: 5px 8px 2px 8px; box-shadow: 0 1px 3px rgba(31,78,78,.045);
  overflow: hidden; box-sizing: border-box;
}

/* 对账摘要卡 */
.panel-card { background: #FFFFFF; border: 1px solid #E3EFEF; border-radius: 14px; padding: 14px 16px 12px 16px; box-shadow: 0 1px 3px rgba(31,78,78,.045); box-sizing: border-box; }
.summary-card { min-height: 344px; display: flex; flex-direction: column; }
.sum-head { display: flex; justify-content: space-between; align-items: center; margin-bottom: 6px; }
.sum-title { font-size: 13.5px; font-weight: 800; color: #1F4E4E; }
.sum-pass { background: #EDF7F3; color: #1E6B55; border: 1px solid #BFE3D6; padding: 1px 8px; border-radius: 999px; font-size: 10.5px; font-weight: 700; }
.sum-fail { background: #FDF1EF; color: #A53D33; border: 1px solid #F3C9C2; padding: 1px 8px; border-radius: 999px; font-size: 10.5px; font-weight: 700; }
.sum-row { display: flex; justify-content: space-between; align-items: baseline; margin-top: 8px; gap: 8px; }
.sum-label { font-size: 12px; color: #6E8585; }
.sum-val { font-size: 14.5px; font-weight: 700; color: #1F4E4E; font-variant-numeric: tabular-nums; text-align: right; white-space: nowrap; }
.sum-sub { font-size: 10.8px; color: #8FA0A0; margin-top: 1px; line-height: 1.45; }
.sum-foot { margin-top: auto; padding-top: 8px; border-top: 1px dashed #E3EFEF; font-size: 10.8px; color: #7A8E8E; line-height: 1.5; }

/* 数据健康 */
.health-banner { display: flex; gap: 12px; align-items: flex-start; padding: 11px 14px; border-radius: 12px; margin: 4px 0 6px 0; }
.health-ok { background: #EDF7F3; border: 1px solid #BFE3D6; color: #1E6B55; }
.health-warn { background: #FFF8EC; border: 1px solid #F1DDBC; color: #7A5B2E; }
.health-fail { background: #FDF1EF; border: 1px solid #F3C9C2; color: #A53D33; }
.health-icon { font-size: 16px; font-weight: 800; line-height: 1.4; }
.health-title { font-size: 13.5px; font-weight: 800; line-height: 1.5; }
.health-sub { font-size: 11.8px; line-height: 1.6; opacity: .92; margin-top: 1px; }
.check-list { background: #FFFFFF; border: 1px solid #E3EFEF; border-radius: 14px; padding: 2px 16px; box-shadow: 0 1px 3px rgba(31,78,78,.045); }
.check-row { display: grid; grid-template-columns: 62px 38px 1fr; align-items: start; gap: 10px; padding: 10px 0; border-bottom: 1px dashed #EDF3F3; }
.check-row:last-child { border-bottom: none; }
.check-badge { display: inline-block; font-size: 10.5px; font-weight: 800; padding: 2px 0; border-radius: 6px; text-align: center; margin-top: 1px; letter-spacing: .3px; }
.chk-pass { background: #EDF7F3; color: #1E6B55; border: 1px solid #BFE3D6; }
.chk-fail { background: #FDF1EF; color: #A53D33; border: 1px solid #F3C9C2; }
.chk-degraded { background: #FFF8EC; color: #8A5B1E; border: 1px solid #EBCF9E; }
.check-tag { font-size: 10.5px; color: #7A8E8E; background: #F2F7F7; border: 1px solid #E3EFEF; border-radius: 6px; padding: 2px 0; text-align: center; margin-top: 1px; }
.check-name { font-size: 13px; font-weight: 700; color: #2E5E5E; line-height: 1.45; }
.check-detail { font-size: 12px; color: #6E8585; line-height: 1.65; margin-top: 2px; word-break: break-word; }

/* 页脚 */
.footer { margin-top: 14px; padding-top: 10px; border-top: 1px solid #DCEAEA; color: #849898; font-size: 11.2px; line-height: 1.7; }
.footer b { color: #5F7777; }

/* 侧栏 */
.side-brand { display: flex; align-items: center; gap: 10px; margin: 0 0 8px 0; }
.side-logo { width: 36px; height: 36px; border-radius: 10px; background: linear-gradient(135deg, #2F7F7F, #5BA3A3); color: #fff; font-weight: 800; font-size: 13px; display: flex; align-items: center; justify-content: center; letter-spacing: .5px; flex-shrink: 0; }
.side-title { font-size: 15px; font-weight: 800; color: #1F4E4E; line-height: 1.3; }
.side-sub { font-size: 10.8px; color: #7A8E8E; margin-top: 1px; letter-spacing: .4px; }
.side-section { font-size: 10.5px; font-weight: 800; letter-spacing: 1.5px; color: #7A9A9A; margin: 8px 0 0 0; }
.range-chip { background: #EEF7F7; border: 1px solid #D6E9E9; color: #2F6B6B; font-size: 12px; font-weight: 700; padding: 6px 9px; border-radius: 9px; margin: 2px 0 6px 0; line-height: 1.45; }
.side-degrade { background: #FFF8EC; border: 1px solid #F1DDBC; color: #7A5B2E; font-size: 11.5px; line-height: 1.55; padding: 7px 9px; border-radius: 9px; margin: 4px 0 4px 0; }
.refresh-box { background: #F5F9F9; border: 1px solid #E3EFEF; border-radius: 9px; padding: 8px 10px; font-size: 11.2px; color: #6E8585; line-height: 1.65; margin: 5px 0 6px 0; }
.refresh-box b { color: #2E5E5E; }
.side-card { background: #F8FBFB; border: 1px solid #E3EFEF; border-radius: 11px; padding: 10px 11px; margin-top: 6px; }
.side-card-title { font-size: 11.5px; font-weight: 800; color: #2E5E5E; letter-spacing: .5px; margin-bottom: 5px; }
.side-kv { display: flex; justify-content: space-between; gap: 8px; font-size: 10.8px; line-height: 1.55; color: #6E8585; margin: 2px 0; }
.side-kv span { flex-shrink: 0; color: #8A9B9B; }
.side-kv b { font-weight: 600; color: #3F5A5A; text-align: right; word-break: normal; overflow-wrap: anywhere; }
.side-warn { margin-top: 6px; padding-top: 6px; border-top: 1px dashed #E3EFEF; font-size: 10.6px; line-height: 1.55; color: #8A6A3A; }
</style>
"""

SIDE_BRAND_HTML = (
    '<div class="side-brand"><div class="side-logo">SR</div>'
    '<div><div class="side-title">spark-retail-dw</div>'
    '<div class="side-sub">交互式 BI · 90 天快照</div></div></div>'
)


def inject_css() -> None:
    st.markdown(CSS, unsafe_allow_html=True)


def _clear_cache() -> None:
    st.cache_data.clear()


# ---------------------------------------------------------------------------
# UI 片段
# ---------------------------------------------------------------------------
def section_head(no: str, title: str, right: str = "") -> str:
    right_html = f'<span class="section-right">{html_lib.escape(right)}</span>' if right else ""
    return (
        f'<div class="section-head"><span class="section-no">{html_lib.escape(no)}</span>'
        f'<span class="section-title">{html_lib.escape(title)}</span>'
        f'<span class="section-line"></span>{right_html}</div>'
    )


def kpi_card(label: str, value: str, unit: str, sub: str, accent: str = TEAL) -> str:
    unit_html = f'<span class="unit">{html_lib.escape(unit)}</span>' if unit else ""
    return (
        f'<div class="kpi-card" style="--accent:{accent}">'
        f'<div class="kpi-label">{html_lib.escape(label)}</div>'
        f'<div class="kpi-value">{html_lib.escape(value)}{unit_html}</div>'
        f'<div class="kpi-sub">{html_lib.escape(sub)}</div></div>'
    )


def _health_badge(snapshot: dict) -> str:
    checks = snapshot["checks"]
    core = [c for c in checks if c["required"]]
    opt = [c for c in checks if not c["required"]]
    core_ok = all(c["state"] == "pass" for c in core)
    all_ok = all(c["state"] == "pass" for c in checks)
    opt_pass = sum(1 for c in opt if c["state"] == "pass")
    if all_ok:
        label = f"✓ 对账 PASS · {snapshot['summary']['pass_count']}/{snapshot['summary']['check_count']}"
        return f'<span class="badge badge-pass">{label}</span>'
    if core_ok:
        return f'<span class="badge badge-warn">核心对账 PASS · 增强口径 {opt_pass}/{len(opt)}</span>'
    return '<span class="badge badge-fail">✗ 对账 FAIL</span>'


def render_header(snapshot: dict) -> None:
    dmin, dmax = snapshot["data_min"], snapshot["data_max"]
    data_range = f"{dmin:%Y-%m-%d} ~ {dmax:%Y-%m-%d}" if dmin is not None and dmax is not None else "—"
    days = snapshot["summary"]["offline_rows"]
    st.markdown(
        f'<div class="page-head"><div class="page-head-left">'
        f'<div class="page-eyebrow">SPARK-RETAIL-DW · INTERACTIVE BI</div>'
        f'<div class="page-title">实时 vs 离线 · 交互式经营看板</div>'
        f'<div class="page-sub">离线 Spark ADS（{html_lib.escape(snapshot["offline_db"])}） × 实时 Flink ADS / DWS（{html_lib.escape(snapshot["realtime_db"])}）'
        f'　｜　GMV 口径：仅 paid 订单，四舍五入 2 位　｜　数据窗口 {data_range}（{days} 天）</div>'
        f'</div><div class="page-badges"><span class="badge badge-snapshot">● 快照 · 非实时生产</span>{_health_badge(snapshot)}</div></div>',
        unsafe_allow_html=True,
    )


def render_snapshot_banner(snapshot: dict) -> None:
    dmin, dmax = snapshot["data_min"], snapshot["data_max"]
    data_range = f"{dmin:%Y-%m-%d} ~ {dmax:%Y-%m-%d}" if dmin is not None and dmax is not None else "—"
    days = snapshot["summary"]["offline_rows"]
    st.markdown(
        f'<div class="snapshot-banner"><span class="snapshot-tag">快照说明</span>'
        f'当前展示 <b>{data_range}</b> 的 <b>{days} 天历史快照</b>（非实时生产数据）。页面只读 MySQL 中已落库的离线 ADS 与实时 ADS/DWS 结果，刷新只重新查询 MySQL；'
        f'主链路 Flink 作业状态（是否运行/是否在消费）不作为页面数据实时性的承诺。<b>最近刷新 {snapshot["fetched_at"]}（北京时间，查询耗时 {snapshot["elapsed_ms"] / 1000:.2f}s）</b>仅表示本次重新查询 MySQL 的时间，不代表有新数据写入。缓存 TTL {CACHE_TTL_SECONDS}s，可用左侧「刷新数据」立即重查。</div>',
        unsafe_allow_html=True,
    )


def render_load_error(message: str, settings: dict) -> None:
    st.markdown(
        f'<div class="page-head"><div class="page-head-left">'
        f'<div class="page-eyebrow">SPARK-RETAIL-DW · INTERACTIVE BI</div>'
        f'<div class="page-title">实时 vs 离线 · 交互式经营看板</div>'
        f'<div class="page-sub">离线 Spark ADS（{html_lib.escape(settings["offline_db"])}） × 实时 Flink ADS / DWS（{html_lib.escape(settings["realtime_db"])}）</div>'
        f'</div><div class="page-badges"><span class="badge badge-fail">✗ 数据源不可用</span></div></div>',
        unsafe_allow_html=True,
    )
    st.error(f"读取 MySQL 失败：{message}")
    st.markdown(
        f'<div class="chart-note">请确认 MySQL 容器、库表与账号可达：<b>{html_lib.escape(settings["host"])}:{settings["port"]}</b>，'
        f'库 <b>{html_lib.escape(settings["offline_db"])}</b> / <b>{html_lib.escape(settings["realtime_db"])}</b>；'
        f'可用环境变量 MYSQL_HOST / MYSQL_PORT / MYSQL_USER / MYSQL_PASSWORD / MYSQL_DB_OFFLINE / MYSQL_DB_REALTIME 覆盖。若 rt_dw 正在重建，请稍后重试。</div>',
        unsafe_allow_html=True,
    )
    if st.button("重试读取 MySQL", type="primary"):
        _clear_cache()
        st.rerun()


def render_fail_sidebar(snapshot: dict) -> None:
    with st.sidebar:
        st.markdown(SIDE_BRAND_HTML, unsafe_allow_html=True)
        st.button("刷新数据（重新查询 MySQL）", type="primary", on_click=_clear_cache, width="stretch")
        st.markdown(
            f'<div class="refresh-box">最近刷新：<b>{snapshot["fetched_at"]}</b>（北京时间）<br>查询耗时：{snapshot["elapsed_ms"] / 1000:.2f} s　｜　MySQL：{snapshot["host"]}:{snapshot["port"]}</div>',
            unsafe_allow_html=True,
        )
        st.markdown(
            '<div class="side-degrade">核心对账未通过：请查看主区域「数据健康与对账校验」；如 rt_dw 正在重建（ADS 为空/变化中），待写入完成后点击上方按钮刷新。</div>',
            unsafe_allow_html=True,
        )


def render_sidebar(snapshot: dict) -> dict:
    available_dates = sorted(snapshot["daily"]["date"].dt.date.tolist()) if len(snapshot["daily"]) else []
    with st.sidebar:
        st.markdown(SIDE_BRAND_HTML, unsafe_allow_html=True)
        st.markdown('<div class="side-section">筛选与口径</div>', unsafe_allow_html=True)

        preset = st.radio("日期范围", DATE_PRESETS, index=0, key="date_preset")
        custom_value = None
        if preset == PRESET_CUSTOM and available_dates:
            custom_value = st.date_input(
                "自定义日期区间",
                value=(available_dates[0], available_dates[-1]),
                min_value=available_dates[0],
                max_value=available_dates[-1],
                format="YYYY-MM-DD",
                key="custom_date_range",
            )
        if available_dates:
            start_date, end_date = resolve_date_range(preset, custom_value, available_dates)
            range_days = sum(1 for d in available_dates if start_date <= d <= end_date)
        else:
            start_date = end_date = date.today()
            range_days = 0
        st.markdown(
            f'<div class="range-chip">当前区间：{start_date:%Y-%m-%d} ~ {end_date:%Y-%m-%d}　·　{range_days} 天</div>',
            unsafe_allow_html=True,
        )

        # 实时口径（窗口 DWS 不可用/未通过时自动降级）
        if snapshot["window_ok"]:
            caliber_label = st.radio("实时口径", CALIBER_OPTIONS, index=0, key="realtime_caliber")
        else:
            caliber_label = CALIBER_ADS
            st.markdown(
                '<div class="side-degrade">窗口 DWS 口径不可用或未通过对账，已降级为连续聚合 ADS（详见「数据健康」）。</div>',
                unsafe_allow_html=True,
            )
        st.caption("连续聚合：历史快照批量计算 / 按日连续聚合（GROUP BY order_date）；窗口：读取 DWD event_time，95 天 watermark bootstrap + 0 元哨兵，1 天 TUMBLE；两者启动时均与离线 ADS 逐日对账。")

        # 结构口径（DWD 不可用/未通过时自动降级为 ADS 全量）
        if snapshot["dwd_ok"]:
            scope_label = st.radio("品类 / 年龄结构口径", SCOPE_OPTIONS, index=0, key="structure_scope")
        else:
            scope_label = SCOPE_ADS
            st.markdown(
                '<div class="side-degrade">区间结构重算不可用或未通过对账，已降级为 ADS 全量 90 天。</div>',
                unsafe_allow_html=True,
            )
        st.caption("当前区间：由 DWD 明细按日重算；ADS 全量：dw_ads 90 天汇总（不随日期筛选变化，已与 DWD 全量对账）。")

        st.button("刷新数据（重新查询 MySQL）", type="primary", on_click=_clear_cache, width="stretch")
        st.markdown(
            f'<div class="refresh-box">最近刷新：<b>{snapshot["fetched_at"]}</b>（北京时间）<br>查询耗时：{snapshot["elapsed_ms"] / 1000:.2f} s　｜　MySQL：{html_lib.escape(snapshot["host"])}:{snapshot["port"]}</div>',
            unsafe_allow_html=True,
        )
        st.markdown(
            f'<div class="side-card"><div class="side-card-title">数据快照</div>'
            f'<div class="side-kv"><span>离线 ADS</span><b>{html_lib.escape(snapshot["offline_db"])} · daily_gmv / category_rank / age_dist</b></div>'
            f'<div class="side-kv"><span>实时 ADS</span><b>{html_lib.escape(snapshot["realtime_db"])} · ads_daily_gmv</b></div>'
            f'<div class="side-kv"><span>增强口径</span><b>dws_daily_gmv_window · dwd_order_detail</b></div>'
            f'<div class="side-kv"><span>业务口径</span><b>仅 paid 订单 · GMV 四舍五入 2 位</b></div>'
            f'<div class="side-warn">非实时生产：展示 MySQL 已落库 90 天历史快照；刷新仅重查 MySQL；主链路作业状态不作为页面数据实时性的承诺。</div></div>',
            unsafe_allow_html=True,
        )
    return {
        "preset": preset,
        "start_date": start_date,
        "end_date": end_date,
        "range_days": range_days,
        "caliber_label": caliber_label,
        "scope_label": scope_label,
    }


def render_kpi_cards(kpis: dict, rt_short: str, tol_text: str) -> None:
    off_val, off_unit = _fmt_gmv_big(float(kpis["offline_total"]))
    rt_val, rt_unit = _fmt_gmv_big(float(kpis["realtime_total"]))
    diff_val, diff_unit = _fmt_yuan_parts(kpis["diff"])
    max_abs_val = "0.00" if kpis["max_abs_diff"] == 0 else f"{kpis['max_abs_diff']:.2e}"
    avg_val, avg_unit = _fmt_gmv_big(kpis["avg_daily"])
    max_date_text = f"{kpis['max_date']:%Y-%m-%d}" if kpis["max_date"] is not None else "—"
    row1 = [
        kpi_card("离线 GMV · 区间", off_val, off_unit,
                 f"{_fmt_money(kpis['offline_total'])} 元 · {kpis['days']} 天", TEAL),
        kpi_card("实时 GMV · 区间", rt_val, rt_unit,
                 f"{_fmt_money(kpis['realtime_total'])} 元 · {rt_short}", ORANGE),
        kpi_card("区间对账差（实时 − 离线）", diff_val, diff_unit,
                 f"精确差 {_fmt_signed_sci(kpis['diff'])} 元 · 容差 ≤ {tol_text} 元", TEAL),
        kpi_card("最大绝对日差", max_abs_val, "元",
                 f"峰值日 {max_date_text} · {kpis['mismatch_days']} 天超阈值（容差 {tol_text} 元）", TEAL),
    ]
    row2 = [
        kpi_card("订单数 · 区间", f"{kpis['orders']:,}", "单",
                 "仅 paid · 离线 ADS order_cnt 合计", TEAL),
        kpi_card("客单价 · 区间", f"{kpis['avg_order_value']:,.2f}", "元",
                 "区间 GMV ÷ 区间订单数（仅 paid）", TEAL),
        kpi_card("日均 GMV · 区间", avg_val, avg_unit,
                 f"区间 GMV ÷ {kpis['days']} 天 · 峰值 {kpis['peak_gmv'] / 1e4:,.1f} 万元" if kpis["peak_date"] is not None else f"区间 GMV ÷ {kpis['days']} 天", TEAL),
        kpi_card("日均 UV · 区间", f"{kpis['uv_mean']:,.1f}", "",
                 "离线 ADS 按日 UV 的日均（非区间去重）", TEAL),
    ]
    for cards in (row1, row2):
        cols = st.columns(len(cards), gap="medium")
        for col, card in zip(cols, cards):
            with col:
                st.markdown(card, unsafe_allow_html=True)


def summary_card_html(kpis: dict, rt_short: str, rt_table: str, tol_text: str) -> str:
    ok = kpis["mismatch_days"] == 0
    pill = '<span class="sum-pass">✓ PASS</span>' if ok else '<span class="sum-fail">✗ FAIL</span>'
    rows = [
        ("区间对账差（实时 − 离线）", _fmt_yuan_short(kpis["diff"]), f"精确差 {_fmt_signed_sci(kpis['diff'])} 元"),
        ("最大绝对日差", f"{kpis['max_abs_diff']:.2e} 元", f"{kpis['max_date']:%Y-%m-%d} · 容差 ≤ {tol_text} 元"),
        ("超阈值天数", f"{kpis['mismatch_days']} 天 / {kpis['days']} 天", f"差值恰为 0：{kpis['zero_days']} 天"),
        ("累计绝对日差合计", f"{kpis['abs_diff_sum']:.2e} 元", f"Σ|日差|，{kpis['days']} 天"),
        ("当前实时口径", rt_short, rt_table),
    ]
    body = "".join(
        f'<div class="sum-row"><span class="sum-label">{html_lib.escape(label)}</span><span class="sum-val">{html_lib.escape(value)}</span></div>'
        f'<div class="sum-sub">{html_lib.escape(sub)}</div>'
        for label, value, sub in rows
    )
    foot = (
        f"区间内逐日差异均在容差 {tol_text} 元内；当前区间对账通过。"
        if ok else "存在超阈值日期，请检查数据源后再使用。"
    )
    return (
        f'<div class="panel-card summary-card"><div class="sum-head"><span class="sum-title">对账摘要 · 当前区间</span>{pill}</div>'
        f'{body}<div class="sum-foot">{html_lib.escape(foot)}</div></div>'
    )


def render_health(snapshot: dict) -> None:
    checks = snapshot["checks"]
    core = [c for c in checks if c["required"]]
    opt = [c for c in checks if not c["required"]]
    core_ok = all(c["state"] == "pass" for c in core)
    passed = sum(1 for c in checks if c["state"] == "pass")
    total = len(checks)
    opt_pass = sum(1 for c in opt if c["state"] == "pass")
    s = snapshot["summary"]

    if core_ok and passed == total:
        cls, icon = "health-ok", "✓"
        title = f"数据健康 PASS · {passed}/{total} 项对账通过"
        sub = (
            f"离线 ADS = 实时 ADS = 实时窗口 DWS = {_fmt_money(s['offline_total'])} 元 · "
            f"逐日最大差 {s['ads_stats']['max_abs']:.2e} 元 · 差异天数 0 天 · 品类/年龄与 ADS 一致"
        )
    elif core_ok:
        cls, icon = "health-warn", "!"
        title = f"核心对账 PASS · 增强口径 {opt_pass}/{len(opt)} 可用（已自动降级）"
        sub = (
            f"核心 3 项通过：离线 ADS = 实时 ADS = {_fmt_money(s['offline_total'])} 元 · "
            f"逐日最大差 {s['ads_stats']['max_abs']:.2e} 元；未通过/不可用的增强项已降级，页面只展示已对账口径"
        )
    else:
        cls, icon = "health-fail", "✗"
        title = "核心对账 FAIL · 已停止出图"
        sub = "离线日表 / 实时 ADS / ADS 结构表存在未通过项；下方列出原因，修复后点击「刷新数据」。"
    st.markdown(
        f'<div class="health-banner {cls}"><span class="health-icon">{icon}</span>'
        f'<div><div class="health-title">{html_lib.escape(title)}</div><div class="health-sub">{html_lib.escape(sub)}</div></div></div>',
        unsafe_allow_html=True,
    )

    rows = []
    for c in checks:
        badge_cls = {"pass": "chk-pass", "fail": "chk-fail", "degraded": "chk-degraded"}.get(c["state"], "chk-degraded")
        badge_txt = {"pass": "✓ PASS", "fail": "✗ FAIL", "degraded": "降级"}.get(c["state"], c["state"])
        tag = "必过" if c["required"] else "增强"
        rows.append(
            f'<div class="check-row"><span class="check-badge {badge_cls}">{badge_txt}</span>'
            f'<span class="check-tag">{tag}</span>'
            f'<div class="check-body"><div class="check-name">{html_lib.escape(c["name"])}</div>'
            f'<div class="check-detail">{html_lib.escape(c["detail"])}</div></div></div>'
        )
    st.markdown('<div class="check-list">' + "".join(rows) + "</div>", unsafe_allow_html=True)


def daily_display_frame(sub: pd.DataFrame) -> pd.DataFrame:
    return pd.DataFrame({
        "日期": sub["date"].dt.strftime("%Y-%m-%d"),
        "离线 GMV（元）": [f"{v:,.2f}" for v in sub["offline_gmv"]],
        "实时 GMV（元）": [f"{v:,.2f}" for v in sub["realtime_gmv"]],
        "日差（元）": [f"{v:+.3e}" for v in sub["diff"]],
        "订单数": [f"{int(v):,}" for v in sub["order_cnt"]],
        "UV": [f"{int(v):,}" for v in sub["uv"]],
        "状态": ["在容差内" if v <= float(TOLERANCE) else "超阈值" for v in sub["abs_diff"]],
    })


def daily_csv_bytes(sub: pd.DataFrame, rt_short: str, rt_table: str) -> bytes:
    out = pd.DataFrame({
        "order_date": sub["date"].dt.strftime("%Y-%m-%d"),
        "offline_gmv": [f"{v:.2f}" for v in sub["offline_gmv"]],
        "realtime_gmv": [f"{v:.9f}" for v in sub["realtime_gmv"]],
        "diff_realtime_minus_offline": [f"{v:.9e}" for v in sub["diff"]],
        "abs_diff": [f"{v:.9e}" for v in sub["abs_diff"]],
        "order_cnt": sub["order_cnt"].astype(int),
        "uv": sub["uv"].astype(int),
        "within_tolerance": ["yes" if v <= float(TOLERANCE) else "no" for v in sub["abs_diff"]],
        "realtime_caliber": rt_short,
        "realtime_table": rt_table,
    })
    return out.to_csv(index=False).encode("utf-8-sig")


def render_footer(snapshot: dict, start_date: date, end_date: date) -> None:
    dmin, dmax = snapshot["data_min"], snapshot["data_max"]
    data_range = f"{dmin:%Y-%m-%d} ~ {dmax:%Y-%m-%d}" if dmin is not None and dmax is not None else "—"
    off_db = html_lib.escape(snapshot["offline_db"])
    rt_db = html_lib.escape(snapshot["realtime_db"])
    st.markdown(
        f'<div class="footer">'
        f'<b>数据源</b>：MySQL {off_db}.daily_gmv / category_rank / age_dist；{rt_db}.ads_daily_gmv / dws_daily_gmv_window / dwd_order_detail（+ ods_products / ods_users）<br>'
        f'<b>口径</b>：仅 paid 订单；GMV = Σ(quantity × unit_price) 四舍五入 2 位；日差 = 实时 − 离线，容差 {_fmt_plain(TOLERANCE)} 元；订单数 = COUNT(DISTINCT order_id)；UV 按日去重后取日均。<br>'
        f'<b>快照</b>：{data_range}（{snapshot["summary"]["offline_rows"]} 天），非实时生产；页面只读 MySQL 已落库结果；最近刷新 {snapshot["fetched_at"]}（北京时间）　｜　当前筛选 {start_date:%Y-%m-%d} ~ {end_date:%Y-%m-%d}　｜　生成：stream/interactive_bi.py'
        f'</div>',
        unsafe_allow_html=True,
    )


def render_caliber_note(sub: pd.DataFrame, kpis: dict, rt_short: str, rt_table: str, tol_text: str) -> None:
    peak_text = (
        f"{kpis['peak_gmv'] / 1e4:,.1f} 万元（{kpis['peak_date']:%Y-%m-%d}）"
        if kpis["peak_date"] is not None else "—"
    )
    st.markdown(
        f'<div class="chart-note">区间峰值 <b>{peak_text}</b>　｜　区间日均 <b>{kpis["avg_daily"] / 1e4:,.2f} 万元</b>'
        f'　｜　两条曲线逐日重合：最大日差 <b>{kpis["max_abs_diff"]:.2e} 元</b>（容差 {tol_text} 元）</div>',
        unsafe_allow_html=True,
    )


# ---------------------------------------------------------------------------
# 主流程
# ---------------------------------------------------------------------------
def main() -> None:
    st.set_page_config(
        page_title="spark-retail-dw · 交互式 BI 看板",
        page_icon="📊",
        layout="wide",
        initial_sidebar_state="expanded",
    )
    inject_css()
    settings = mysql_settings()

    try:
        with st.spinner("正在读取 MySQL 快照并做流批对账 ..."):
            snapshot = load_snapshot(
                settings["host"], settings["port"], settings["user"], settings["password"],
                settings["offline_db"], settings["realtime_db"],
            )
    except Exception as exc:
        msg = f"{type(exc).__name__}: {str(exc).splitlines()[0] if str(exc) else ''}"
        render_load_error(msg, settings)
        return

    render_header(snapshot)
    if not snapshot["core_passed"]:
        render_snapshot_banner(snapshot)
        render_fail_sidebar(snapshot)
        st.markdown(section_head("03", "数据健康与对账校验", "存在未通过项"), unsafe_allow_html=True)
        render_health(snapshot)
        st.error("核心对账未通过，已停止展示 KPI 与图表，避免展示未对账数字。若 rt_dw 正在重建（ADS 为空或数据变化中），请待写入完成后点击左侧「刷新数据」。")
        st.stop()

    render_snapshot_banner(snapshot)
    sel = render_sidebar(snapshot)

    daily = snapshot["daily"]
    start_date, end_date = sel["start_date"], sel["end_date"]
    start_ts, end_ts = pd.Timestamp(start_date), pd.Timestamp(end_date)
    sub = daily.loc[(daily["date"] >= start_ts) & (daily["date"] <= end_ts)].copy()
    if sub.empty:
        st.warning("当前筛选区间没有数据，请调整左侧日期范围。")
        st.stop()

    # 实时口径（防御性降级：窗口不可用则强制 ADS）
    caliber = "ads" if sel["caliber_label"] == CALIBER_ADS else "window"
    if caliber == "window" and not snapshot["window_ok"]:
        caliber = "ads"
    rt_col = "ads_gmv" if caliber == "ads" else "window_gmv"
    rt_dec_col = "ads_gmv_dec" if caliber == "ads" else "window_gmv_dec"
    rt_short = CALIBER_ADS if caliber == "ads" else CALIBER_WINDOW
    rt_table = f'{snapshot["realtime_db"]}.ads_daily_gmv' if caliber == "ads" else f'{snapshot["realtime_db"]}.dws_daily_gmv_window'

    sub["realtime_gmv"] = sub[rt_col].astype(float)
    sub["realtime_gmv_dec"] = sub[rt_dec_col]
    sub["diff"] = sub["realtime_gmv"] - sub["offline_gmv"]
    sub["abs_diff"] = sub["diff"].abs()

    kpis = compute_kpis(sub, "realtime_gmv", "realtime_gmv_dec")
    tol_text = _fmt_plain(TOLERANCE)
    full_orders = int(daily["order_cnt"].sum())
    full_gmv = float(daily["offline_gmv"].sum())
    structure = compute_structure(
        snapshot, sel["scope_label"], start_date, end_date,
        kpis["days"], kpis["orders"], float(kpis["offline_total"]), full_orders, full_gmv,
    )

    # ---- KPI ----
    render_kpi_cards(kpis, rt_short, tol_text)

    # ---- 01 趋势 + 差值 + 摘要 ----
    st.markdown(
        section_head("01", "90 天趋势与流批对账", f"当前区间 {start_date:%Y-%m-%d} ~ {end_date:%Y-%m-%d} · {kpis['days']} 天"),
        unsafe_allow_html=True,
    )
    render_caliber_note(sub, kpis, rt_short, rt_table, tol_text)
    st.plotly_chart(
        build_trend_chart(sub, rt_short, rt_table, snapshot["offline_db"]),
        width="stretch", theme=None, config={"displayModeBar": False, "responsive": True},
    )

    col_diff, col_sum = st.columns([0.64, 0.36], gap="medium")
    with col_diff:
        st.markdown(
            f'<div class="chart-note">逐日差异 = 实时 − 离线（{rt_short}）　｜　青绿 = 实时高于离线，暖橙 = 实时低于离线　｜　纵轴单位 1e-8 元</div>',
            unsafe_allow_html=True,
        )
        st.plotly_chart(
            build_diff_chart(sub),
            width="stretch", theme=None, config={"displayModeBar": False, "responsive": True},
        )
        st.markdown(
            f'<div class="chart-foot">容差 {tol_text} 元 = 1,000,000 × 1e-8 元，远大于图示范围，故未画容差线；逐日差异均为浮点精度量级（最大 {kpis["max_abs_diff"]:.2e} 元）。</div>',
            unsafe_allow_html=True,
        )
    with col_sum:
        st.markdown(summary_card_html(kpis, rt_short, rt_table, tol_text), unsafe_allow_html=True)

    # ---- 02 品类 / 年龄结构 ----
    st.markdown(section_head("02", "品类与年龄结构"), unsafe_allow_html=True)
    scope_extra = ""
    if structure["scope"] == SCOPE_RANGE:
        if structure["consistent"]:
            scope_extra = "　·　与离线 ADS 区间合计一致"
        else:
            scope_extra = '　·　<span class="warn-text">⚠ 与离线 ADS 区间合计不一致，请检查 DWD 明细</span>'
    else:
        if structure["consistent"]:
            scope_extra = "　·　与离线 ADS 全量合计一致"
        else:
            scope_extra = '　·　<span class="warn-text">⚠ 与离线 ADS 全量合计不一致</span>'
    st.markdown(
        f'<div class="chart-note">结构口径：<b>{html_lib.escape(structure["label"])}</b>　·　{html_lib.escape(structure["scope_note"])}'
        f'　·　合计 <b>{_fmt_money(structure["total_gmv"])} 元</b> / <b>{structure["total_orders"]:,} 单</b>{scope_extra}</div>',
        unsafe_allow_html=True,
    )
    col_cat, col_age = st.columns([0.52, 0.48], gap="medium")
    with col_cat:
        st.markdown(
            f'<div class="chart-note">品类 GMV 排行 · {len(structure["cat"])} 类　｜　按 GMV 降序，标签：GMV（亿元）· 占比</div>',
            unsafe_allow_html=True,
        )
        st.plotly_chart(
            build_category_chart(structure["cat"]),
            width="stretch", theme=None, config={"displayModeBar": False, "responsive": True},
        )
    with col_age:
        st.markdown(
            f'<div class="chart-note">年龄结构 · {len(structure["age"])} 组　｜　中心：合计 GMV / 天数 · 订单数；悬停看分年龄订单数</div>',
            unsafe_allow_html=True,
        )
        st.plotly_chart(
            build_age_chart(structure["age"], structure["total_gmv"], structure["total_orders"], structure["days"]),
            width="stretch", theme=None, config={"displayModeBar": False, "responsive": True},
        )

    # ---- 03 数据健康与明细 ----
    s = snapshot["summary"]
    st.markdown(
        section_head("03", "数据健康与对账校验", f"{s['pass_count']}/{s['check_count']} 项通过"),
        unsafe_allow_html=True,
    )
    render_health(snapshot)
    st.markdown(
        '<div class="chart-note">核心 3 项（离线日表 / 实时 ADS / ADS 结构）必过，未通过则停止出图；窗口 DWS 与 DWD 结构为增强口径，未通过或不可用会自动降级，页面只展示已对账口径。</div>',
        unsafe_allow_html=True,
    )

    with st.expander("按日对账明细（当前区间）", expanded=False):
        st.dataframe(
            daily_display_frame(sub),
            width="stretch", hide_index=True, height=min(380, 38 * len(sub) + 42),
        )
        st.download_button(
            "下载当前区间明细 CSV",
            data=daily_csv_bytes(sub, rt_short, rt_table),
            file_name=f"interactive_bi_daily_{start_date:%Y%m%d}_{end_date:%Y%m%d}.csv",
            mime="text/csv",
        )
        st.caption(
            f"明细为当前筛选区间（{start_date:%Y-%m-%d} ~ {end_date:%Y-%m-%d}，{kpis['days']} 天）逐日值；"
            f"实时口径 = {rt_short}（{rt_table}）；日差保留科学计数法以体现浮点精度量级。"
        )

    with st.expander("口径说明与字段字典", expanded=False):
        st.markdown(
            f"""
- **GMV**：仅 `order_status = 'paid'` 的订单；`Σ(quantity × unit_price)`，四舍五入 2 位。离线 ADS 来自 Spark 离线数仓；实时 ADS 是历史快照按日连续聚合结果，实时窗口 DWS 是读取 DWD `event_time` 的 1 天 TUMBLE 结果（95 天 watermark bootstrap + 0 元哨兵）。日差 = 实时 − 离线，容差 **{tol_text} 元**。
- **订单数**：`COUNT(DISTINCT order_id)`（paid），来自 `{snapshot["offline_db"]}.daily_gmv.order_cnt`；当前 90 天为 **60,200 单**，不要用明细行数（120,322 行）当订单数。
- **UV**：按日 `COUNT(DISTINCT user_id)`；页面只展示区间「日均 UV」（各日 UV 的算术平均），不做跨日去重，不能解读为区间去重用户数。
- **客单价**：区间 GMV ÷ 区间订单数（仅 paid）。
- **品类 / 年龄**：`category_rank` / `age_dist` 是 90 天全量 ADS 汇总、没有日期维度。选「当前日期区间」时由 `dwd_order_detail` 按日重算（全量 90 天已与 ADS 逐项对账）；选「ADS 全量 90 天」时直接展示 ADS 全量、不随日期筛选变化。
- **实时口径**：连续聚合 ADS（`{snapshot["realtime_db"]}.ads_daily_gmv`，历史快照批量计算 / 按 order_date 连续聚合）与事件时间窗口 DWS（`{snapshot["realtime_db"]}.dws_daily_gmv_window`，读取 DWD `event_time`；95 天 watermark bootstrap + 0 元哨兵；1 天 TUMBLE；`event_time` 为源表补充的日内时间，非线上埋点）均在启动时与离线 ADS 逐日对账；默认展示连续聚合。
- **数据快照**：2026-01-01 ~ 2026-03-31 的 90 天历史快照，**非实时生产数据**；页面只读 MySQL 已落库结果，刷新只重新查询 MySQL；主链路 Flink 作业状态不作为页面数据实时性的承诺。页面缓存 TTL {CACHE_TTL_SECONDS}s，点击「刷新数据」立即清缓存重查。
- **口径陷阱**：取消单 / 退款单不计入 GMV；明细行数 ≠ 订单数；UV 不可跨日相加；ADS 结构表无日期维度，不要用日期筛选后的 GMV 反推 ADS 品类/年龄占比。
"""
        )

    render_footer(snapshot, start_date, end_date)


if __name__ == "__main__":
    main()
