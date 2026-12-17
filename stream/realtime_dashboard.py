#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""实时 vs 离线 · 日 GMV 流批对账看板（BI Dashboard）

读取两张日 GMV 表并按日期对齐：
  - 离线：MySQL ``dw_ads.daily_gmv``（order_date DATE, gmv TEXT）
  - 实时：MySQL ``rt_dw.ads_daily_gmv``（dt DATE, gmv DOUBLE）

计算并报告：覆盖天数、离线/实时总额、逐日最大绝对差、差异天数；
同时做硬校验（任一不通过 → 打印明细并以非 0 退出、不产出看板）：

  1. 两张表各 90 天，且日期一一对齐、无重复、连续无缺口；
  2. 离线总额与实时总额均 = 931,323,579.76 元（容差 0.01 元）；
  3. 逐日最大 |实时 − 离线| <= 0.01 元；
  4. 差异天数（|实时 − 离线| > 0.01 元）= 0 天。

校验通过后生成 16×10.4 英寸（2400×1560 px）看板：
  - KPI 条：覆盖天数 / 离线总额 / 实时总额 / 最大绝对日差 / 差异天数；
  - 面板 1：日 GMV 双线对比（离线实线 vs 实时虚线）；
  - 面板 2：逐日差异（实时 − 离线，接近 0，单位 1e-8 元）；
  - 面板 3：累计 GMV 对比（亿元）与期末合计；
  - 面板 4：最近 14 天逐日差异（带数值标签）。

默认输出路径：脚本在仓库内时为 ``<仓库>/docs/rt_dashboard.png``；
脚本被放到仓库外运行（例如 /tmp）时为 ``/home/data/spark-retail-dw/docs/rt_dashboard.png``。
可用 ``--out`` / ``--csv`` 指定输出位置。

用法（VM）::

    ~/sparkenv/bin/python stream/realtime_dashboard.py
    ~/sparkenv/bin/python /tmp/realtime_dashboard.py --out /home/data/spark-retail-dw/docs/rt_dashboard.png

退出码：0 成功；1 对账校验失败；2 数据源读取失败；3 看板生成失败。
"""
from __future__ import annotations

import argparse
import os
import sys
from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.ticker as mticker
import numpy as np
import pandas as pd
from matplotlib import font_manager
from matplotlib.lines import Line2D
from matplotlib.patches import Patch, Rectangle
from sqlalchemy import create_engine
from sqlalchemy.engine import URL

# ---------------------------------------------------------------------------
# 常量
# ---------------------------------------------------------------------------
OFFLINE_DB = "dw_ads"
OFFLINE_TABLE = "daily_gmv"
REALTIME_DB = "rt_dw"
REALTIME_TABLE = "ads_daily_gmv"

DEFAULT_EXPECTED_DAYS = 90
DEFAULT_EXPECTED_TOTAL = "931323579.76"
DEFAULT_TOLERANCE = "0.01"
DEFAULT_RECENT_DAYS = 14

DEFAULT_MYSQL_HOST = "127.0.0.1"
DEFAULT_MYSQL_PORT = 3306
DEFAULT_MYSQL_USER = "root"
DEFAULT_MYSQL_PASSWORD = "123456"

VM_REPO = Path("/home/data/spark-retail-dw")

FONT_CANDIDATES = [
    os.environ.get("RT_DASH_FONT", ""),
    "/home/data/bigdata/fonts_msyh.ttc",
    "C:/Windows/Fonts/msyh.ttc",
    "/usr/share/fonts/opentype/noto/NotoSansCJK-Regular.ttc",
    "/usr/share/fonts/truetype/wqy/wqy-zenhei.ttc",
]

# 配色：延续 jobs/dashboard.py 的青绿色系，实时序列用暖橙区分
TEAL = "#3C8C8C"
DARK = "#1F4E4E"
GREY = "#8A9A9A"
BG = "#FFFFFF"
ORANGE = "#D98C4A"
ORANGE_DARK = "#A86A2C"
CARD_BG = "#F5FAFA"
CARD_EDGE = "#E3EFEF"
ZERO_GREY = "#9AA9A9"
GRID = "#EFEFEF"


# ---------------------------------------------------------------------------
# 小工具
# ---------------------------------------------------------------------------
def _env(name: str, default: str) -> str:
    value = os.environ.get(name)
    return value if value else default


def default_out_path() -> Path:
    """默认 PNG 路径：仓库内运行 → 仓库 docs/；仓库外（如 /tmp）→ VM 仓库 docs/。"""
    repo = Path(__file__).resolve().parent.parent
    if (repo / "stream").is_dir() and (repo / "docs").is_dir():
        return repo / "docs" / "rt_dashboard.png"
    return VM_REPO / "docs" / "rt_dashboard.png"


def fmt_money(value: Decimal) -> str:
    """金额按分四舍五入，带千分位，如 931,323,579.76。"""
    quantized = value.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
    return f"{quantized:,.2f}"


def fmt_plain_decimal(value: Decimal) -> str:
    """Decimal 的普通小数写法（去掉无意义的尾零），如 0.01。"""
    text = format(value.normalize(), "f")
    return text if text not in ("-0", "") else "0"


def fmt_signed_sci(value: Decimal | float) -> str:
    """带符号的科学计数法，如 -1.50e-08。"""
    return f"{float(value):+.2e}"


def fmt_dates(dates, limit: int = 5) -> str:
    items = [pd.Timestamp(d).strftime("%Y-%m-%d") for d in dates]
    if len(items) <= limit:
        return ", ".join(items)
    return ", ".join(items[:limit]) + f" ...（共 {len(items)} 天）"


# ---------------------------------------------------------------------------
# 数据读取与解析
# ---------------------------------------------------------------------------
def build_engine(host: str, port: int, user: str, password: str):
    url = URL.create(
        "mysql+pymysql",
        username=user,
        password=password,
        host=host,
        port=port,
        database=OFFLINE_DB,
        query={"charset": "utf8mb4"},
    )
    return create_engine(url, future=True)


def parse_decimal(value) -> Decimal | None:
    """把 TEXT / DOUBLE 的单元格转成 Decimal；空值或非法值返回 None。"""
    if value is None or pd.isna(value):
        return None
    try:
        dec = Decimal(str(value).strip())
    except (InvalidOperation, ValueError):
        return None
    return dec if dec.is_finite() else None


def load_daily(engine, database: str, table: str, date_col: str, gmv_col: str,
               label: str) -> tuple[pd.DataFrame, list[str]]:
    """读取一张日 GMV 表，返回 (dt, gmv(float), gmv_dec(Decimal)) 与数据质量提示。"""
    sql = (f"SELECT `{date_col}` AS dt, `{gmv_col}` AS gmv "
           f"FROM `{database}`.`{table}` ORDER BY `{date_col}`")
    raw = pd.read_sql(sql, engine)
    errors: list[str] = []

    if len(raw) == 0:
        errors.append(f"{label} 表 {database}.{table} 为空")
        return pd.DataFrame(columns=["dt", "gmv", "gmv_dec"]), errors

    dt = pd.to_datetime(raw["dt"], errors="coerce")
    gmv_num = pd.to_numeric(raw["gmv"], errors="coerce")
    gmv_dec = [parse_decimal(v) for v in raw["gmv"]]

    bad_dt = dt.isna().to_numpy()
    bad_gmv = gmv_num.isna().to_numpy()
    bad_dec = np.array([d is None for d in gmv_dec])
    bad = bad_dt | bad_gmv | bad_dec
    if bad.any():
        samples = raw.loc[bad, ["dt", "gmv"]].head(3).to_dict("records")
        errors.append(
            f"{label} 有 {int(bad.sum())} 行日期/GMV 非法或无法解析（示例：{samples}），"
            "这些行已从对账中剔除"
        )

    frame = pd.DataFrame({
        "dt": dt.dt.normalize(),
        "gmv": gmv_num.astype(float),
        "gmv_dec": gmv_dec,
    })
    frame = frame.loc[~bad].copy()

    dup = frame["dt"].duplicated(keep=False)
    if dup.any():
        dup_dates = sorted(frame.loc[dup, "dt"].unique())
        errors.append(
            f"{label} 存在重复日期 {len(dup_dates)} 个：{fmt_dates(dup_dates)}"
            "（对账时保留最后一条）"
        )
        frame = frame.drop_duplicates(subset="dt", keep="last")

    frame = frame.sort_values("dt").reset_index(drop=True)
    return frame, errors


# ---------------------------------------------------------------------------
# 对账计算与校验
# ---------------------------------------------------------------------------
@dataclass
class ReconcileResult:
    daily: pd.DataFrame
    offline_days: int
    realtime_days: int
    days: int
    start: pd.Timestamp | None
    end: pd.Timestamp | None
    span_days: int
    offline_sum: Decimal
    realtime_sum: Decimal
    offline_sum_display: str
    realtime_sum_display: str
    expected_days: int
    expected_total: Decimal
    tolerance: Decimal
    max_abs_diff: float
    max_diff_date: pd.Timestamp | None
    max_diff_signed: float
    mismatch_days: int
    zero_diff_days: int
    abs_diff_sum: float
    avg_daily_gmv: float
    recent_days: int
    checks: list[tuple[str, bool, str]] = field(default_factory=list)
    load_errors: list[str] = field(default_factory=list)

    @property
    def passed(self) -> bool:
        return all(ok for _, ok, _ in self.checks)


def reconcile(offline: pd.DataFrame, realtime: pd.DataFrame,
              load_errors: list[str], expected_days: int,
              expected_total: Decimal, tolerance: Decimal,
              recent_days: int) -> ReconcileResult:
    """按日期对齐、计算指标并生成 4 项校验结果（不在函数内抛错，便于一次性报全）。"""
    tol_float = float(tolerance)

    off_dates = set(offline["dt"])
    rt_dates = set(realtime["dt"])
    only_offline = sorted(off_dates - rt_dates)   # 离线有、实时无
    only_realtime = sorted(rt_dates - off_dates)  # 实时有、离线无

    both = (offline.merge(realtime, on="dt", how="inner", suffixes=("_off", "_rt"))
            .sort_values("dt").reset_index(drop=True))
    aligned_dates = set(both["dt"])
    days = len(both)

    all_dates = sorted(off_dates | rt_dates)
    start = pd.Timestamp(all_dates[0]) if all_dates else None
    end = pd.Timestamp(all_dates[-1]) if all_dates else None
    span_days = int((end - start).days + 1) if start is not None and end is not None else 0
    missing_calendar: list[pd.Timestamp] = []
    if start is not None and end is not None:
        missing_calendar = [
            d for d in pd.date_range(start, end, freq="D") if d not in aligned_dates
        ]

    # ---- 校验 1：天数与日期对齐（含重复 / 非法行 / 连续性）----
    align_notes: list[str] = []
    if only_offline:
        align_notes.append(f"实时表缺失 {len(only_offline)} 天：{fmt_dates(only_offline)}")
    if only_realtime:
        align_notes.append(f"离线表缺失 {len(only_realtime)} 天：{fmt_dates(only_realtime)}")
    if missing_calendar:
        align_notes.append(
            f"日期不连续：{start:%Y-%m-%d} ~ {end:%Y-%m-%d} 跨 {span_days} 个自然日，"
            f"对齐后缺口 {len(missing_calendar)} 天（{fmt_dates(missing_calendar)}）"
        )
    if load_errors:
        align_notes.append(f"读取/解析异常 {len(load_errors)} 条（见下方提示）")

    days_ok = (
        len(offline) == expected_days
        and len(realtime) == expected_days
        and days == expected_days
        and not only_offline
        and not only_realtime
        and not missing_calendar
        and not load_errors
    )
    range_text = (f"{start:%Y-%m-%d} ~ {end:%Y-%m-%d}" if start is not None else "无数据")
    days_detail = (
        f"离线 {len(offline)} 天 / 实时 {len(realtime)} 天 / 对齐 {days} 天"
        f"（预期 {expected_days} 天；{range_text}，跨 {span_days} 个自然日）"
    )
    if not days_ok:
        reasons = []
        if len(offline) != expected_days:
            reasons.append(f"离线天数 {len(offline)} ≠ {expected_days}")
        if len(realtime) != expected_days:
            reasons.append(f"实时天数 {len(realtime)} ≠ {expected_days}")
        if days != expected_days:
            reasons.append(f"对齐后天数 {days} ≠ {expected_days}")
        reasons.extend(align_notes)
        if reasons:
            days_detail += "；原因：" + "；".join(reasons)

    # ---- 金额汇总（Decimal，避免浮点累加误差）----
    offline_sum = sum(offline["gmv_dec"], Decimal("0"))
    realtime_sum = sum(realtime["gmv_dec"], Decimal("0"))
    offline_dev = offline_sum - expected_total
    realtime_dev = realtime_sum - expected_total

    # ---- 逐日差异（float64：与 MySQL DOUBLE 运算口径一致）----
    if days:
        gmv_off = both["gmv_off"].to_numpy(dtype=float)
        gmv_rt = both["gmv_rt"].to_numpy(dtype=float)
        diff = gmv_rt - gmv_off
        abs_diff = np.abs(diff)
        max_idx = int(np.argmax(abs_diff))
        max_abs_diff = float(abs_diff[max_idx])
        max_diff_date = pd.Timestamp(both["dt"].iloc[max_idx])
        max_diff_signed = float(diff[max_idx])
        mismatch_days = int((abs_diff > tol_float).sum())
        zero_diff_days = int((abs_diff == 0.0).sum())
        abs_diff_sum = float(abs_diff.sum())
        avg_daily_gmv = float(offline_sum) / days
    else:
        gmv_off = np.array([], dtype=float)
        gmv_rt = np.array([], dtype=float)
        diff = np.array([], dtype=float)
        abs_diff = np.array([], dtype=float)
        max_abs_diff = float("nan")
        max_diff_date = None
        max_diff_signed = float("nan")
        mismatch_days = 0
        zero_diff_days = 0
        abs_diff_sum = 0.0
        avg_daily_gmv = 0.0

    daily = pd.DataFrame({
        "order_date": both["dt"].dt.strftime("%Y-%m-%d") if days else pd.Series(dtype=str),
        "offline_gmv": gmv_off,
        "realtime_gmv": gmv_rt,
        "diff": diff,
        "abs_diff": abs_diff,
        "within_tolerance": abs_diff <= tol_float,
    })

    # ---- 校验 2：总额 ----
    sum_ok = (
        abs(offline_dev) <= tolerance
        and abs(realtime_dev) <= tolerance
        and not load_errors
    )
    offline_sum_display = fmt_money(offline_sum)
    realtime_sum_display = fmt_money(realtime_sum)
    tol_text = fmt_plain_decimal(tolerance)
    sums_detail = (
        f"离线 {offline_sum_display} 元 / 实时 {realtime_sum_display} 元"
        f"（目标 {fmt_money(expected_total)} 元，容差 {tol_text} 元；"
        f"原始和偏差：离线 {fmt_signed_sci(offline_dev)} 元、实时 {fmt_signed_sci(realtime_dev)} 元）"
    )
    if not sum_ok:
        reasons = []
        if abs(offline_dev) > tolerance:
            reasons.append(f"离线偏差 {fmt_signed_sci(offline_dev)} 元超出容差")
        if abs(realtime_dev) > tolerance:
            reasons.append(f"实时偏差 {fmt_signed_sci(realtime_dev)} 元超出容差")
        if load_errors:
            reasons.append(f"存在读取/解析异常 {len(load_errors)} 条")
        sums_detail += "；原因：" + "；".join(reasons)

    # ---- 校验 3：逐日最大绝对差 ----
    diff_ok = days > 0 and max_abs_diff <= tol_float and not load_errors
    if days:
        diff_detail = (
            f"{max_abs_diff:.2e} 元（{max_diff_date:%Y-%m-%d}，实时 − 离线 = "
            f"{max_diff_signed:+.2e} 元）≤ 容差 {tol_text} 元"
        )
        if not diff_ok:
            extra = [f"最大差 {max_abs_diff:.2e} 元超过容差 {tol_text} 元"]
            if load_errors:
                extra.append(f"存在读取/解析异常 {len(load_errors)} 条")
            diff_detail += "；原因：" + "；".join(extra)
    else:
        diff_detail = "没有可对齐的日期，无法计算逐日差异"

    # ---- 校验 4：差异天数 ----
    mismatch_ok = days > 0 and mismatch_days == 0 and not load_errors
    if days:
        mismatch_detail = (
            f"{mismatch_days} 天（|实时 − 离线| > {tol_text} 元；"
            f"差值恰为 0 的日期 {zero_diff_days} 天）"
        )
        if not mismatch_ok:
            over = both.loc[abs_diff > tol_float, "dt"]
            reasons = [f"{mismatch_days} 天超出容差 {tol_text} 元：{fmt_dates(over)}"]
            if load_errors:
                reasons.append(f"存在读取/解析异常 {len(load_errors)} 条")
            mismatch_detail += "；原因：" + "；".join(reasons)
    else:
        mismatch_detail = "没有可对齐的日期，无法计算差异天数"

    checks = [
        ("天数", days_ok, days_detail),
        ("总额", sum_ok, sums_detail),
        ("逐日最大绝对差", diff_ok, diff_detail),
        ("差异天数", mismatch_ok, mismatch_detail),
    ]

    return ReconcileResult(
        daily=daily,
        offline_days=len(offline),
        realtime_days=len(realtime),
        days=days,
        start=start,
        end=end,
        span_days=span_days,
        offline_sum=offline_sum,
        realtime_sum=realtime_sum,
        offline_sum_display=offline_sum_display,
        realtime_sum_display=realtime_sum_display,
        expected_days=expected_days,
        expected_total=expected_total,
        tolerance=tolerance,
        max_abs_diff=max_abs_diff,
        max_diff_date=max_diff_date,
        max_diff_signed=max_diff_signed,
        mismatch_days=mismatch_days,
        zero_diff_days=zero_diff_days,
        abs_diff_sum=abs_diff_sum,
        avg_daily_gmv=avg_daily_gmv,
        recent_days=max(1, min(recent_days, days)) if days else 0,
        checks=checks,
        load_errors=list(load_errors),
    )


# ---------------------------------------------------------------------------
# 终端报告
# ---------------------------------------------------------------------------
def print_report(res: ReconcileResult, args) -> None:
    print("=" * 78)
    print("实时 vs 离线 · 日 GMV 流批对账")
    print("=" * 78)
    print(f"MySQL      : {args.user}@{args.host}:{args.port}")
    print(f"离线数据源 : {OFFLINE_DB}.{OFFLINE_TABLE}（order_date, gmv TEXT）")
    print(f"实时数据源 : {REALTIME_DB}.{REALTIME_TABLE}（dt, gmv DOUBLE）")
    print(f"校验目标   : {res.expected_days} 天 / 总额 {fmt_money(res.expected_total)} 元 / "
          f"容差 {fmt_plain_decimal(res.tolerance)} 元")
    print("-" * 78)

    if res.load_errors:
        print("数据读取提示：")
        for err in res.load_errors:
            print(f"  - {err}")

    for name, ok, detail in res.checks:
        print(f"[{'PASS' if ok else 'FAIL'}] {name}：{detail}")

    print("-" * 78)
    passed = res.passed
    if passed:
        print(f"结论：PASS（{len(res.checks)}/{len(res.checks)} 项通过）")
    else:
        failed = [name for name, ok, _ in res.checks if not ok]
        print(f"结论：FAIL（未通过：{'、'.join(failed)}；未生成看板）")
    print("=" * 78)


# ---------------------------------------------------------------------------
# 看板绘制
# ---------------------------------------------------------------------------
def setup_fonts() -> str | None:
    """加载中文字体；优先 /home/data/bigdata/fonts_msyh.ttc。"""
    for path in FONT_CANDIDATES:
        if path and os.path.exists(path):
            font_manager.fontManager.addfont(path)
            name = font_manager.FontProperties(fname=path).get_name()
            plt.rcParams["font.family"] = name
            plt.rcParams["axes.unicode_minus"] = False
            return path
    plt.rcParams["axes.unicode_minus"] = False
    print("[警告] 未找到中文字体，图中中文可能显示为方块；可用环境变量 RT_DASH_FONT 指定字体路径",
          file=sys.stderr)
    return None


def style_axes(ax, title: str) -> None:
    ax.set_facecolor(BG)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    for side in ("left", "bottom"):
        ax.spines[side].set_color("#DDDDDD")
        ax.spines[side].set_linewidth(0.8)
    ax.tick_params(colors="#666666", labelsize=8, length=0)
    ax.grid(axis="y", color=GRID, lw=0.9)
    ax.set_axisbelow(True)
    ax.set_title(title, fontsize=12, fontweight="bold", color=DARK, loc="left", pad=10)


def date_ticks(x: pd.Series) -> list[pd.Timestamp]:
    """取每月 1 日、16 日与首尾日期作为 x 轴刻度（90 天窗口约 7 个刻度）。"""
    first, last = pd.Timestamp(x.iloc[0]), pd.Timestamp(x.iloc[-1])
    ticks = [pd.Timestamp(d) for d in pd.date_range(first, last, freq="D")
             if d.day in (1, 16)]
    if not ticks or ticks[0] != first:
        ticks.insert(0, first)
    if ticks[-1] != last:
        ticks.append(last)
    return sorted(set(ticks))


def apply_date_axis(ax, x: pd.Series) -> None:
    ticks = date_ticks(x)
    ax.set_xticks(ticks)
    ax.set_xticklabels([t.strftime("%m-%d") for t in ticks], fontsize=7.6)
    ax.set_xlim(x.iloc[0] - pd.Timedelta(days=1), x.iloc[-1] + pd.Timedelta(days=1))


def draw_kpi_strip(fig, items: list[tuple[str, str, str, str]]) -> None:
    """在标题下方画一排 KPI 卡片（标签 / 主数值 / 副说明 / 强调色）。"""
    ax = fig.add_axes([0.055, 0.783, 0.91, 0.100])
    ax.set_xlim(0, 1)
    ax.set_ylim(0, 1)
    ax.axis("off")
    n = len(items)
    gap = 0.012
    width = (1 - gap * (n - 1)) / n
    for i, (label, value, sub, accent) in enumerate(items):
        x0 = i * (width + gap)
        ax.add_patch(Rectangle((x0, 0.05), width, 0.90, facecolor=CARD_BG,
                               edgecolor=CARD_EDGE, lw=0.9, zorder=1))
        ax.add_patch(Rectangle((x0, 0.05), 0.004, 0.90, facecolor=accent,
                               edgecolor="none", zorder=2))
        tx = x0 + 0.018
        ax.text(tx, 0.77, label, ha="left", va="center", fontsize=8.4,
                color="#5C7373", zorder=3)
        ax.text(tx, 0.47, value, ha="left", va="center", fontsize=16.5,
                fontweight="bold", color=DARK, zorder=3)
        ax.text(tx, 0.17, sub, ha="left", va="center", fontsize=7.5,
                color=GREY, zorder=3)


def _legend(ax, handles, loc: str, fontsize: float = 8.2, **kwargs) -> None:
    options = dict(frameon=False, fontsize=fontsize, handlelength=2.4,
                   labelcolor="#3F5A5A", borderaxespad=0.4)
    options.update(kwargs)
    ax.legend(handles=handles, loc=loc, **options)


def render_dashboard(res: ReconcileResult, out_path: Path) -> dict:
    """绘制并保存看板，返回图像尺寸/大小信息。"""
    # 先加载字体再建图，保证中文与负号渲染正确
    setup_fonts()

    x = pd.to_datetime(res.daily["order_date"])
    gmv_off = res.daily["offline_gmv"].to_numpy(dtype=float)
    gmv_rt = res.daily["realtime_gmv"].to_numpy(dtype=float)
    diff = res.daily["diff"].to_numpy(dtype=float)
    diff_units = diff * 1e8  # 图中单位：1e-8 元
    tol_text = fmt_plain_decimal(res.tolerance)
    recent_n = int(res.recent_days)

    fig = plt.figure(figsize=(16, 10.4), dpi=150, facecolor=BG)

    # ---------------- 标题区 ----------------
    fig.text(0.055, 0.976, "实时 vs 离线数仓 · 日 GMV 流批对账看板",
             ha="left", va="top", fontsize=22, fontweight="bold", color=DARK)
    badge = f"校验通过 · {res.days} 天均在容差内"
    fig.text(0.965, 0.954, badge, ha="right", va="center", fontsize=10.2,
             color="white", fontweight="bold",
             bbox=dict(boxstyle="round,pad=0.52", fc=TEAL, ec="none"))
    subtitle = (
        f"数据链路：离线 Spark 数仓（{OFFLINE_DB}.{OFFLINE_TABLE}）　vs　"
        f"实时 Flink CDC → Kafka → Flink 数仓（{REALTIME_DB}.{REALTIME_TABLE}）　｜　"
        f"{res.start:%Y-%m-%d} ~ {res.end:%Y-%m-%d} · {res.days} 天逐日对账"
    )
    fig.text(0.055, 0.932, subtitle, ha="left", va="top", fontsize=9.4, color=GREY)
    fig.add_artist(Line2D([0.055, 0.965], [0.903, 0.903],
                          transform=fig.transFigure, color=TEAL, lw=1.5))

    # ---------------- KPI 条 ----------------
    off_yi = float(res.offline_sum) / 1e8
    rt_yi = float(res.realtime_sum) / 1e8
    kpi_items = [
        ("覆盖天数", f"{res.days} 天",
         f"{res.start:%Y-%m-%d} ~ {res.end:%Y-%m-%d}", TEAL),
        ("离线总额 · dw_ads", f"{off_yi:.4f} 亿元",
         f"{res.offline_sum_display} 元", TEAL),
        ("实时总额 · rt_dw", f"{rt_yi:.4f} 亿元",
         f"{res.realtime_sum_display} 元", ORANGE),
        ("最大绝对日差", f"{res.max_abs_diff:.2e} 元",
         f"峰值日 {res.max_diff_date:%m-%d} · 阈值 ≤ {tol_text} 元", TEAL),
        (f"差异天数（> {tol_text} 元）", f"{res.mismatch_days} 天",
         f"{res.days} 天逐日全部在容差内", TEAL),
    ]
    draw_kpi_strip(fig, kpi_items)

    # ---------------- 面板网格 ----------------
    gs = fig.add_gridspec(2, 2, hspace=0.46, wspace=0.20,
                          left=0.055, right=0.965, top=0.715, bottom=0.095)

    offline_line = Line2D([0], [0], color=TEAL, lw=2.2,
                          label=f"离线 · {OFFLINE_DB}.{OFFLINE_TABLE}")
    realtime_line = Line2D([0], [0], color=ORANGE, lw=1.6, ls=(0, (5, 2.4)),
                           label=f"实时 · {REALTIME_DB}.{REALTIME_TABLE}")

    # ---------- 面板 1：日 GMV 双线对比 ----------
    ax1 = fig.add_subplot(gs[0, 0])
    y_off_wan = gmv_off / 1e4
    y_rt_wan = gmv_rt / 1e4
    ax1.fill_between(x, y_off_wan, color=TEAL, alpha=0.10, zorder=1)
    ax1.plot(x, y_off_wan, color=TEAL, lw=2.2, zorder=2)
    ax1.plot(x, y_rt_wan, color=ORANGE, lw=1.6, ls=(0, (5, 2.4)), zorder=3)

    y_min, y_max = float(y_off_wan.min()), float(y_off_wan.max())
    ax1.set_ylim(y_min * 0.94, y_max * 1.11)
    peak_i = int(np.argmax(y_off_wan))
    peak_x = x.iloc[peak_i]
    peak_y = float(y_off_wan[peak_i])
    # 峰值靠右时标注向左让位，避免出界；否则向右
    dx = -78 if peak_i > len(x) * 0.72 else 22
    ax1.annotate(
        f"峰值 {peak_y:,.1f} 万（{peak_x:%m-%d}）",
        xy=(peak_x, peak_y), xytext=(dx, 14), textcoords="offset points",
        ha="center", va="bottom", fontsize=8.3, color=ORANGE_DARK,
        arrowprops=dict(arrowstyle="->", color=ORANGE_DARK, lw=1.0, shrinkA=2, shrinkB=2),
        zorder=5,
    )
    ax1.yaxis.set_major_formatter(mticker.StrMethodFormatter("{x:,.0f}"))
    _legend(ax1, [offline_line, realtime_line], "upper left")
    apply_date_axis(ax1, x)
    style_axes(ax1, "日 GMV 趋势 · 离线 vs 实时（万元）")

    # ---------- 面板 2：逐日差异 ----------
    ax2 = fig.add_subplot(gs[0, 1])
    bar_colors = [TEAL if v > 0 else ORANGE if v < 0 else ZERO_GREY for v in diff_units]
    ax2.bar(x, diff_units, width=0.72, color=bar_colors, zorder=2)
    ax2.axhline(0, color="#6E7F7F", lw=0.8, zorder=3)
    ampl = max(float(np.abs(diff_units).max()), 1.0)
    ax2.set_ylim(-ampl * 1.28, ampl * 1.85)
    diff_note = (
        f"最大 |日差| = {res.max_abs_diff:.2e} 元（{res.max_diff_date:%Y-%m-%d}）\n"
        f"容差 ≤ {tol_text} 元 → 差异天数 {res.mismatch_days} 天"
        f"（{res.zero_diff_days} 天差值为 0）"
    )
    ax2.text(0.012, 0.965, diff_note, transform=ax2.transAxes, ha="left", va="top",
             fontsize=8.2, color="#445555", linespacing=1.55, zorder=6,
             bbox=dict(boxstyle="round,pad=0.38", fc="white", ec="#E2ECEC",
                       lw=0.8, alpha=0.96))
    _legend(ax2, [Patch(facecolor=TEAL, label="实时 > 离线"),
                  Patch(facecolor=ORANGE, label="实时 < 离线")],
            "upper right", fontsize=7.8, handlelength=0.9)
    apply_date_axis(ax2, x)
    style_axes(ax2, "逐日差异（实时 − 离线）· 单位：1e-8 元")

    # ---------- 面板 3：累计 GMV ----------
    ax3 = fig.add_subplot(gs[1, 0])
    cum_off_yi = np.cumsum(gmv_off) / 1e8
    cum_rt_yi = np.cumsum(gmv_rt) / 1e8
    total_yi = float(res.offline_sum) / 1e8
    ax3.fill_between(x, cum_off_yi, color=TEAL, alpha=0.08, zorder=1)
    ax3.plot(x, cum_off_yi, color=TEAL, lw=2.2, zorder=2)
    ax3.plot(x, cum_rt_yi, color=ORANGE, lw=1.6, ls=(0, (5, 2.4)), zorder=3)
    ax3.plot([x.iloc[-1]], [cum_off_yi[-1]], marker="o", ms=5.5, color=TEAL, zorder=5)
    ax3.set_ylim(0, total_yi * 1.16)

    if res.offline_sum_display == res.realtime_sum_display:
        total_note = f"离线 = 实时 = {res.offline_sum_display} 元"
    else:
        total_note = (f"离线 {res.offline_sum_display} 元 / "
                      f"实时 {res.realtime_sum_display} 元")
    ax3.annotate(
        f"期末累计：{total_yi:.4f} 亿元\n{total_note}",
        xy=(x.iloc[-1], cum_off_yi[-1]), xytext=(0.97, 0.94),
        textcoords="axes fraction", ha="right", va="top",
        fontsize=8.3, color="#445555", linespacing=1.55, zorder=6,
        bbox=dict(boxstyle="round,pad=0.38", fc="white", ec="#E2ECEC",
                  lw=0.8, alpha=0.96),
        arrowprops=dict(arrowstyle="->", color=TEAL, lw=1.0, shrinkA=4, shrinkB=4),
    )
    avg_wan = res.avg_daily_gmv / 1e4
    ax3.text(0.975, 0.06,
             f"{res.days} 天日均 GMV：{avg_wan:,.2f} 万元\n"
             f"累计绝对日差合计：{res.abs_diff_sum:.2e} 元",
             transform=ax3.transAxes, ha="right", va="bottom",
             fontsize=8.0, color="#5F7373", linespacing=1.55, zorder=6)
    _legend(ax3, [
        Line2D([0], [0], color=TEAL, lw=2.2, label="离线累计"),
        Line2D([0], [0], color=ORANGE, lw=1.6, ls=(0, (5, 2.4)), label="实时累计"),
    ], "upper left")
    apply_date_axis(ax3, x)
    style_axes(ax3, f"累计 GMV 对比 · 亿元（{res.days} 天累计）")

    # ---------- 面板 4：最近 14 天逐日差异 ----------
    ax4 = fig.add_subplot(gs[1, 1])
    x_recent = x.iloc[-recent_n:]
    d_recent = diff_units[-recent_n:]
    c_recent = [TEAL if v > 0 else ORANGE if v < 0 else ZERO_GREY for v in d_recent]
    ax4.bar(x_recent, d_recent, width=0.58, color=c_recent, zorder=2)
    ax4.axhline(0, color="#6E7F7F", lw=0.8, zorder=3)
    ampl14 = max(float(np.abs(d_recent).max()), 1.0)
    ax4.set_ylim(-ampl14 * 1.75, ampl14 * 2.05)
    for xi, value in zip(x_recent, d_recent):
        offset = ampl14 * 0.10
        if value >= 0:
            ax4.text(xi, value + offset, f"{value:.2f}", ha="center", va="bottom",
                     fontsize=6.8, color="#445555", zorder=4)
        else:
            ax4.text(xi, value - offset, f"{value:.2f}", ha="center", va="top",
                     fontsize=6.8, color="#445555", zorder=4)
    recent_max_abs = float(np.abs(d_recent).max()) * 1e-8
    recent_over = int((np.abs(d_recent) * 1e-8 > float(res.tolerance)).sum())
    ax4.text(0.012, 0.965,
             f"{recent_n} 天最大 |差| = {recent_max_abs:.2e} 元\n"
             f"超阈值（{tol_text} 元）天数 = {recent_over} 天",
             transform=ax4.transAxes, ha="left", va="top",
             fontsize=8.2, color="#445555", linespacing=1.55, zorder=6,
             bbox=dict(boxstyle="round,pad=0.38", fc="white", ec="#E2ECEC",
                       lw=0.8, alpha=0.96))
    _legend(ax4, [Patch(facecolor=TEAL, label="实时 > 离线"),
                  Patch(facecolor=ORANGE, label="实时 < 离线")],
            "upper right", fontsize=7.8, handlelength=0.9)
    ax4.set_xticks(x_recent)
    ax4.set_xticklabels([t.strftime("%m-%d") for t in x_recent],
                        rotation=45, ha="right", fontsize=6.8)
    ax4.set_xlim(x_recent.iloc[0] - pd.Timedelta(hours=12),
                 x_recent.iloc[-1] + pd.Timedelta(hours=12))
    style_axes(ax4, f"最近 {recent_n} 天逐日差异 · 单位：1e-8 元")

    # ---------------- 页脚 ----------------
    footer_rule = (
        f"校验口径：① 两张表均 {res.expected_days} 天且日期一一对齐（实际 {res.days} 天）；"
        f"② 两边总额均 = {fmt_money(res.expected_total)} 元（容差 {tol_text} 元）；"
        f"③ 逐日最大 |实时 − 离线| = {res.max_abs_diff:.2e} 元 ≤ {tol_text} 元；"
        f"④ 差异天数 = {res.mismatch_days} 天。"
    )
    footer_source = (
        f"数据来源：MySQL {OFFLINE_DB}.{OFFLINE_TABLE}（order_date, gmv TEXT） × "
        f"{REALTIME_DB}.{REALTIME_TABLE}（dt, gmv DOUBLE）"
        f"　｜　{res.start:%Y-%m-%d} ~ {res.end:%Y-%m-%d}（{res.days} 天）"
        f"　｜　生成：stream/realtime_dashboard.py"
    )
    fig.text(0.055, 0.041, footer_rule, fontsize=8.0, color=GREY, ha="left", va="center")
    fig.text(0.055, 0.019, footer_source, fontsize=7.9, color=GREY, ha="left", va="center")

    # ---------------- 保存 & 自检 ----------------
    out_path = Path(out_path)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(out_path, facecolor=BG)
    plt.close(fig)

    info: dict = {"path": out_path}
    try:
        from PIL import Image

        with Image.open(out_path) as image:
            width, height = image.size
        info["width"], info["height"] = width, height
        if width < 1600 or height < 1000:
            raise RuntimeError(f"生成的 PNG 尺寸异常：{width}×{height} px（期望 ≥ 1600×1000）")
    except ImportError:
        info["width"] = info["height"] = None
    info["size_bytes"] = out_path.stat().st_size
    return info


def write_csv(daily: pd.DataFrame, csv_path: Path) -> Path:
    """导出按日对齐明细（可选，便于审计 / 复算）。"""
    csv_path = Path(csv_path)
    csv_path.parent.mkdir(parents=True, exist_ok=True)
    export = pd.DataFrame({
        "order_date": daily["order_date"],
        "offline_gmv": daily["offline_gmv"].map(lambda v: f"{v:.2f}"),
        "realtime_gmv": daily["realtime_gmv"].map(lambda v: f"{v:.9f}"),
        "diff_realtime_minus_offline": daily["diff"].map(lambda v: f"{v:.9e}"),
        "abs_diff": daily["abs_diff"].map(lambda v: f"{v:.9e}"),
        "within_tolerance": daily["within_tolerance"].map(lambda v: "yes" if bool(v) else "no"),
    })
    export.to_csv(csv_path, index=False, encoding="utf-8-sig")
    return csv_path


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------
def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="实时 vs 离线日 GMV 流批对账看板：校验 dw_ads.daily_gmv 与 rt_dw.ads_daily_gmv，生成 docs/rt_dashboard.png",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument("--out", default=None,
                        help="看板 PNG 输出路径（默认：仓库 docs/rt_dashboard.png；脚本在仓库外时为 "
                             f"{VM_REPO}/docs/rt_dashboard.png）")
    parser.add_argument("--csv", default=None,
                        help="可选：同时导出按日对齐明细 CSV 的路径（如 docs/rt_dashboard.csv）")
    parser.add_argument("--host", default=_env("MYSQL_HOST", DEFAULT_MYSQL_HOST),
                        help="MySQL 主机（可用环境变量 MYSQL_HOST）")
    parser.add_argument("--port", type=int, default=int(_env("MYSQL_PORT", str(DEFAULT_MYSQL_PORT))),
                        help="MySQL 端口（可用环境变量 MYSQL_PORT）")
    parser.add_argument("--user", default=_env("MYSQL_USER", DEFAULT_MYSQL_USER),
                        help="MySQL 用户（可用环境变量 MYSQL_USER）")
    parser.add_argument("--password", default=_env("MYSQL_PASSWORD", DEFAULT_MYSQL_PASSWORD),
                        help="MySQL 密码（可用环境变量 MYSQL_PASSWORD）")
    parser.add_argument("--expected-days", type=int, default=DEFAULT_EXPECTED_DAYS,
                        help="预期天数")
    parser.add_argument("--expected-total", default=DEFAULT_EXPECTED_TOTAL,
                        help="预期总额（元，离线/实时两边均需满足，容差见 --tolerance）")
    parser.add_argument("--tolerance", default=DEFAULT_TOLERANCE,
                        help="总额与逐日差异的容差（元）")
    parser.add_argument("--recent-days", type=int, default=DEFAULT_RECENT_DAYS,
                        help="最近 N 天差异面板展示的天数")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)

    try:
        expected_total = Decimal(str(args.expected_total))
        tolerance = Decimal(str(args.tolerance))
        if not expected_total.is_finite() or expected_total <= 0:
            raise InvalidOperation
        if not tolerance.is_finite() or tolerance <= 0:
            raise InvalidOperation
        if args.expected_days <= 0:
            raise InvalidOperation
    except (InvalidOperation, ValueError):
        print(f"[错误] 参数非法：--expected-days={args.expected_days} "
              f"--expected-total={args.expected_total} --tolerance={args.tolerance}",
              file=sys.stderr)
        return 1

    out_path = Path(args.out) if args.out else default_out_path()
    csv_path = Path(args.csv) if args.csv else None

    # [1/3] 读取
    print(f"[1/3] 读取 MySQL：{args.user}@{args.host}:{args.port}")
    print(f"      离线 {OFFLINE_DB}.{OFFLINE_TABLE} / 实时 {REALTIME_DB}.{REALTIME_TABLE}")
    try:
        engine = build_engine(args.host, args.port, args.user, args.password)
        offline, off_errors = load_daily(
            engine, OFFLINE_DB, OFFLINE_TABLE, "order_date", "gmv", "离线表")
        realtime, rt_errors = load_daily(
            engine, REALTIME_DB, REALTIME_TABLE, "dt", "gmv", "实时表")
        engine.dispose()
    except Exception as exc:  # 连接 / 查询 / 列缺失等
        print(f"[错误] 读取 MySQL 失败：{type(exc).__name__}: {exc}", file=sys.stderr)
        print("       请确认 mysql8 容器已启动、端口可达、库表存在（dw_ads.daily_gmv / rt_dw.ads_daily_gmv），"
              "以及账号密码（--host/--port/--user/--password 或 MYSQL_* 环境变量）",
              file=sys.stderr)
        return 2

    load_errors = off_errors + rt_errors
    print(f"      离线：{len(offline)} 行；实时：{len(realtime)} 行")

    # [2/3] 对账 + 校验
    print(f"[2/3] 对账校验（目标：{args.expected_days} 天 / 总额 {fmt_money(expected_total)} 元 / "
          f"容差 {fmt_plain_decimal(tolerance)} 元）")
    res = reconcile(offline, realtime, load_errors, args.expected_days,
                    expected_total, tolerance, args.recent_days)
    print_report(res, args)
    if not res.passed:
        return 1

    # [3/3] 看板
    print("[3/3] 生成看板 ...")
    try:
        info = render_dashboard(res, out_path)
    except Exception as exc:
        print(f"[错误] 生成看板失败：{type(exc).__name__}: {exc}", file=sys.stderr)
        return 3

    dims = (f"{info['width']}×{info['height']} px"
            if info.get("width") and info.get("height") else "尺寸未知")
    size_kb = info["size_bytes"] / 1024
    print(f"      PNG：{info['path']}（{dims}，{size_kb:,.1f} KB）")
    if info["size_bytes"] < 20_000:
        print(f"[错误] PNG 文件过小（{info['size_bytes']} 字节），疑似未正常渲染",
              file=sys.stderr)
        return 3

    if csv_path is not None:
        try:
            saved_csv = write_csv(res.daily, csv_path)
        except Exception as exc:
            print(f"[错误] 导出 CSV 失败：{type(exc).__name__}: {exc}", file=sys.stderr)
            return 3
        print(f"      CSV：{saved_csv}（{len(res.daily)} 行）")

    print("完成：校验通过，看板已生成。")
    return 0


if __name__ == "__main__":
    sys.exit(main())
