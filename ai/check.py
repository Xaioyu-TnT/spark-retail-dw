"""结果校验：用数据断言的思路，检查模型生成的 SQL 结果是否可信。

对应关系：
  完整性 → 结果不能为空
  唯一性 → 分组的每一行不能重复
  有效性 → 金额非负、量级不能超过全盘
  时效性 → SQL 里的日期必须落在数据范围内
  一致性 → 分组之和应等于全量总额
"""
import re

TOTAL_GMV = 931323579.76          # 全量 90 天 GMV，量级基准
DATE_MIN, DATE_MAX = "2026-01-01", "2026-03-31"
ALLOW_MAX = "2026-04-01"   # 容忍 order_date < DATE '2026-04-01' 这种开区间上界

# 这些列名像“度量值”，不应当作分组键；其余列参与分组键唯一性检查。
_METRIC_TOKENS = ("gmv", "amount", "sum", "count", "cnt", "qty", "quantity",
                  "ratio", "pct", "avg", "total", "uv")


def _group_key_indices(cols):
    return [i for i, c in enumerate(cols)
            if not any(tok in str(c).lower() for tok in _METRIC_TOKENS)]


def check(sql, cols, rows):
    """返回问题列表。空列表表示全部通过。"""
    issues = []

    # 完整性
    if not rows:
        issues.append("完整性：结果为空，检查时间范围或过滤条件")

    # 唯一性：分组结果里，同一组只能出现一行（度量列不计入分组键）
    if rows:
        key_idx = _group_key_indices(cols)
        if key_idx:
            keys = [tuple(row[i] for i in key_idx) for row in rows]
            if len(keys) != len(set(keys)):
                issues.append("唯一性：结果中存在重复的分组键")

    # 有效性：NULL / 负数
    if any(v is None for r in rows for v in r):
        issues.append("有效性：结果中含 NULL")
    for i, c in enumerate(cols):
        neg = [r[i] for r in rows if isinstance(r[i], (int, float)) and r[i] < 0]
        if neg:
            issues.append(f"有效性：列 {c} 出现负数（{neg[0]}）")

    # 有效性：量级
    nums = [v for r in rows for v in r if isinstance(v, float)]
    if nums and max(nums) > TOTAL_GMV * 1.01:
        issues.append(f"有效性：最大值 {max(nums):,.2f} 超过全量 GMV {TOTAL_GMV:,.2f}，口径可疑")

    # 一致性：分组求和
    if len(cols) == 2 and len(rows) > 1 and "gmv" in " ".join(cols).lower():
        s = sum(float(r[1]) for r in rows)
        dev = abs(s - TOTAL_GMV) / TOTAL_GMV
        if dev > 0.01:
            issues.append(f"一致性：分组之和 {s:,.2f} 与全量 {TOTAL_GMV:,.2f} 偏差 {dev:.1%}")

    # 时效性：日期字面量
    for d in re.findall(r"'?(20\d{2}-\d{2}-\d{2})'?", sql):
        if not (DATE_MIN <= d <= ALLOW_MAX):
            issues.append(f"时效性：SQL 里的日期 {d} 超出数据范围 {DATE_MIN}~{DATE_MAX}")

    return issues


def report(issues):
    if not issues:
        print("校验：✓ 全部通过")
        return
    print(f"校验：⚠ 发现 {len(issues)} 个可疑点")
    for i in issues:
        print(f"   · {i}")
