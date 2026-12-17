"""同一句问题、同一条 LLM SQL，分别在离线/实时两个数据源执行并验证一致。

10 道题有确定期望值（eval.py）；这里额外要求：offline 与 realtime 的结果相同。
"""
from check import check
from db import connect
from eval import CASES
from llm import analyze
from runner import run
from schema_desc import describe


def value_of(rows, how):
    if not rows:
        return None
    return sum(float(r[-1]) for r in rows) if how == "sum" else rows[0][0]


def passed(got, expect, tol):
    if got is None:
        return False
    if isinstance(expect, str):
        return str(got) == str(expect)
    return abs(float(got) - float(expect)) <= tol


def same(a, b):
    """两边结果一致（金额允许 1 分钱的浮点误差；字符串要完全相同）。"""
    if isinstance(a, str) or isinstance(b, str):
        return str(a) == str(b)
    if a is None or b is None:
        return a is b
    return abs(float(a) - float(b)) <= 0.01


def main():
    con_off = connect("offline", verbose=False)
    con_rt = connect("realtime", verbose=False)
    schema = describe(con_off)
    ok = 0
    failures = []

    for case in CASES:
        q, how = case["q"], case["how"]
        res = analyze(schema, q)
        sql = res["sql"]
        r_off = run(con_off, sql)
        r_rt = run(con_rt, sql)
        got_off = value_of(r_off[2], how) if r_off[0] else None
        got_rt = value_of(r_rt[2], how) if r_rt[0] else None
        good = passed(got_off, case["expect"], case.get("tol", 0)) and \
               passed(got_rt, case["expect"], case.get("tol", 0)) and \
               same(got_off, got_rt)
        if good:
            ok += 1
            print(f"✓ {q}")
        else:
            failures.append((q, got_off, got_rt, case["expect"], sql,
                             check(sql, r_off[1], r_off[2]),
                             check(sql, r_rt[1], r_rt[2])))
            print(f"✗ {q}  offline={got_off} realtime={got_rt} expect={case['expect']}")

    print(f"\n同一 SQL 双边通过 {ok}/{len(CASES)}")
    for q, off, rt, exp, sql, ioff, irt in failures:
        print(f"\n✗ {q}\n  offline={off} realtime={rt} expect={exp}\n  SQL={sql}\n  offline校验={ioff}\n  realtime校验={irt}")


if __name__ == "__main__":
    main()
