from db import connect
from schema_desc import describe
from llm import analyze
from runner import run
from check import check
from eval import CASES

con = connect(verbose=False)
schema = describe(con)
ok, skip, fail = 0, 0, []

for c in CASES:
    q, how = c["q"], c["how"]
    res = analyze(schema, q)
    r = run(con, res["sql"])
    if not r[0]:
        fail.append((q, "执行失败", r[4], res["sql"]))
        print(f"✗ {q}   执行失败")
        continue
    rows = r[2]
    got = sum(float(x[-1]) for x in rows) if how == "sum" else (rows[0][0] if rows else None)

    if c["expect"] is None:
        skip += 1
        print(f"— {q}   待填期望值，实际={got}")
        continue

    tol = c.get("tol", 0)
    if how == "first":
        passed = str(got) == str(c["expect"])
    elif got is None:
        passed = False
    else:
        passed = abs(float(got) - float(c["expect"])) <= tol

    issues = check(res["sql"], r[1], rows)
    if passed:
        ok += 1
        print(f"✓ {q}")
    else:
        fail.append((q, f"期望 {c['expect']}  实际 {got}", "; ".join(issues) or "无", res["sql"]))
        print(f"✗ {q}   期望={c['expect']}  实际={got}")

total = ok + len(fail)
print(f"\n准确率 {ok}/{total} = {ok/total:.0%}   待填 {skip} 条")
for q, why, issues, sql in fail:
    print(f"\n✗ {q}\n   {why}\n   校验：{issues}\n   SQL：{sql}")
