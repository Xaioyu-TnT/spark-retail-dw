"""命令行入口：问题 → 路由选表 → 生成 SQL + 假设 → 执行 → 校验。"""
import sys
from db import connect
from schema_desc import describe
from router import route
from llm import analyze
from runner import run, show
from check import check, report


def ask(con, question):
    tables = route(question)
    schema = describe(con, tables)
    print(f"\n问　：{question}")
    print(f"路由：{', '.join(tables)}   （prompt {len(schema)} 字符）")

    res = analyze(schema, question)
    if res.get("assumption"):
        print(f"假设：{res['assumption']}")
    print(f"SQL ：{res['sql']}\n")

    r = run(con, res["sql"])
    show(r)
    if r[0]:
        report(check(res["sql"], r[1], r[2]))


if __name__ == "__main__":
    con = connect(verbose=False)
    full = len(describe(con))
    if len(sys.argv) > 1:
        ask(con, " ".join(sys.argv[1:]))
    else:
        print(f"（全量 schema 是 {full} 字符，路由后按需裁剪）")
        while True:
            q = input("\n问题（直接回车退出）：").strip()
            if not q:
                break
            ask(con, q)
