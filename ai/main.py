"""命令行入口：输入中文问题 → 模型生成 SQL + 假设 → 执行 → 结果。

用法：python main.py "问题"     单次问答
      python main.py            交互模式
"""
import sys
from db import connect
from schema_desc import describe
from llm import analyze
from runner import run, show
from check import check, report


def ask(con, schema, question):
    print(f"\n问：{question}")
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
    schema = describe(con)
    if len(sys.argv) > 1:
        ask(con, schema, " ".join(sys.argv[1:]))
    else:
        while True:
            q = input("\n问题（直接回车退出）：").strip()
            if not q:
                break
            ask(con, schema, q)
