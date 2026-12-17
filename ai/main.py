"""命令行入口：问题 → 路由选表 → 生成 SQL + 假设 → 执行 → 校验。

用法：
    python main.py "各品类的 GMV 是多少"
    python main.py --source realtime "各品类的 GMV 是多少"
    python main.py --source compare "各品类的 GMV 是多少"
    python main.py                 # 交互模式
"""
import argparse

from check import report
from runner import show
from service import ask

SOURCES = ["auto", "offline", "realtime", "compare"]


def _show_side(side):
    show((side["ok"], side["columns"], [tuple(r) for r in side["rows"]],
          side["elapsed_ms"], side["error"]))
    if side["ok"]:
        report(side["validation"])


def print_result(res):
    print(f"\n问　：{res['question']}")
    if res["source"] == "compare":
        print(f"模式：离线 vs 实时对比　路由：{', '.join(res['routed_tables'])}"
              f"　（prompt {res['prompt_chars']} 字符）")
        if res.get("assumption"):
            print(f"假设：{res['assumption']}")
        print(f"SQL ：{res['sql']}")
        for label, key in (("离线", "offline"), ("实时", "realtime")):
            print(f"\n--- {label} ---")
            _show_side(res[key])
        print(f"\n两边一致：{'✓ 是' if res['consistent'] else '✗ 否'}")
        return
    print(f"数据源：{res['source']}　路由：{', '.join(res['routed_tables'])}"
          f"　（prompt {res['prompt_chars']} 字符）")
    if res.get("assumption"):
        print(f"假设：{res['assumption']}")
    print(f"SQL ：{res['sql']}\n")
    _show_side(res)


def main():
    parser = argparse.ArgumentParser(description="自然语言取数（Text2SQL）")
    parser.add_argument("--source", default="auto", choices=SOURCES,
                        help="auto/offline/realtime/compare")
    parser.add_argument("question", nargs="*")
    args = parser.parse_args()

    if args.question:
        print_result(ask(" ".join(args.question), args.source))
        return

    while True:
        q = input("\n问题（直接回车退出）：").strip()
        if not q:
            break
        try:
            print_result(ask(q, args.source))
        except Exception as e:
            print(f"[失败] {type(e).__name__}: {e}")


if __name__ == "__main__":
    main()
