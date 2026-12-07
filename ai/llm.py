"""调大模型：把问题翻译成 SQL，并要求它自报对歧义的理解。"""
import json
import os
import re
from openai import OpenAI

API_KEY = os.getenv("LLM_API_KEY", "")
BASE_URL = os.getenv("LLM_BASE_URL", "https://api.deepseek.com/v1")
MODEL = os.getenv("LLM_MODEL", "deepseek-chat")

PROMPT = """你是数据仓库的 SQL 专家。根据表结构，把用户的问题翻译成一条 DuckDB SQL。

{schema}

输出严格的 JSON，不要 markdown 代码块，格式：
{{"assumption": "你对问题中歧义处的理解，一句话；没有歧义就填空字符串", "sql": "一条 DuckDB SQL，写成单行"}}

要求：
1. 字段名必须来自上面列出的表。
2. 严格按「业务口径」计算 GMV、订单数、用户数。
3. 涉及时间时用数据范围判断，不要编造超出范围的日期。
4. 凡是「最好/最近/平均/上个月」这类含糊词，必须在 assumption 里写明你按什么算。

问题：{question}
"""


def _clean(s: str) -> str:
    s = s.strip()
    s = re.sub(r"^```(?:json)?\s*", "", s, flags=re.I)
    s = re.sub(r"\s*```$", "", s)
    return s.strip()


def analyze(schema: str, question: str) -> dict:
    """返回 {"assumption": str, "sql": str}。解析失败时 sql 兜底为原始文本。"""
    if not API_KEY:
        raise RuntimeError("没读到 LLM_API_KEY")
    client = OpenAI(api_key=API_KEY, base_url=BASE_URL)
    resp = client.chat.completions.create(
        model=MODEL,
        messages=[{"role": "user", "content": PROMPT.format(schema=schema, question=question)}],
        temperature=0,
    )
    raw = _clean(resp.choices[0].message.content)
    try:
        data = json.loads(raw)
        return {"assumption": data.get("assumption", ""), "sql": data.get("sql", "")}
    except json.JSONDecodeError:
        return {"assumption": "（模型没按 JSON 返回，以下为原文）", "sql": raw}


# 兼容旧接口
def generate_sql(schema: str, question: str) -> str:
    return analyze(schema, question)["sql"]
