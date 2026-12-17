"""FastAPI 服务：把自然语言取数包成 /ask 接口。

启动：
    cd ai
    source ~/.text2sql_env
    uvicorn app:app --host 0.0.0.0 --port 8000
"""
from typing import Literal

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

import service

app = FastAPI(title="Text2SQL 取数服务", version="1.0.0")


class AskRequest(BaseModel):
    question: str = Field(..., min_length=1, description="中文取数问题")
    source: Literal["auto", "offline", "realtime", "compare"] = Field(
        "auto", description="auto / offline / realtime / compare"
    )


@app.get("/health")
def health():
    return {"status": "ok"}


@app.post("/ask")
def ask(req: AskRequest):
    try:
        return service.ask(req.question.strip(), req.source)
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    except Exception as e:  # LLM/网络/连接异常
        raise HTTPException(status_code=500, detail=f"{type(e).__name__}: {e}")


if __name__ == "__main__":
    import uvicorn

    uvicorn.run("app:app", host="0.0.0.0", port=8000)
