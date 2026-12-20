"""HealthSync 仪表盘同源代理。

职责（对应派单第 3 条）：
1. 静态托管 dashboard/index.html（单文件前端，无构建步骤）；
2. 把 /api/agent/* 转发到后端 api 服务，并在代理层注入 agent token——
   浏览器与打包产物里永远不出现 token 值；
3. 提供 /api/dashboard/synthetic-daily：直连数据库汇总合成设备
   （device_id=synthetic-smoke-test）的逐日逐类型贡献，供前端在
   「剔除合成行」开关打开时从日汇总中扣减（digest 的
   metric_daily_summaries 不带 device_id，只能由代理层补这块信息）；
4. /ready 供容器 healthcheck 使用。

鉴权语义：/api/agent/* 只认 agent token。客户端若自带 Authorization
头且与 AGENT_TOKEN 不一致（例如拿 API_TOKEN 来打），一律 403；
不带或带正确值时由代理注入 Bearer AGENT_TOKEN 转发。

环境变量：
- AGENT_TOKEN           必填，agent 只读 token（注入转发用）；
- DATABASE_URL          选填，postgresql:// 或 postgresql+psycopg:// 均可，
                        缺失时 synthetic-daily 返回 503；
- API_BASE_URL          选填，默认 http://api:8080（compose 网络内）；
- SYNTHETIC_DEVICE_IDS  选填，逗号分隔，默认 synthetic-smoke-test。
"""

from __future__ import annotations

import logging
import os
from pathlib import Path

import httpx
import psycopg
from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.responses import FileResponse, JSONResponse

logger = logging.getLogger("healthsync-dashboard-proxy")
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)

AGENT_TOKEN = os.environ.get("AGENT_TOKEN", "")
API_BASE_URL = os.environ.get("API_BASE_URL", "http://api:8080").rstrip("/")
DATABASE_URL = os.environ.get("DATABASE_URL", "")
# 去掉 SQLAlchemy 方言后缀，psycopg 直连只需要裸 DSN。
PSYCOPG_DSN = DATABASE_URL.replace("postgresql+psycopg://", "postgresql://", 1)
SYNTHETIC_DEVICE_IDS = [
    s.strip()
    for s in os.environ.get("SYNTHETIC_DEVICE_IDS", "synthetic-smoke-test").split(",")
    if s.strip()
]

STATIC_DIR = Path(__file__).resolve().parent

app = FastAPI(title="HealthSync Dashboard Proxy", version="1.0.0")
_client = httpx.AsyncClient(timeout=httpx.Timeout(10.0, connect=5.0))


@app.on_event("startup")
async def _startup() -> None:
    if not AGENT_TOKEN:
        logger.warning("AGENT_TOKEN 未设置，/api/agent/* 转发将被后端拒绝")
    logger.info(
        "代理启动：上游 %s，合成设备 %s，数据库 %s",
        API_BASE_URL,
        SYNTHETIC_DEVICE_IDS,
        "已配置" if PSYCOPG_DSN else "未配置",
    )


@app.get("/ready")
async def ready() -> JSONResponse:
    """容器健康检查：只证明代理自身存活；api 是否可达由前端错误态兜底。"""
    return JSONResponse({"status": "ok"})


@app.get("/")
async def index() -> FileResponse:
    return FileResponse(STATIC_DIR / "index.html", media_type="text/html")


@app.api_route("/api/agent/{path:path}", methods=["GET"])
async def proxy_agent(path: str, request: Request) -> Response:
    """把 /api/agent/* 原样转发到后端，token 只在代理层注入。"""
    auth = request.headers.get("authorization", "")
    expected = f"Bearer {AGENT_TOKEN}"
    if auth and auth != expected:
        # 客户端自带的不是 agent token（例如 API_TOKEN）：按约定 403，不转发。
        raise HTTPException(status_code=403, detail="only the agent token is accepted here")
    url = f"{API_BASE_URL}/api/agent/{path}"
    logger.info("转发 GET %s?%s", url, request.url.query)
    try:
        upstream = await _client.get(
            url,
            params=dict(request.query_params),
            headers={"Authorization": expected},
        )
    except httpx.HTTPError as exc:
        logger.warning("上游不可达：%s（%s）", url, exc)
        raise HTTPException(status_code=502, detail=f"upstream unreachable: {exc}") from exc
    return Response(
        content=upstream.content,
        status_code=upstream.status_code,
        media_type=upstream.headers.get("content-type", "application/json"),
    )


@app.get("/api/dashboard/synthetic-daily")
async def synthetic_daily(request: Request) -> JSONResponse:
    """合成设备的逐日逐类型贡献，供前端扣减日汇总。

    返回 items[]：{local_date, type, sample_count, total_value}。
    local_date 的计算与后端 local_date_for 一致：按该批次上报的时区换算。
    """
    if not PSYCOPG_DSN:
        raise HTTPException(status_code=503, detail="DATABASE_URL not configured")
    date_from = request.query_params.get("from", "")
    date_to = request.query_params.get("to", "")
    workspace_id = request.query_params.get("workspace_id", "")
    try:
        with psycopg.connect(PSYCOPG_DSN) as conn:
            rows = conn.execute(
                """
                SELECT (hm.start_at AT TIME ZONE sb.timezone)::date::text AS local_date,
                       hm.type,
                       count(*)  AS sample_count,
                       sum(hm.value) AS total_value
                  FROM health_metrics hm
                  JOIN sync_batches sb
                    ON sb.workspace_id = hm.workspace_id
                   AND sb.export_id = hm.export_id
                 WHERE hm.device_id = ANY(%s)
                   AND (%s = '' OR hm.workspace_id = %s)
                   AND (%s = '' OR hm.start_at >= %s::timestamptz)
                   AND (%s = '' OR hm.start_at < (%s::date + 1))
              GROUP BY 1, 2
              ORDER BY 1, 2
                """,
                (SYNTHETIC_DEVICE_IDS, date_from, workspace_id, date_from, date_from, date_to, date_to),
            ).fetchall()
    except psycopg.Error as exc:
        logger.warning("合成日汇总查询失败：%s", exc)
        raise HTTPException(status_code=502, detail=f"database error: {exc}") from exc
    items = [
        {
            "local_date": r[0],
            "type": r[1],
            "sample_count": int(r[2]),
            "total_value": float(r[3]),
        }
        for r in rows
    ]
    logger.info("合成日汇总：%s %s..%s 命中 %s 组", workspace_id or "-", date_from, date_to, len(items))
    return JSONResponse({"items": items})
