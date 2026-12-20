"""HealthSync 仪表盘同源代理（单端口入口，2026-12-20 晚改）。

拓扑（派单 2 方案 B）：本代理是 LAN 唯一对外入口（8080），api 收进容器内部端口
不再对外发布。职责：
1. 静态托管 dashboard/index.html（单文件前端，无构建步骤）；
2. 把 /api/agent/* 转发到后端 api 服务，并在代理层注入 agent token——
   浏览器与打包产物里永远不出现 token 值；客户端自带非 agent token 的
   Authorization（如 API_TOKEN）一律 403，既有口径不变；
3. /ready 转发到 api 的 /ready（保留 monitor 巡检语义：验 api＋db 存活）；
4. 其余一切路径（含 iPhone 上传 /api/apple-health/* 等）原样反代到 api，
   方法/头/体/查询串不动，既有路径语义（含 403/401 口径）零改动；
5. /api/dashboard/synthetic-daily：直连数据库汇总合成设备
   （device_id=synthetic-smoke-test）的逐日逐类型贡献，供前端在
   「剔除合成行」开关打开时从日汇总中扣减（digest 的
   metric_daily_summaries 不带 device_id，只能由代理层补这块信息）。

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
from psycopg import sql as psql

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

app = FastAPI(title="HealthSync Dashboard Proxy", version="1.1.1")
# 反代要兼容 iPhone 上传（可能数 MB）：读/写超时放宽，连接超时保持短。
_client = httpx.AsyncClient(timeout=httpx.Timeout(120.0, connect=5.0))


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
async def ready() -> Response:
    """转发 api 的 /ready（含 DB 探测），保留 monitor 巡检第 98 行的语义。

    api 不可达时返回 502，web 容器 healthcheck 随之变 unhealthy——如实反映。
    """
    return await _forward("GET", "/ready", request_headers={}, body=b"", query="")


async def _forward(
    method: str,
    path: str,
    *,
    request_headers: dict[str, str],
    body: bytes,
    query: str,
    extra_headers: dict[str, str] | None = None,
) -> Response:
    """把请求原样反代到 api；逐跳头（host/content-length）由 httpx 重算。"""
    url = API_BASE_URL + path
    headers = {
        k: v
        for k, v in request_headers.items()
        if k.lower() not in ("host", "content-length")
    }
    if extra_headers:
        headers.update(extra_headers)
    logger.info("反代 %s %s?%s", method, url, query)
    try:
        upstream = await _client.request(
            method,
            url,
            params=query if query else None,
            headers=headers,
            content=body if body else None,
        )
    except httpx.HTTPError as exc:
        logger.warning("上游不可达：%s %s（%s）", method, url, exc)
        raise HTTPException(status_code=502, detail=f"upstream unreachable: {exc}") from exc
    return Response(
        content=upstream.content,
        status_code=upstream.status_code,
        media_type=upstream.headers.get("content-type", "application/json"),
    )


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
    from/to/workspace_id 均可选：缺省时对应条件不参与过滤。
    """
    if not PSYCOPG_DSN:
        raise HTTPException(status_code=503, detail="DATABASE_URL not configured")
    date_from = request.query_params.get("from", "")
    date_to = request.query_params.get("to", "")
    workspace_id = request.query_params.get("workspace_id", "")
    # 动态拼 WHERE：日期条件只在 from/to 非空时加入。原实现全部用
    # (%s='' OR …) 守卫，但 Postgres 不保证 OR 短路，''::timestamptz 会直接
    # 报错（502）；且 workspace 守卫的第一个占位符曾误映射到 date_from，
    # 导致不带 workspace_id 时守卫恒假、静默返回 0 组。
    # 用 psycopg.sql 组合查询：条件片段是固定白名单，用户输入全走 %s 参数。
    conds = [
        psql.SQL("hm.device_id = ANY(%s)"),
        psql.SQL("(%s = '' OR hm.workspace_id = %s)"),
    ]
    args: list[object] = [SYNTHETIC_DEVICE_IDS, workspace_id, workspace_id]
    if date_from:
        conds.append(psql.SQL("hm.start_at >= %s::timestamptz"))
        args.append(date_from)
    if date_to:
        conds.append(psql.SQL("hm.start_at < (%s::date + 1)"))
        args.append(date_to)
    query = psql.Composed(
        [
            psql.SQL(
                "SELECT (hm.start_at AT TIME ZONE sb.timezone)::date::text AS local_date,"
                " hm.type,"
                " count(*) AS sample_count,"
                " sum(hm.value) AS total_value"
                " FROM health_metrics hm"
                " JOIN sync_batches sb"
                " ON sb.workspace_id = hm.workspace_id"
                " AND sb.export_id = hm.export_id"
                " WHERE "
            ),
            psql.SQL(" AND ").join(conds),
            psql.SQL(" GROUP BY 1, 2 ORDER BY 1, 2"),
        ]
    )
    try:
        with psycopg.connect(PSYCOPG_DSN) as conn:
            rows = conn.execute(query, args).fetchall()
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


# 兜底反代：除上面已注册的路由（/、/ready、/api/agent/*、/api/dashboard/*）外，
# 一切路径原样转发给 api（iPhone 上传 /api/apple-health/*、/api/hosted/*、
# /docs 等）。注册顺序在后，Starlette 按注册序匹配，专属路由优先。
@app.api_route(
    "/{path:path}",
    methods=["GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS"],
)
async def proxy_catchall(path: str, request: Request) -> Response:
    body = await request.body()
    return await _forward(
        request.method,
        "/" + path,
        request_headers=dict(request.headers),
        body=body,
        query=str(request.url.query),
    )
