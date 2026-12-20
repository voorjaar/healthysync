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

import json
import logging
import os
import urllib.parse
import uuid
from datetime import UTC, date, datetime
from pathlib import Path
from typing import TypedDict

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
    # 手录标注（派单 5）：health-data 响应注入 manual_entry_dates 字段——只加字段，
    # 既有字段原样透传；注入失败（解析/DB）时按原文返回，不影响主数据。
    if path == "health-data" and upstream.status_code == 200 and PSYCOPG_DSN:
        try:
            data = json.loads(upstream.content)
            if isinstance(data, dict):
                data["manual_entry_dates"] = _manual_entry_dates(
                    data.get("workspace_id") or "", str(request.url.query))
            return JSONResponse(data)
        except Exception as exc:
            logger.warning("manual_entry_dates 注入失败，按原文返回：%s", exc)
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


# ================================================================
# 手动录入（派单 5，spec-v2 §3）：POST /api/dashboard/entry
# 手录数据与 Apple 同步数据同源同权：以 device_id="manual-entry" 写入
# health_metrics，走同一 digest 管道（api 的 summarize_metric_items 按
# (local_date,type,unit) 跨设备合并）；唯一区别是来源标注：转发
# health-data 时由代理层注入 manual_entry_dates 字段（只加字段，
# 既有字段原样透传）。不改 api、不改表结构：
# - 落库口径对齐后端 local_date_for 与 digest 窗口过滤（start_at>=from
#   且 end_at<=to，两侧都是 00:00）：sync_batches.timezone 固定 "UTC"，
#   start_at=end_at=录入日 00:00 UTC，这样 local_date＝录入日且恒在窗口内；
# - unit 用与 agent 落库相同词表（睡眠 seconds、水 mL 等），表单值按
#   FORM_SPECS 的 mult 换算；
# - 每条录入自建一个 sync_batch（export_id=uuid4，source="manual-entry"，
#   metrics_count=1），满足 health_metrics.export_id 复合外键。
# ================================================================

MANUAL_DEVICE_ID = "manual-entry"
MANUAL_SOURCE = "manual-entry"

class _FormSpec(TypedDict):
    """单类指标的表单规格：min/max/dec 为显示单位，store_unit/mult 为落库口径。"""
    name: str
    unit: str
    min: float
    max: float
    dec: int
    store_unit: str
    mult: float


# 表单 8 类指标（spec-v2 §3.3 范围校验表照抄）。min/max/dec 为表单显示单位；
# store_unit/mult 为落库口径（与 agent 落库词表一致，服务端校验＋换算，不只信前端）。
FORM_SPECS: dict[str, _FormSpec] = {
    "step_count":          {"name": "步数",     "unit": "步",   "min": 0,  "max": 100000, "dec": 0, "store_unit": "count",     "mult": 1},
    "sleep_analysis":      {"name": "睡眠",     "unit": "小时", "min": 0,  "max": 24,     "dec": 1, "store_unit": "seconds",   "mult": 3600},
    "body_mass":           {"name": "体重",     "unit": "kg",   "min": 20, "max": 300,    "dec": 1, "store_unit": "kg",        "mult": 1},
    "body_fat_percentage": {"name": "体脂率",   "unit": "%",    "min": 1,  "max": 75,     "dec": 1, "store_unit": "percent",   "mult": 1},
    "resting_heart_rate":  {"name": "静息心率", "unit": "bpm",  "min": 20, "max": 200,    "dec": 0, "store_unit": "count/min", "mult": 1},
    "hrv_sdnn":            {"name": "HRV",      "unit": "ms",   "min": 5,  "max": 300,    "dec": 0, "store_unit": "ms",        "mult": 1},
    "active_energy":       {"name": "活动能量", "unit": "kcal", "min": 0,  "max": 5000,   "dec": 0, "store_unit": "kcal",      "mult": 1},
    "water":               {"name": "饮水量",   "unit": "L",    "min": 0,  "max": 10,     "dec": 1, "store_unit": "mL",        "mult": 1000},
}


def _resolve_workspace(conn, workspace_id: str) -> str:
    """workspace_id 缺省时退到最近同步批次所在 workspace（仪表盘活跃工作区）。"""
    if workspace_id:
        return workspace_id
    row = conn.execute(
        "SELECT workspace_id FROM sync_batches ORDER BY received_at DESC LIMIT 1"
    ).fetchone()
    return row[0] if row else "self_hosted"


@app.post("/api/dashboard/entry")
async def create_entry(request: Request) -> JSONResponse:
    """手动录入写入：服务端校验（不只信前端）→ 落库。

    请求体：{type, date, value, note?, workspace_id?}
    - type 必为 FORM_SPECS 八类之一；date 为 YYYY-MM-DD 且不晚于今天；
    - value 为显示单位范围内数字（越界 400 带错误体）；note 可选 ≤50 字。
    """
    if not PSYCOPG_DSN:
        raise HTTPException(status_code=503, detail="DATABASE_URL not configured")
    try:
        body = await request.json()
    except Exception as exc:
        raise HTTPException(status_code=400, detail="body must be JSON") from exc
    if not isinstance(body, dict):
        raise HTTPException(status_code=400, detail="body must be a JSON object")

    typ = body.get("type")
    spec = FORM_SPECS.get(typ) if isinstance(typ, str) else None
    if spec is None:
        raise HTTPException(status_code=400, detail=f"unknown metric type: {typ!r}")
    date_str = body.get("date")
    if not isinstance(date_str, str):
        raise HTTPException(status_code=400, detail="date is required (YYYY-MM-DD)")
    try:
        entry_date = date.fromisoformat(date_str)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=f"invalid date: {date_str!r}") from exc
    if entry_date > date.today():
        raise HTTPException(status_code=400, detail="date must not be in the future")
    raw_val = body.get("value")
    if isinstance(raw_val, bool) or not isinstance(raw_val, (int, float)):
        raise HTTPException(status_code=400, detail="value is required (number)")
    val = float(raw_val)
    if not (float(spec["min"]) <= val <= float(spec["max"])):
        raise HTTPException(
            status_code=400,
            detail=f"{spec['name']}应在 {spec['min']}–{spec['max']}{spec['unit']} 之间",
        )
    note = body.get("note") or ""
    if not isinstance(note, str):
        raise HTTPException(status_code=400, detail="note must be a string")
    note = note.strip()
    if len(note) > 50:
        raise HTTPException(status_code=400, detail="note must be at most 50 characters")
    workspace_id = body.get("workspace_id") or ""
    if not isinstance(workspace_id, str):
        raise HTTPException(status_code=400, detail="workspace_id must be a string")

    now = datetime.now(UTC)
    start_at = datetime(entry_date.year, entry_date.month, entry_date.day, tzinfo=UTC)
    stored = round(val * float(spec["mult"]), int(spec["dec"]))
    export_id = str(uuid.uuid4())
    metric_id = str(uuid.uuid4())
    metadata: dict[str, object] = {"manual": True}
    if note:
        metadata["note"] = note

    try:
        with psycopg.connect(PSYCOPG_DSN) as conn:
            ws = _resolve_workspace(conn, workspace_id)
            if conn.execute("SELECT 1 FROM workspaces WHERE id=%s", (ws,)).fetchone() is None:
                raise HTTPException(status_code=400, detail=f"unknown workspace: {ws!r}")
            with conn.transaction():
                # 设备注册（镜像后端 upsert_device / upsert_workspace_device 语义）
                conn.execute(
                    "INSERT INTO devices(device_id, first_seen_at, last_seen_at, app_version)"
                    " VALUES(%s,%s,%s,NULL)"
                    " ON CONFLICT (device_id) DO UPDATE SET last_seen_at=EXCLUDED.last_seen_at",
                    (MANUAL_DEVICE_ID, now, now),
                )
                conn.execute(
                    "INSERT INTO workspace_devices(workspace_id, device_id, created_at, last_seen_at, label)"
                    " VALUES(%s,%s,%s,%s,NULL)"
                    " ON CONFLICT (workspace_id, device_id) DO UPDATE SET last_seen_at=EXCLUDED.last_seen_at",
                    (ws, MANUAL_DEVICE_ID, now, now),
                )
                # 每条录入自建 sync_batch：满足 export_id 复合外键，免动表结构
                conn.execute(
                    "INSERT INTO sync_batches(workspace_id, export_id, device_id, generated_at,"
                    " received_at, schema_version, timezone, source, date_range_start, date_range_end,"
                    " metrics_count, workouts_count)"
                    " VALUES(%s,%s,%s,%s,%s,2,'UTC',%s,%s,%s,1,0)",
                    (ws, export_id, MANUAL_DEVICE_ID, now, now, MANUAL_SOURCE, start_at, start_at),
                )
                conn.execute(
                    "INSERT INTO health_metrics(workspace_id, device_id, id, type, value, unit,"
                    " start_at, end_at, source_name, source_bundle_id, metadata, export_id)"
                    " VALUES(%s,%s,%s,%s,%s,%s,%s,%s,%s,NULL,%s::jsonb,%s)",
                    (ws, MANUAL_DEVICE_ID, metric_id, typ, stored, spec["store_unit"],
                     start_at, start_at, MANUAL_SOURCE,
                     json.dumps(metadata, ensure_ascii=False), export_id),
                )
    except psycopg.Error as exc:
        logger.warning("手动录入落库失败：%s", exc)
        raise HTTPException(status_code=502, detail=f"database error: {exc}") from exc

    logger.info(
        "手动录入入库：%s %s=%s%s %s（workspace %s，export %s…）",
        spec["name"], typ, val, spec["unit"], date_str, ws, export_id[:8],
    )
    return JSONResponse({
        "ok": True, "id": metric_id, "export_id": export_id,
        "type": typ, "local_date": date_str, "value": val, "unit": spec["unit"],
    })


def _manual_entry_dates(workspace_id: str, query: str) -> list[dict[str, str]]:
    """窗口内手录 (type, local_date) 对——供前端空心点/badge 标注（spec-v2 §3.5）。

    口径与 digest 窗口过滤一致（start_at>=from 且 end_at<=to，两侧 00:00）；
    手录行 start_at=end_at=录入日 00:00 UTC，AT TIME ZONE 'UTC' 即录入日。
    """
    params = dict(urllib.parse.parse_qsl(query))
    conds = [psql.SQL("hm.device_id = %s"), psql.SQL("hm.workspace_id = %s")]
    args: list[object] = [MANUAL_DEVICE_ID, workspace_id]
    if params.get("from"):
        conds.append(psql.SQL("hm.start_at >= %s::timestamptz"))
        args.append(params["from"])
    if params.get("to"):
        conds.append(psql.SQL("hm.end_at <= %s::timestamptz"))
        args.append(params["to"])
    stmt = psql.Composed([
        psql.SQL("SELECT DISTINCT hm.type, (hm.start_at AT TIME ZONE 'UTC')::date::text"
                 " FROM health_metrics hm WHERE "),
        psql.SQL(" AND ").join(conds),
        psql.SQL(" ORDER BY 1, 2"),
    ])
    with psycopg.connect(PSYCOPG_DSN) as conn:
        rows = conn.execute(stmt, args).fetchall()
    return [{"type": r[0], "local_date": r[1]} for r in rows]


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
