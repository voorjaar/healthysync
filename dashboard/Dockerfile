# HealthSync 仪表盘 web 服务＝LAN 唯一对外入口（8080，2026-12-20 晚单端口定案）。
# 静态托管 index.html＋/api/agent/* 同源代理＋其余路径兜底反代到 api。
# 构建上下文是仓库根（与 backend/Dockerfile 一致），故路径以 dashboard/ 开头。
FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1
ENV PYTHONUNBUFFERED=1

WORKDIR /app

COPY dashboard/requirements.txt /app/dashboard/requirements.txt
RUN pip install --no-cache-dir -r /app/dashboard/requirements.txt

COPY dashboard /app/dashboard

EXPOSE 8080

CMD ["sh", "-c", "uvicorn dashboard.proxy:app --host 0.0.0.0 --port 8080"]