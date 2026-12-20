# HealthSync 仪表盘 web 服务：静态托管 index.html ＋ /api/agent/* 同源代理。
# 构建上下文是仓库根（与 backend/Dockerfile 一致），故路径以 dashboard/ 开头。
FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1
ENV PYTHONUNBUFFERED=1

WORKDIR /app

COPY dashboard/requirements.txt /app/dashboard/requirements.txt
RUN pip install --no-cache-dir -r /app/dashboard/requirements.txt

COPY dashboard /app/dashboard

EXPOSE 8081

CMD ["sh", "-c", "uvicorn dashboard.proxy:app --host 0.0.0.0 --port 8081"]