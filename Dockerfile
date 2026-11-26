FROM python:3.11-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    GRAY_DB_PATH=/data/gray.db \
    GRAY_STABLE_PORT=18081 \
    GRAY_CANDIDATE_PORT=18082

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app ./app
COPY wsgi.py .

# /data 放 SQLite 与下载临时分片（默认 GRAY_SPOOL_DIR=/data/spool）
RUN mkdir -p /data/spool
VOLUME ["/data"]

EXPOSE 8000

# 单服务：Web、网关与两个本地应答服务都在同一容器/进程内
# gthread：1 worker 多线程，保证多笔下载并发（一笔停读不阻塞另一笔），
# 同时让进程内的应答线程与 SQLite/下载状态保持单进程一致
CMD ["gunicorn", "--bind", "0.0.0.0:8000", "--worker-class", "gthread", "--workers", "1", "--threads", "8", "--timeout", "120", "wsgi:app"]
