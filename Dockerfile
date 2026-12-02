FROM python:3.11-slim-bookworm

# 运行环境变量：不写 .pyc、日志直出、pip 不缓存
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    SAMPLES_DIR=/app/samples \
    DATA_DIR=/data \
    HOST=0.0.0.0 \
    PORT=8000

WORKDIR /app

# 先装依赖（利用层缓存）
COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

# 应用代码、样例生成脚本与随仓样例包
COPY app /app/app
COPY scripts /app/scripts
COPY samples /app/samples

# 运行期数据目录（上传的 ZIP、落盘清单）；Compose 用命名卷挂载 /data
RUN mkdir -p /data/uploads /data/manifests /app/samples

EXPOSE 8000

# 健康检查：slim 镜像不带 curl，用标准库探测 /healthz
HEALTHCHECK --interval=10s --timeout=5s --start-period=5s --retries=6 \
    CMD python -c "import urllib.request,sys; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8000/healthz', timeout=4).status==200 else 1)"

# 关键：状态在进程内存中，必须单 worker；多线程承载轮询/上传请求。
# 两个哈希执行名额由应用内 FairQueue 的 2 个 worker 线程提供，与 gunicorn 线程无关。
CMD ["gunicorn", "-w", "1", "--threads", "8", "--worker-class", "gthread", "-b", "0.0.0.0:8000", "--timeout", "120", "app.server:app"]
