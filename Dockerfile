# 选择轻量级 Python 3.11 镜像

FROM python:3.11-slim

# 设置工作目录
WORKDIR /app

# 安装 ffmpeg（yt-dlp 合并 mp4 与转换 png 封面依赖）
# 注：目标平台上传工具 biliup (biliup-rs) 建议按生产镜像需求安装或通过只读卷挂载到 PATH
RUN apt-get update \
    && apt-get install -y --no-install-recommends ffmpeg \
    && rm -rf /var/lib/apt/lists/*

# 复制 requirements.txt 并安装依赖（利用 Docker 缓存优化）
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# 复制项目代码与演示材料
COPY src /app/src
COPY scripts /app/scripts
COPY fixtures /app/fixtures
COPY etc/create_table.sql /app/etc/create_table.sql
COPY etc/migrations/001_add_pipeline_tracking.sql /app/etc/migrations/001_add_pipeline_tracking.sql
COPY entrypoint.sh /app/

# 赋予执行权限
RUN chmod +x /app/entrypoint.sh

ENV PYTHONPATH=/app/src \
    PYTHONUNBUFFERED=1

ENTRYPOINT ["/app/entrypoint.sh"]
