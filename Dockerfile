FROM python:3.12-slim
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PORT=8000 QUEUEKIT_DB_PATH=/data/queuekit.sqlite3
WORKDIR /app
COPY pyproject.toml README.md ./
COPY src ./src
RUN pip install --no-cache-dir . && useradd --system --uid 10001 --create-home app && mkdir -p /data && chown app:app /data
USER 10001
EXPOSE 8000
VOLUME ["/data"]
CMD ["queuekit"]
