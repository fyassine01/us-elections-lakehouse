# MLflow 2.14.1 tracking server + model registry (chunk 8).
#   backend store  : PostgreSQL database "mlflow"   (runs, params, metrics, registry)
#   artifact store : MinIO bucket "mlflow"          (models, reports), PROXIED by the
#                    server: clients never need S3 credentials.
FROM python:3.11-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    TZ=UTC

COPY requirements.txt /tmp/requirements.txt
RUN pip install -r /tmp/requirements.txt \
 && useradd --uid 1000 --create-home --shell /usr/sbin/nologin mlflow

USER mlflow
WORKDIR /home/mlflow
EXPOSE 5000
# The command (with the database URL) is set in docker-compose.yml.
