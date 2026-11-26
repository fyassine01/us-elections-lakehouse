# Lakehouse business-metrics exporter for Prometheus (chunk 11). Non-root, tiny.
FROM python:3.11-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1 PIP_DISABLE_PIP_VERSION_CHECK=1
COPY requirements.txt /opt/exporter/requirements.txt
RUN pip install -r /opt/exporter/requirements.txt

WORKDIR /app
COPY lakehouse_exporter.py /app/
COPY tests /app/tests

USER 65534
EXPOSE 9108
CMD ["python", "lakehouse_exporter.py"]
