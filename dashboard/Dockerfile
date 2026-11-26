# Streamlit dashboard (chunk 10). Non-root, read-only at runtime (see compose).
FROM python:3.11-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    HOME=/tmp

COPY requirements.txt /opt/dashboard/requirements.txt
RUN pip install -r /opt/dashboard/requirements.txt \
 && useradd --uid 1000 --no-create-home --shell /usr/sbin/nologin dashboard

WORKDIR /app
# The code is baked in, so the image also works without the ./dashboard mount.
COPY --chown=root:root . /app

USER 1000
EXPOSE 8501
CMD ["streamlit", "run", "app.py"]
