# Election-night simulator: standard library only, so no pip install at all.
FROM python:3.11-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    TZ=UTC

WORKDIR /app
COPY simulator.py /app/simulator.py

# Runs as a non-root user; compose maps it to your host UID so that the files
# written to ./data/export belong to you, not to root.
USER 1000:1000

ENTRYPOINT ["python", "/app/simulator.py"]
CMD ["--duration-minutes", "15"]
