# Spark 3.5.1 + Delta Lake 3.2.0 (Scala 2.12) runtime, Python 3.11, Java 17.
# One image is reused by every Spark service: smoke test, the streaming job
# (chunk 4), batch jobs (chunks 5-8) and the job runner (chunk 9).
#
# Java comes from the official Eclipse Temurin image (pinned, multi-arch:
# works on Intel/AMD and on Apple Silicon / ARM). Python packages are
# installed with uv (pinned), which is several times faster than pip.
FROM eclipse-temurin:17.0.21_9-jre-jammy AS java
FROM ghcr.io/astral-sh/uv:0.13.10 AS uv

FROM python:3.11-slim-bookworm

ENV JAVA_HOME=/opt/java/openjdk \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    TZ=UTC
ENV PATH="${JAVA_HOME}/bin:${PATH}"
COPY --from=java /opt/java/openjdk /opt/java/openjdk
COPY --from=uv /uv /usr/local/bin/uv

# procps provides "ps", which Spark's launcher scripts call (otherwise you get
# a harmless but noisy "ps: command not found" at every start).
RUN apt-get update \
 && apt-get install -y --no-install-recommends procps \
 && rm -rf /var/lib/apt/lists/*

COPY requirements.txt /tmp/requirements.txt
RUN uv pip install --system --no-cache -r /tmp/requirements.txt \
 && python -m pip check

# Bake the connector jars into pyspark's own jars/ directory: they are on the
# classpath of every SparkSession, and nothing is downloaded at runtime.
COPY jars.txt download_jars.py /tmp/
RUN python /tmp/download_jars.py /tmp/jars.txt \
      "$(python -c 'import os, pyspark; print(os.path.join(os.path.dirname(pyspark.__file__), "jars"))')"

ENV SPARK_HOME=/usr/local/lib/python3.11/site-packages/pyspark \
    PYTHONPATH=/app

WORKDIR /app
COPY . /app

CMD ["python", "-c", "import pyspark, delta; print('pyspark', pyspark.__version__)"]
