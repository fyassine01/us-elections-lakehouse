# Apache Airflow 2.9.3 (Python 3.11) for the lakehouse (chunk 9).
# Versions come from the official constraints file of 2.9.3, so pandas and
# pyarrow get the versions Airflow was tested with (check: pip freeze).
FROM apache/airflow:2.9.3-python3.11

ARG AIRFLOW_VERSION=2.9.3
ARG PYTHON_VERSION=3.11
ARG CONSTRAINTS=https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt

USER airflow
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt --constraint "${CONSTRAINTS}"
