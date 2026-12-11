# Extend the official image: the recommended way to add Python deps / providers.
# Rebuild after changing requirements.txt:  docker compose build
FROM apache/airflow:3.4.0

# OS packages need root. The slim 3.4 image has `tar` but no `gzip`, which
# archive_raw_files (tar -czf) needs.
USER root
RUN apt-get update && apt-get install -y --no-install-recommends gzip \
    && apt-get clean && rm -rf /var/lib/apt/lists/*

USER airflow
COPY requirements.txt /requirements.txt
# Pinning apache-airflow in the same install stops pip from silently
# upgrading/downgrading Airflow itself to satisfy another package.
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /requirements.txt
