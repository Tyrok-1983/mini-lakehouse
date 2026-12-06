# Airflow 3 + docker CLI: DAG-и запускают spark-джобы через docker compose
# (монтируется /var/run/docker.sock) — единый путь локально и в CI.
FROM apache/airflow:3.0.2-python3.11
USER root
RUN curl -sSL https://download.docker.com/linux/static/stable/x86_64/docker-27.3.1.tgz \
    | tar -xz --strip-components=1 -C /usr/local/bin docker/docker
USER airflow
